package proxy

import (
	"context"
	"encoding/json"
	"log/slog"
	"sync"
	"time"

	"github.com/JoeKarow/lazy-mcp-proxy/internal/backend"
	"github.com/JoeKarow/lazy-mcp-proxy/internal/config"
	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
)

// serverRoute is the router for one Server: its Sessions, its Backend, the
// In flight ledger (ledger.go) and the replay state (replay.go). It is the
// translation between them and the wire: it parses JSON-RPC, calls the ledger
// and the replay state, and wires the ledger's outbox to the Sessions and to
// Backend.Send. Session ids and client request ids never reach the Backend;
// every request goes out under the Backend's own integer counter. The
// notification-level multiplexing is in multiplex.go.
type serverRoute struct {
	p       *Proxy
	srv     *config.Server
	backend *backend.Backend
	log     *slog.Logger
	ctx     context.Context // ends when the route closes
	cancel  context.CancelFunc
	cache   routeCache // the Server's Cache entry (cache.go)

	refreshes sync.WaitGroup // Refreshes started by a Backend Start

	ledger *ledger      // what is In flight
	replay *replayState // logging level and resource subscriptions, restored on Start

	mu       sync.Mutex // guards sessions only
	sessions map[string]*session
}

func newServerRoute(p *Proxy, srv *config.Server) *serverRoute {
	rt := &serverRoute{
		p:        p,
		srv:      srv,
		log:      p.log.With("server", srv.Name),
		sessions: map[string]*session{},
		replay:   newReplayState(),
	}
	rt.ctx, rt.cancel = context.WithCancel(context.Background())
	rt.initCache()
	rt.backend = backend.New(backend.Options{
		Server:    srv,
		Logger:    rt.log,
		Version:   p.version,
		OnMessage: rt.fromBackend,
		OnStart:   rt.backendStarted,
		OnExit:    rt.backendExited,
		StopWait:  p.timing.StopWait,
		Resident:  srv.Resident(),

		BackoffBase: p.timing.BackoffBase,
		BackoffMax:  p.timing.BackoffMax,
	})
	rt.ledger = newLedger(ledgerConfig{
		Server:               srv.Name,
		Backend:              rt.backend,
		Out:                  routeOutbox{rt},
		CancelGrace:          p.timing.CancelGrace,
		ServerRequestTimeout: p.timing.ServerRequestTimeout,
		Log:                  rt.log,
	})
	return rt
}

// routeOutbox is the ledger's outbox: Backend.Send (logged) and the Sessions'
// connections.
type routeOutbox struct{ rt *serverRoute }

func (o routeOutbox) SendBackend(ctx context.Context, sid string, msg jsonrpc.Message) error {
	return o.rt.sendBackend(ctx, sid, msg)
}

func (o routeOutbox) WriteSession(s ledgerSession, msg jsonrpc.Message) error {
	return s.(*session).write(msg)
}

// acquire is the one place the router obtains a Backend outside the ledger,
// starting it if need be, for a cache wait. The hold it returns keeps the
// Backend up (ADR 0006); the caller releases it. Concurrent callers share one
// Start and a failed Start's backoff gate (ADR 0004), both inside the Backend.
func (rt *serverRoute) acquire(ctx context.Context) (release func(), err error) {
	return rt.backend.Acquire(ctx)
}

// forward sends a Session's request to the Backend through the ledger. It runs
// off the Session's read loop because it may wait for a Start. done, if set,
// runs once when the request ends however it ends (see ledger.Forward).
func (rt *serverRoute) forward(s *session, req *jsonrpc.Request, done func(*jsonrpc.Response)) {
	rt.ledger.Forward(s.ctx, s, req, done)
}

// request is a request of the proxy's own to the running Backend.
func (rt *serverRoute) request(ctx context.Context, method string, params json.RawMessage) (*jsonrpc.Response, error) {
	return rt.ledger.Request(ctx, method, params)
}

// logWire logs one JSON-RPC message in full at DEBUG (issue #10): dir is
// client->proxy, proxy->client, proxy->backend or backend->proxy, and sid is
// the Session it belongs to, empty when it belongs to none. Protocol traffic
// only: config args and env never pass through here. Nothing is encoded
// unless DEBUG is on.
func (rt *serverRoute) logWire(dir, sid string, msg jsonrpc.Message) {
	if !rt.log.Enabled(context.Background(), slog.LevelDebug) {
		return
	}
	body, err := jsonrpc.EncodeMessage(msg)
	if err != nil {
		return
	}
	attrs := []any{"dir", dir, "body", string(body)}
	if sid != "" {
		attrs = append(attrs, "session", sid)
	}
	rt.log.Debug("jsonrpc", attrs...)
}

// sendBackend writes a message to the Backend, logging it first. Every write
// to the Backend after its Start goes through here.
func (rt *serverRoute) sendBackend(ctx context.Context, sid string, msg jsonrpc.Message) error {
	rt.logWire("proxy->backend", sid, msg)
	return rt.backend.Send(ctx, msg)
}

// fromBackend routes one message the Backend sent.
func (rt *serverRoute) fromBackend(msg jsonrpc.Message) {
	switch m := msg.(type) {
	case *jsonrpc.Response:
		rt.logWire("backend->proxy", rt.ledger.sessionOf(m.ID), m)
		rt.ledger.Response(m)
	case *jsonrpc.Request:
		rt.logWire("backend->proxy", "", m)
		if m.IsCall() {
			go rt.ledger.ServerRequest(m) // it writes to a Session: not on the read loop
			return
		}
		rt.backendNotification(m)
	}
}

// backendExited errors every request that was waiting on the dead Backend.
// Its requests to Sessions are cancelled toward them.
func (rt *serverRoute) backendExited(error) { rt.ledger.BackendExited() }

// rpcError maps an error from the Backend layer to a JSON-RPC error that
// names the Server (a StartError already does).
func (rt *serverRoute) rpcError(err error) *jsonrpc.Error {
	return backendRPCError(rt.srv.Name, err)
}

func (rt *serverRoute) rpcErr(code int64, msg string) *jsonrpc.Error {
	return rpcErrorFor(rt.srv.Name, code, msg)
}

func (rt *serverRoute) session(id string) *session {
	rt.mu.Lock()
	defer rt.mu.Unlock()
	return rt.sessions[id]
}

// status is the Server's /status entry. It reads the Backend's lock-free
// Status, so it never starts or waits for one. pid appears only while running,
// last_error and retry_at only in backoff, and last_used (when the Backend
// last had a hold taken or released) is null before the first use.
func (rt *serverRoute) status(format func(time.Time) string) map[string]any {
	st := rt.backend.Status()
	rt.mu.Lock()
	sessions := len(rt.sessions)
	rt.mu.Unlock()
	out := map[string]any{
		"state":     st.State.String(),
		"resident":  rt.srv.Resident(),
		"sessions":  sessions,
		"in_flight": st.InFlight,
		"last_used": nil,
	}
	if !st.LastUsed.IsZero() {
		out["last_used"] = format(st.LastUsed)
	}
	if st.State == backend.StateRunning {
		out["pid"] = st.PID
	}
	if st.State == backend.StateBackoff {
		out["last_error"] = st.LastError
		out["retry_at"] = format(st.RetryAt)
	}
	return out
}

// close ends every Session and stops the Backend.
func (rt *serverRoute) close() {
	rt.cancel()
	rt.mu.Lock()
	all := make([]*session, 0, len(rt.sessions))
	for _, s := range rt.sessions {
		all = append(all, s)
	}
	rt.mu.Unlock()
	for _, s := range all {
		s.close()
	}
	rt.backend.Stop()
	rt.refreshes.Wait()
}

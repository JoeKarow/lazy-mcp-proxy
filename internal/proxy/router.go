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
// In flight ledger (ledger.go) and the replay state (replay.go). It translates
// between them and the wire (ADR 0006); multiplex.go reads the notifications.
type serverRoute struct {
	p       *Proxy
	srv     *config.Server
	backend *backend.Backend
	log     *slog.Logger
	ctx     context.Context // ends when the route closes
	cancel  context.CancelFunc
	cache   *cacheKeeper // the Server's Cache entry (cache.go)

	ledger *ledger      // what is In flight
	replay *replayState // logging level and resource subscriptions, restored on Start
	// uriLocks orders the Backend subscribe and unsubscribe of each URI (multiplex.go).
	uriLocks uriLocks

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
	var key string
	if p.cacheStore != nil {
		key = p.cacheStore.Key(srv, backend.ProtocolVersion)
	}
	rt.cache = newCacheKeeper(cacheKeeperConfig{
		be:           routeBackend{rt},
		announce:     func(method string) { rt.broadcast(method, nil) },
		now:          p.now,
		store:        p.cacheStore,
		key:          key,
		server:       srv.Name,
		maxAge:       srv.CacheMaxAge,
		startTimeout: srv.StartTimeout,
		log:          rt.log,
		ctx:          rt.ctx,
	})
	rt.backend = backend.New(backend.Options{
		Server:    srv,
		Logger:    rt.log,
		Version:   p.version,
		OnMessage: rt.fromBackend,
		OnStart:   rt.backendStarted,
		OnExit:    rt.backendExited,
		StopWait:  p.stopWait,

		BackoffBase: p.backoffBase,
		BackoffMax:  p.backoffMax,
	})
	rt.ledger = newLedger(ledgerConfig{
		server:  srv.Name,
		be:      rt.backend,
		out:     routeOutbox{rt},
		grace:   p.timing.CancelGrace,
		srvWait: p.timing.ServerRequestTimeout,
		log:     rt.log,
	})
	return rt
}

// routeBackend is the cache keeper's Backend port: the Backend's Acquire and
// Hold, and the ledger's Request.
type routeBackend struct{ rt *serverRoute }

func (b routeBackend) Acquire(ctx context.Context) (func(), error) { return b.rt.backend.Acquire(ctx) }

func (b routeBackend) Hold() func() { return b.rt.backend.Hold() }

func (b routeBackend) Request(ctx context.Context, method string, params json.RawMessage) (*jsonrpc.Response, error) {
	return b.rt.ledger.Request(ctx, method, params)
}

// backendStarted finishes a Backend Start: replay is part of it (ADR 0004),
// so the state the last process lost reaches the Backend before any caller
// can send it a request. ctx is the Start's one deadline; a replay it cuts
// short fails the Start, and the Backend then releases the hold itself. The
// Refresh follows, in the cache keeper.
func (rt *serverRoute) backendStarted(ctx context.Context, initResult json.RawMessage, release func()) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	defer context.AfterFunc(rt.ctx, cancel)() // the route closing ends the replay too
	rt.replayAfterStart(ctx)
	if err := ctx.Err(); err != nil {
		return err
	}
	rt.cache.Started(initResult, release)
	return nil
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
			// The Session is picked here, in the Backend's order of messages
			// (so before any later reply ends the call that triggered it);
			// the writes go off the read loop.
			deliver := rt.ledger.ServerRequest(m)
			go deliver()
			return
		}
		rt.backendNotification(m)
	}
}

// backendExited errors every request that was waiting on the dead Backend.
// Its requests to Sessions are cancelled toward them.
func (rt *serverRoute) backendExited(error) { rt.ledger.BackendExited() }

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

// close shuts the Server down (issue #8): In flight work is errored first,
// while every Session's connection is still open to carry the reply; then the
// Sessions end and the Backend stops. The ledger goes before rt.cancel so a
// request waiting for a Start gets the shutdown error, not the Start's own.
func (rt *serverRoute) close() {
	rt.ledger.Shutdown()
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
	rt.cache.Close()
}

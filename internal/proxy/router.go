package proxy

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/JoeKarow/lazy-mcp-proxy/internal/backend"
	"github.com/JoeKarow/lazy-mcp-proxy/internal/config"
	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
)

// serverRoute is the router for one Server: its Sessions, its Backend and
// the tables that map Backend ids, progress tokens and server-to-client
// requests back to the Session that owns them (ADR 0003). Session ids and
// client request ids never reach the Backend; every request goes out under
// the Backend's own integer counter. The multiplexing itself (cancellation,
// progress, server requests, replay) is in multiplex.go.
type serverRoute struct {
	p       *Proxy
	srv     *config.Server
	backend *backend.Backend
	log     *slog.Logger
	ctx     context.Context // ends when the route closes
	cancel  context.CancelFunc
	cache   routeCache // the Server's Cache entry (cache.go)

	refreshes sync.WaitGroup // Refreshes started by a Backend Start

	nextToken atomic.Int64 // progress tokens handed to the Backend

	mu       sync.Mutex
	sessions map[string]*session
	inFlight map[int64]*inFlightCall // Backend request id -> originator
	// waiting holds the requests still waiting for a Backend to be acquired,
	// so a cancel that arrives before the send can stop them.
	waiting  map[callKey]context.CancelFunc
	tokens   map[string]*inFlightCall // remapped progress token -> originator
	srvCalls map[callKey]*serverCall  // Backend requests to Sessions, by Session and id sent
	srvByID  map[jsonrpc.ID]*serverCall
	replay   *replayState // logging level and resource subscriptions, restored on Start
}

// callKey names a request of one Session by the id the client chose.
type callKey struct {
	sess *session
	id   jsonrpc.ID
}

// inFlightCall is a request sent to the Backend and not yet answered. A
// cancelled one stays In flight (its hold kept) until the Backend replies or
// the cancel grace passes; its reply is then dropped.
type inFlightCall struct {
	sess     *session
	clientID jsonrpc.ID
	key      int64           // the Backend's id for it
	release  func()          // the In flight hold, released when the call is answered
	token    string          // the progress token the Backend sees, if the request had one
	origTok  json.RawMessage // the token the client chose
	// done runs exactly once when the call ends, before the answer reaches the
	// Session: with the Backend's answer, or nil when none will be delivered
	// (cancelled, abandoned, dropped after its grace). It records what a Reap
	// loses (logging level, subscriptions).
	done func(*jsonrpc.Response)
	// internal, when set, is where the answer goes instead of a Session: the
	// proxy's own requests (Refresh, replay).
	internal chan<- *jsonrpc.Response

	cancelled bool        // guarded by serverRoute.mu while in the table
	grace     *time.Timer // runs the grace of a cancelled call
}

// answer delivers the Backend's response (or its loss) to whoever waits. The
// call has left the table, so its fields are settled.
func (c *inFlightCall) answer(resp *jsonrpc.Response) {
	if c.internal != nil {
		c.internal <- resp // buffered: never blocks
		return
	}
	if c.grace != nil {
		c.grace.Stop()
	}
	c.release()
	if c.cancelled {
		c.finish(nil)
		return // the client gave up: a reply, however late, is dropped
	}
	c.finish(resp)
	c.sess.reply(&jsonrpc.Response{ID: c.clientID, Result: resp.Result, Error: resp.Error})
}

// finish runs the call's done hook.
func (c *inFlightCall) finish(resp *jsonrpc.Response) {
	if c.done != nil {
		c.done(resp)
	}
}

func newServerRoute(p *Proxy, srv *config.Server) *serverRoute {
	rt := &serverRoute{
		p:        p,
		srv:      srv,
		log:      p.log.With("server", srv.Name),
		sessions: map[string]*session{},
		inFlight: map[int64]*inFlightCall{},
		waiting:  map[callKey]context.CancelFunc{},
		tokens:   map[string]*inFlightCall{},
		srvCalls: map[callKey]*serverCall{},
		srvByID:  map[jsonrpc.ID]*serverCall{},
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
	return rt
}

// acquire is the one place the router obtains a Backend for a request,
// starting it if need be. The hold it returns keeps the item In flight (ADR
// 0006): the caller releases it when the Backend has answered. Concurrent
// callers share one Start and a failed Start's backoff gate (ADR 0004), both
// inside the Backend.
func (rt *serverRoute) acquire(ctx context.Context) (release func(), err error) {
	return rt.backend.Acquire(ctx)
}

// forward sends a Session's request to the Backend under a fresh id and
// arranges for the answer to find its way back. It runs off the Session's
// read loop because it may wait for a Start. done, if set, runs once when the
// request ends however it ends (see inFlightCall.done).
func (rt *serverRoute) forward(s *session, req *jsonrpc.Request, done func(*jsonrpc.Response)) {
	// A cancel may arrive while the Start is still under way: it finds this
	// request in waiting and ends ctx, and the request is then never sent.
	ctx, cancel := context.WithCancel(s.ctx)
	defer cancel()
	wait := callKey{s, req.ID}
	rt.mu.Lock()
	rt.waiting[wait] = cancel
	rt.mu.Unlock()

	release, err := rt.acquire(ctx)
	id := rt.backend.NextID()
	params, token, origTok := rt.remapToken(req.Params)
	call := &inFlightCall{
		sess: s, clientID: req.ID, key: id.Raw().(int64), release: release,
		token: token, origTok: origTok, done: done,
	}

	rt.mu.Lock()
	delete(rt.waiting, wait)
	abandoned := ctx.Err() != nil // cancelled, or its Session ended
	if err == nil && !abandoned {
		rt.inFlight[call.key] = call
		if token != "" {
			rt.tokens[token] = call
		}
	}
	rt.mu.Unlock()
	switch {
	case abandoned:
		if err == nil {
			release()
		}
		call.finish(nil)
		return
	case err != nil:
		resp := &jsonrpc.Response{ID: req.ID, Error: rt.rpcError(err)}
		call.finish(resp)
		s.reply(resp)
		return
	}

	err = rt.sendBackend(s.ctx, s.id, &jsonrpc.Request{ID: id, Method: req.Method, Params: params})
	if err != nil {
		if rt.take(call.key) != nil {
			release()
			resp := &jsonrpc.Response{ID: req.ID, Error: rt.rpcError(err)}
			call.finish(resp)
			s.reply(resp)
		}
	}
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

// take removes an In flight call from the table (and its progress token), or
// returns nil when something else already did.
func (rt *serverRoute) take(key int64) *inFlightCall {
	rt.mu.Lock()
	defer rt.mu.Unlock()
	return rt.takeLocked(key)
}

func (rt *serverRoute) takeLocked(key int64) *inFlightCall {
	call, ok := rt.inFlight[key]
	if !ok {
		return nil
	}
	delete(rt.inFlight, key)
	if call.token != "" {
		delete(rt.tokens, call.token)
	}
	return call
}

// fromBackend routes one message the Backend sent.
func (rt *serverRoute) fromBackend(msg jsonrpc.Message) {
	switch m := msg.(type) {
	case *jsonrpc.Response:
		key, ok := m.ID.Raw().(int64)
		if !ok {
			rt.logWire("backend->proxy", "", m)
			return
		}
		call := rt.take(key)
		sid := ""
		if call != nil && call.sess != nil {
			sid = call.sess.id
		}
		rt.logWire("backend->proxy", sid, m)
		if call == nil {
			rt.log.Debug("response for an unknown request id", "id", key) // a dropped late reply, usually
			return
		}
		call.answer(m)
		if call.sess != nil {
			rt.settle(call.sess)
		}
	case *jsonrpc.Request:
		rt.logWire("backend->proxy", "", m)
		if m.IsCall() {
			go rt.serverRequest(m) // it writes to a Session: not on the read loop
			return
		}
		rt.backendNotification(m)
	}
}

// backendExited errors every request that was waiting on the dead Backend.
// Its requests to Sessions are cancelled toward them.
func (rt *serverRoute) backendExited(error) {
	rt.mu.Lock()
	calls := rt.inFlight
	rt.inFlight = map[int64]*inFlightCall{}
	rt.tokens = map[string]*inFlightCall{}
	srvCalls := rt.dropServerCallsLocked(func(*serverCall) bool { return true })
	rt.mu.Unlock()
	for _, call := range calls {
		call.answer(&jsonrpc.Response{
			Error: rt.rpcErr(jsonrpc.CodeInternalError, "backend exited"),
		})
	}
	for _, c := range srvCalls {
		rt.finishServerCall(c, nil, true)
	}
}

// rpcError maps an error from the Backend layer to a JSON-RPC error that
// names the Server (a StartError already does).
func (rt *serverRoute) rpcError(err error) *jsonrpc.Error {
	var se *backend.StartError
	if errors.As(err, &se) {
		return &jsonrpc.Error{Code: int64(se.Code), Message: se.Error()}
	}
	return rt.rpcErr(jsonrpc.CodeInternalError, err.Error())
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

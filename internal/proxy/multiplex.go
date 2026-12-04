package proxy

import (
	"context"
	"encoding/json"
	"strings"
	"sync"
	"time"

	"github.com/JoeKarow/lazy-mcp-proxy/internal/backend"
	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
)

// Several Sessions share one Backend, so the router multiplexes (ADR 0003,
// issue #6). This file reads the notifications and requests that concern the
// ledger (ledger.go) and the replay state (replay.go), calls into them, and
// replays the recorded state on Start. Everything the Backend initiates
// reaches a Session over its GET stream; one without a stream misses it.

const (
	methodCancelled      = "notifications/cancelled"
	methodProgress       = "notifications/progress"
	methodResourceUpdate = "notifications/resources/updated"
	methodRootsChanged   = "notifications/roots/list_changed"
	methodSetLevel       = "logging/setLevel"
	methodSubscribe      = "resources/subscribe"
	methodUnsubscribe    = "resources/unsubscribe"
)

// idFromParams reads the requestId of a cancel.
func idFromParams(params json.RawMessage) (jsonrpc.ID, bool) {
	var p struct {
		RequestID any `json:"requestId"`
	}
	if json.Unmarshal(params, &p) != nil {
		return jsonrpc.ID{}, false
	}
	switch v := p.RequestID.(type) {
	case float64, string:
		id, err := jsonrpc.MakeID(v)
		return id, err == nil
	}
	return jsonrpc.ID{}, false
}

// sessionEnded cancels what an ended Session still has In flight the way a
// client cancel does, errors the Backend's requests to it and drops its
// subscriptions (unsubscribing the URIs no one else holds).
func (rt *serverRoute) sessionEnded(s *session) {
	rt.ledger.SessionEnded(s)
	rt.dropSubscriptions(s.id)
}

// --- Backend notifications ----------------------------------------------------

// backendNotification routes a notification the Backend sent.
func (rt *serverRoute) backendNotification(m *jsonrpc.Request) {
	switch {
	case m.Method == methodProgress:
		rt.ledger.Progress(m.Params)
	case m.Method == methodCancelled:
		if id, ok := idFromParams(m.Params); ok {
			rt.ledger.BackendCancelled(id)
		}
	case m.Method == methodResourceUpdate:
		var p struct {
			URI string `json:"uri"`
		}
		_ = json.Unmarshal(m.Params, &p)
		for _, sid := range rt.replay.holders(p.URI) {
			if s := rt.session(sid); s != nil {
				s.notify(m.Method, m.Params)
			}
		}
	case strings.HasSuffix(m.Method, "/list_changed"):
		// Never forwarded as is: the proxy refetches the list, and the Sessions
		// hear of it only if the cache really changed, or cannot tell (a
		// paginated list, cache.go).
		if method, ok := listMethodOf(m.Method); ok {
			rt.cache.ListChanged(method)
		}
	default: // logging/message and anything unknown
		rt.broadcast(m.Method, m.Params)
	}
}

// broadcast sends a notification to every Session's GET stream; one without a
// stream misses it.
func (rt *serverRoute) broadcast(method string, params json.RawMessage) {
	rt.mu.Lock()
	all := make([]*session, 0, len(rt.sessions))
	for _, s := range rt.sessions {
		all = append(all, s)
	}
	rt.mu.Unlock()
	for _, s := range all {
		s.notify(method, params)
	}
}

// --- Client messages ----------------------------------------------------------

// clientNotification handles a notification a Session sent. None of them
// ever starts a Backend: a stopped Backend just drops them.
func (rt *serverRoute) clientNotification(s *session, m *jsonrpc.Request) {
	switch m.Method {
	case methodCancelled:
		id, ok := idFromParams(m.Params)
		if !ok {
			return
		}
		var p struct {
			Reason string `json:"reason"`
		}
		_ = json.Unmarshal(m.Params, &p)
		rt.ledger.ClientCancelled(s, id, p.Reason)
	case methodRootsChanged:
		rt.ledger.RootsChanged(s, m.Params)
	}
	// initialized and the rest are not forwarded: the proxy initialised the
	// Backend itself.
}

// --- Logging level and subscriptions: recorded, replayed ----------------------

// forwardRecording forwards a request whose effect a Reap loses and records
// that effect in the replay state once the Backend answers without error.
// Plain requests are forwarded as they are.
func (rt *serverRoute) forwardRecording(s *session, req *jsonrpc.Request) {
	if req.Method != methodSetLevel {
		rt.ledger.Forward(s.ctx, s, req, nil)
		return
	}
	params := append(json.RawMessage(nil), req.Params...)
	rt.ledger.Forward(s.ctx, s, req, func(resp *jsonrpc.Response) {
		if resp != nil && resp.Error == nil {
			rt.replay.setLevel(params)
		}
	})
}

func uriOf(params json.RawMessage) string {
	var p struct {
		URI string `json:"uri"`
	}
	_ = json.Unmarshal(params, &p)
	return p.URI
}

// subscribe handles resources/subscribe. The Backend is subscribed once per
// URI: the first Session forwards, one that arrives while that is pending
// waits for its answer and shares it, and one that arrives after needs no
// request to the Backend.
func (rt *serverRoute) subscribe(s *session, req *jsonrpc.Request) {
	uri := uriOf(req.Params)
	if uri == "" {
		rt.ledger.Forward(s.ctx, s, req, nil)
		return
	}
	action, pending := rt.replay.subscribe(s.id, uri)
	if rt.session(s.id) != s { // ended before it registered: sessionEnded may have missed it
		rt.dropSubscriptions(s.id)
	}
	switch action {
	case subForward:
		unlock := rt.uriLocks.lock(uri) // no stale unsubscribe goes out between our register and our send
		defer unlock()
		rt.ledger.Forward(s.ctx, s, req, func(resp *jsonrpc.Response) {
			// nil resp: the request was cancelled or abandoned, so those waiting on it fail
			var rerr error = rpcErrorFor(rt.srv.Name, jsonrpc.CodeInternalError, "the subscribe this one waited for did not complete")
			if resp != nil {
				rerr = resp.Error
			}
			if rt.replay.resolve(uri, rerr) {
				go rt.unsubscribeBackend(uri) // every Session that wanted it has left
			}
		})
	case subWait:
		ctx, end := rt.ledger.Wait(s.ctx, s, req.ID)
		defer end()
		if !pending.await(ctx) {
			// Cancelled by the client (no reply) or the Session ended: this
			// request stops wanting the URI, resolved or not.
			if rt.replay.withdraw(s.id, uri) {
				go rt.unsubscribeBackend(uri)
			}
			return
		}
		resp := &jsonrpc.Response{ID: req.ID, Error: pending.rerr}
		if pending.rerr == nil {
			resp.Result = json.RawMessage(`{}`)
		}
		s.reply(resp)
	default:
		s.reply(&jsonrpc.Response{ID: req.ID, Result: json.RawMessage(`{}`)})
	}
}

// unsubscribe handles resources/unsubscribe: the Backend hears of it only
// when no other Session holds the URI, and only if it is running.
func (rt *serverRoute) unsubscribe(s *session, req *jsonrpc.Request) {
	uri := uriOf(req.Params)
	last := rt.replay.unsubscribe(s.id, uri)
	s.reply(&jsonrpc.Response{ID: req.ID, Result: json.RawMessage(`{}`)})
	if last {
		go rt.unsubscribeBackend(uri)
	}
}

// dropSubscriptions removes an ended Session from the replay state and
// unsubscribes the URIs no one else holds.
func (rt *serverRoute) dropSubscriptions(sid string) {
	for _, uri := range rt.replay.removeSession(sid) {
		go rt.unsubscribeBackend(uri)
	}
}

// unsubscribeBackend tells a running Backend to drop a URI. A stopped one
// has already forgotten it, and this never starts one. It runs off the
// goroutine that dropped the last holder, so a new subscribe may have come in
// since: under the URI's lock, a URI wanted again is left subscribed, and a
// subscribe registered after the check waits for this unsubscribe's answer
// before it is sent.
func (rt *serverRoute) unsubscribeBackend(uri string) {
	unlock := rt.uriLocks.lock(uri)
	defer unlock()
	if rt.replay.wanted(uri) {
		return
	}
	if rt.backend.State() != backend.StateRunning {
		return // nothing to undo, and a Hold would bump last-used for nothing
	}
	ctx, cancel := context.WithTimeout(rt.ctx, 10*time.Second)
	defer cancel()
	params, _ := json.Marshal(map[string]string{"uri": uri})
	if _, err := rt.ledger.Request(ctx, methodUnsubscribe, params); err != nil {
		rt.log.Debug("unsubscribe not sent", "err", err)
	}
}

// uriLocks serialises the router's subscribe and unsubscribe of one URI to
// the Backend.
type uriLocks struct {
	mu sync.Mutex
	m  map[string]*uriLock
}

type uriLock struct {
	sync.Mutex
	users int // goroutines holding or waiting for it; it is dropped at zero
}

// lock takes uri's lock and returns its unlock.
func (l *uriLocks) lock(uri string) (unlock func()) {
	l.mu.Lock()
	if l.m == nil {
		l.m = map[string]*uriLock{}
	}
	ul := l.m[uri]
	if ul == nil {
		ul = &uriLock{}
		l.m[uri] = ul
	}
	ul.users++
	l.mu.Unlock()
	ul.Lock()
	return func() {
		ul.Unlock()
		l.mu.Lock()
		if ul.users--; ul.users == 0 {
			delete(l.m, uri)
		}
		l.mu.Unlock()
	}
}

// replayAfterStart brings a freshly started Backend back to the state it lost
// on a Reap or a crash: the logging level and the subscriptions. It runs
// after the replayed initialize, from the Start's own goroutine. Each request
// holds the Backend only for as long as it is out, so subscriptions never
// keep a Backend awake. It stops at the first request that fails because ctx
// (the Start's deadline) ended; the caller reads ctx.Err().
func (rt *serverRoute) replayAfterStart(ctx context.Context) {
	level, uris := rt.replay.snapshot()
	if level != nil && !rt.replayOne(ctx, methodSetLevel, level) {
		return
	}
	for _, uri := range uris {
		params, _ := json.Marshal(map[string]string{"uri": uri})
		if !rt.replayOne(ctx, methodSubscribe, params) {
			return
		}
	}
}

// replayOne sends one replayed request and reports whether replay goes on.
// A Backend that answers with a JSON-RPC error only earns a WARN.
func (rt *serverRoute) replayOne(ctx context.Context, method string, params json.RawMessage) bool {
	resp, err := rt.ledger.Request(ctx, method, params)
	switch {
	case err != nil:
		rt.log.Warn("replay after start failed", "method", method, "err", err)
		return ctx.Err() == nil
	case resp.Error != nil:
		rt.log.Warn("backend refused a replayed request", "method", method, "err", resp.Error)
	}
	return true
}

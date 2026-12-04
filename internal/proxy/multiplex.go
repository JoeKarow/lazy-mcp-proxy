package proxy

import (
	"context"
	"encoding/json"
	"strings"
	"time"

	"github.com/JoeKarow/lazy-mcp-proxy/internal/backend"
	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
)

// Several Sessions share one Backend, so the router multiplexes (ADR 0003,
// Multiplexing semantics, issue #6). The In flight bookkeeping (id and
// progress-token remapping, cancellation, the Backend's requests to Sessions)
// is the ledger's (ledger.go) and the state a Reap loses (logging level,
// resource subscriptions) is the replay state's (replay.go). This file reads
// the JSON-RPC notifications and requests that concern them and calls into
// those two, and replays the recorded state on Start.
//
// Everything the Backend initiates reaches a Session over its GET stream,
// and a Session without one misses it (the transport rejects the write).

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
		// hear of it only if the cache really changed (cache.go).
		if method, ok := listMethodOf(m.Method); ok {
			rt.backendListChanged(method)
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
		if t := rt.ledger.Target("roots"); t == nil || t.ID() != s.id { // only a Session a roots/list could go to
			return
		}
		if err := rt.sendBackend(context.Background(), s.id, &jsonrpc.Request{Method: m.Method, Params: m.Params}); err != nil {
			rt.log.Debug("notification dropped, no backend running", "method", m.Method)
		}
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
		rt.ledger.Forward(s.ctx, s, req, func(resp *jsonrpc.Response) {
			rerr := errSubscribeLost(rt.srv.Name)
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
		select {
		case <-pending.done:
		case <-ctx.Done():
			// Cancelled by the client (no reply) or the Session ended: stop
			// wanting the URI.
			if rt.replay.unsubscribe(s.id, uri) {
				go rt.unsubscribeBackend(uri)
			}
			return
		}
		s.reply(&jsonrpc.Response{ID: req.ID, Result: subscribeResult(pending.rerr), Error: pending.rerr})
	default:
		s.reply(&jsonrpc.Response{ID: req.ID, Result: json.RawMessage(`{}`)})
	}
}

// subscribeResult is the result that goes with a subscribe outcome: {} unless
// it failed.
func subscribeResult(rerr error) json.RawMessage {
	if rerr != nil {
		return nil
	}
	return json.RawMessage(`{}`)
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
// has already forgotten it, and this never starts one.
func (rt *serverRoute) unsubscribeBackend(uri string) {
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

// replayAfterStart brings a freshly started Backend back to the state it lost
// on a Reap or a crash: the logging level and the subscriptions. It runs
// after the replayed initialize, from the Start's own goroutine. Each request
// holds the Backend only for as long as it is out, so subscriptions never
// keep a Backend awake.
func (rt *serverRoute) replayAfterStart(ctx context.Context) {
	level, uris := rt.replay.snapshot()
	if level != nil {
		rt.replayOne(ctx, methodSetLevel, level)
	}
	for _, uri := range uris {
		params, _ := json.Marshal(map[string]string{"uri": uri})
		rt.replayOne(ctx, methodSubscribe, params)
	}
}

func (rt *serverRoute) replayOne(ctx context.Context, method string, params json.RawMessage) {
	resp, err := rt.ledger.Request(ctx, method, params)
	switch {
	case err != nil:
		rt.log.Warn("replay after start failed", "method", method, "err", err)
	case resp.Error != nil:
		rt.log.Warn("backend refused a replayed request", "method", method, "err", resp.Error)
	}
}

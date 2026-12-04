package proxy

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
)

// Several Sessions share one Backend, so the router multiplexes (ADR 0003,
// Multiplexing semantics, issue #6): client progress tokens and cancels are
// remapped onto the Backend's id space, the Backend's requests to a client go
// to the only Session with a request In flight, and the state a Reap loses
// (logging level, resource subscriptions) is recorded and replayed on Start.
//
// Everything the Backend initiates reaches a Session over its GET stream,
// and a Session without one misses it (the transport rejects the write).

// codeServerRequestTimeout is the proxy's code for a Backend request to a
// Session that went unanswered for Options.ServerRequestTimeout.
const codeServerRequestTimeout = -32012

// Methods the Backend may call on a client, with the capability each needs.
// Sampling is never advertised to the Backend (ADR 0003).
var serverRequestCapability = map[string]string{
	"roots/list":         "roots",
	"elicitation/create": "elicitation",
}

const (
	methodCancelled      = "notifications/cancelled"
	methodProgress       = "notifications/progress"
	methodResourceUpdate = "notifications/resources/updated"
	methodRootsChanged   = "notifications/roots/list_changed"
	methodSetLevel       = "logging/setLevel"
	methodSubscribe      = "resources/subscribe"
	methodUnsubscribe    = "resources/unsubscribe"
)

// serverCall is a Backend request to a Session, not yet answered. It is In
// flight: it holds the Backend until it ends.
type serverCall struct {
	sess      *session
	backendID jsonrpc.ID // the id the Backend used
	clientID  jsonrpc.ID // the id the Session sees
	release   func()
	timer     *time.Timer
}

// --- Backend requests to Sessions --------------------------------------------

// serverRequest routes one request the Backend made of its client.
func (rt *serverRoute) serverRequest(m *jsonrpc.Request) {
	if m.Method == "ping" {
		rt.answerBackend(m.ID, json.RawMessage(`{}`), nil)
		return
	}
	capability, ok := serverRequestCapability[m.Method]
	if !ok {
		rt.answerBackend(m.ID, nil, rt.rpcErr(jsonrpc.CodeMethodNotFound, "method not found: "+m.Method))
		return
	}
	// Picking the Session and registering the call are one critical section:
	// if the call that triggered this request ended in between, settle would
	// run before the registration and strand it until the timeout.
	release := rt.backend.Hold()
	rt.mu.Lock()
	s := rt.targetLocked(capability)
	if s == nil {
		rt.mu.Unlock()
		release()
		rt.answerBackend(m.ID, nil, rt.rpcErr(jsonrpc.CodeMethodNotFound,
			fmt.Sprintf("%s needs exactly one Session with a request In flight that advertised %s", m.Method, capability)))
		return
	}
	call := &serverCall{sess: s, backendID: m.ID, clientID: s.nextServerID(), release: release}
	rt.srvCalls[callKey{s, call.clientID}] = call
	rt.srvByID[call.backendID] = call
	call.timer = time.AfterFunc(rt.p.timing.ServerRequestTimeout, func() { rt.serverCallTimedOut(call) })
	rt.mu.Unlock()
	if err := s.write(&jsonrpc.Request{ID: call.clientID, Method: m.Method, Params: m.Params}); err != nil {
		// No GET stream (or the Session just ended): fail fast, and there is
		// nothing to cancel at the client.
		rt.log.Debug("backend request not delivered", "session", s.id, "method", m.Method, "err", err)
		if rt.dropServerCall(call) {
			rt.finishServerCall(call, rt.rpcErr(jsonrpc.CodeMethodNotFound,
				m.Method+": the Session has no GET stream to receive it on"), false)
		}
	}
}

// target is the Session a Backend request goes to: the only one with a
// request In flight, if it advertised the capability. Otherwise nil.
func (rt *serverRoute) target(capability string) *session {
	rt.mu.Lock()
	defer rt.mu.Unlock()
	return rt.targetLocked(capability)
}

func (rt *serverRoute) targetLocked(capability string) *session {
	var sole *session
	for _, c := range rt.inFlight {
		if c.sess == nil || c.cancelled { // the proxy's own, or abandoned
			continue
		}
		if sole != nil && sole != c.sess {
			return nil
		}
		sole = c.sess
	}
	if sole == nil || !sole.can(capability) {
		return nil
	}
	return sole
}

func (rt *serverRoute) rpcErr(code int64, msg string) *jsonrpc.Error {
	return &jsonrpc.Error{Code: code, Message: fmt.Sprintf("server %q: %s", rt.srv.Name, msg)}
}

// answerBackend answers a request the Backend made, if it still runs.
func (rt *serverRoute) answerBackend(id jsonrpc.ID, result json.RawMessage, rerr error) {
	err := rt.sendBackend(context.Background(), "", &jsonrpc.Response{ID: id, Result: result, Error: rerr})
	if err != nil {
		rt.log.Debug("answering a backend request failed", "err", err)
	}
}

// clientResponse is a Session's answer to a Backend request. One that has
// already ended (timed out, cancelled) is dropped.
func (rt *serverRoute) clientResponse(s *session, resp *jsonrpc.Response) {
	rt.mu.Lock()
	call := rt.srvCalls[callKey{s, resp.ID}]
	if call != nil {
		rt.removeServerCallLocked(call)
	}
	rt.mu.Unlock()
	if call == nil {
		rt.log.Debug("late or unknown response from a Session", "session", s.id)
		return
	}
	call.timer.Stop()
	call.release()
	rt.answerBackend(call.backendID, resp.Result, resp.Error)
}

func (rt *serverRoute) removeServerCallLocked(c *serverCall) {
	delete(rt.srvCalls, callKey{c.sess, c.clientID})
	delete(rt.srvByID, c.backendID)
}

// dropServerCall removes c from the tables; false means it already ended.
func (rt *serverRoute) dropServerCall(c *serverCall) bool {
	rt.mu.Lock()
	defer rt.mu.Unlock()
	if rt.srvCalls[callKey{c.sess, c.clientID}] != c {
		return false
	}
	rt.removeServerCallLocked(c)
	return true
}

// dropServerCallsLocked removes and returns every call match selects.
func (rt *serverRoute) dropServerCallsLocked(match func(*serverCall) bool) []*serverCall {
	var out []*serverCall
	for _, c := range rt.srvCalls {
		if match(c) {
			out = append(out, c)
		}
	}
	for _, c := range out {
		rt.removeServerCallLocked(c)
	}
	return out
}

// finishServerCall ends a call already removed from the tables: the hold
// goes, the Backend is answered with rerr (nil when it is gone), and the
// Session is told to cancel it unless it never received it. Slice #23 (a
// crashed Backend) reuses it through backendExited.
func (rt *serverRoute) finishServerCall(c *serverCall, rerr *jsonrpc.Error, cancelSession bool) {
	c.timer.Stop()
	c.release()
	if rerr != nil {
		rt.answerBackend(c.backendID, nil, rerr)
	}
	if cancelSession {
		c.sess.notify(methodCancelled, cancelParams(c.clientID.Raw(), "the request ended"))
	}
}

func (rt *serverRoute) serverCallTimedOut(c *serverCall) {
	if !rt.dropServerCall(c) {
		return
	}
	rt.finishServerCall(c, rt.rpcErr(codeServerRequestTimeout,
		fmt.Sprintf("the Session did not answer within %s", rt.p.timing.ServerRequestTimeout)), true)
}

// settle ends the Backend requests to a Session once it has no request left
// In flight to answer for: the call that triggered them has ended.
func (rt *serverRoute) settle(s *session) {
	rt.mu.Lock()
	for _, c := range rt.inFlight {
		if c.sess == s && !c.cancelled {
			rt.mu.Unlock()
			return
		}
	}
	ended := rt.dropServerCallsLocked(func(c *serverCall) bool { return c.sess == s })
	rt.mu.Unlock()
	for _, c := range ended {
		rt.finishServerCall(c, rt.rpcErr(jsonrpc.CodeInternalError, "the call that triggered this request ended"), true)
	}
}

// backendCancelled is the Backend cancelling a request of its own: the
// cancel goes to the Session that holds it.
func (rt *serverRoute) backendCancelled(params json.RawMessage) {
	id, ok := idFromParams(params)
	if !ok {
		return
	}
	rt.mu.Lock()
	call := rt.srvByID[id]
	if call != nil {
		rt.removeServerCallLocked(call)
	}
	rt.mu.Unlock()
	if call == nil {
		return
	}
	call.timer.Stop()
	call.release()
	call.sess.notify(methodCancelled, cancelParams(call.clientID.Raw(), "cancelled by the server"))
}

// --- Client cancellation -------------------------------------------------------

// clientCancelled is a Session's notifications/cancelled: remapped and
// forwarded, and the request stays In flight until the Backend replies or the
// cancel grace passes.
func (rt *serverRoute) clientCancelled(s *session, params json.RawMessage) {
	id, ok := idFromParams(params)
	if !ok {
		return
	}
	var p struct {
		Reason string `json:"reason"`
	}
	_ = json.Unmarshal(params, &p)
	rt.mu.Lock()
	if cancel, ok := rt.waiting[callKey{s, id}]; ok {
		cancel() // still waiting for a Backend: it is never sent
		rt.mu.Unlock()
		return
	}
	var call *inFlightCall
	for _, c := range rt.inFlight {
		if c.sess == s && c.clientID == id && !c.cancelled {
			call = c
			break
		}
	}
	if call == nil {
		rt.mu.Unlock()
		return // already answered, or never ours (served from the cache)
	}
	rt.markCancelledLocked(call)
	rt.mu.Unlock()
	rt.sendCancel(call, p.Reason)
	rt.settle(s)
}

// markCancelledLocked starts the grace of a call whose client gave up on it.
func (rt *serverRoute) markCancelledLocked(c *inFlightCall) {
	c.cancelled = true
	c.grace = time.AfterFunc(rt.p.timing.CancelGrace, func() { rt.graceEnded(c) })
}

// graceEnded releases a cancelled request whose Backend never replied.
func (rt *serverRoute) graceEnded(c *inFlightCall) {
	rt.mu.Lock()
	if rt.inFlight[c.key] != c {
		rt.mu.Unlock()
		return
	}
	rt.takeLocked(c.key)
	rt.mu.Unlock()
	rt.log.Debug("cancelled request released after its grace", "id", c.key)
	c.release()
	c.finish(nil)
}

// sendCancel tells the Backend to cancel a call, under the Backend's id.
func (rt *serverRoute) sendCancel(c *inFlightCall, reason string) {
	params := cancelParams(c.key, reason)
	if err := rt.sendBackend(context.Background(), c.sess.id, &jsonrpc.Request{Method: methodCancelled, Params: params}); err != nil {
		rt.log.Debug("cancel not sent to the backend", "err", err)
	}
}

func cancelParams(requestID any, reason string) json.RawMessage {
	p := map[string]any{"requestId": requestID}
	if reason != "" {
		p["reason"] = reason
	}
	b, _ := json.Marshal(p)
	return b
}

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
	// A request still waiting for a Backend sees its ctx end with the Session.
	rt.mu.Lock()
	var cancelled []*inFlightCall
	for _, c := range rt.inFlight {
		if c.sess == s && !c.cancelled {
			rt.markCancelledLocked(c)
			cancelled = append(cancelled, c)
		}
	}
	rt.mu.Unlock()
	for _, c := range cancelled {
		rt.sendCancel(c, "session ended")
	}
	rt.settle(s)
	rt.dropSubscriptions(s.id)
}

// --- Progress ---------------------------------------------------------------

// remapToken replaces the progressToken of a request's _meta with one that
// is unique across Sessions. It returns the params to send, the new token and
// the client's own (raw), or the params untouched when there is no token.
func (rt *serverRoute) remapToken(params json.RawMessage) (json.RawMessage, string, json.RawMessage) {
	var top map[string]json.RawMessage
	if json.Unmarshal(params, &top) != nil {
		return params, "", nil
	}
	var meta map[string]json.RawMessage
	if json.Unmarshal(top["_meta"], &meta) != nil {
		return params, "", nil
	}
	orig, ok := meta["progressToken"]
	if !ok {
		return params, "", nil
	}
	token := fmt.Sprintf("lmp-%d", rt.nextToken.Add(1))
	meta["progressToken"], _ = json.Marshal(token)
	top["_meta"], _ = json.Marshal(meta)
	out, err := json.Marshal(top)
	if err != nil {
		return params, "", nil
	}
	return out, token, orig
}

// backendProgress sends a progress notification to the Session that owns its
// token, under the token that Session chose.
func (rt *serverRoute) backendProgress(params json.RawMessage) {
	var top map[string]json.RawMessage
	if json.Unmarshal(params, &top) != nil {
		return
	}
	var token string
	if json.Unmarshal(top["progressToken"], &token) != nil {
		return
	}
	// cancelled is guarded by rt.mu, so what is needed is copied under it.
	var (
		sess    *session
		origTok json.RawMessage
	)
	rt.mu.Lock()
	if call := rt.tokens[token]; call != nil && !call.cancelled {
		sess, origTok = call.sess, call.origTok
	}
	rt.mu.Unlock()
	if sess == nil {
		return // finished, or nobody wants it
	}
	top["progressToken"] = origTok
	out, err := json.Marshal(top)
	if err != nil {
		return
	}
	sess.notify(methodProgress, out)
}

// --- Backend notifications ----------------------------------------------------

// backendNotification routes a notification the Backend sent.
func (rt *serverRoute) backendNotification(m *jsonrpc.Request) {
	switch {
	case m.Method == methodProgress:
		rt.backendProgress(m.Params)
	case m.Method == methodCancelled:
		rt.backendCancelled(m.Params)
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

// --- Client notifications -----------------------------------------------------

// clientNotification handles a notification a Session sent. None of them
// ever starts a Backend: a stopped Backend just drops them.
func (rt *serverRoute) clientNotification(s *session, m *jsonrpc.Request) {
	switch m.Method {
	case methodCancelled:
		rt.clientCancelled(s, m.Params)
	case methodRootsChanged:
		if rt.target("roots") != s { // only a Session a roots/list could go to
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
		rt.forward(s, req, nil)
		return
	}
	params := append(json.RawMessage(nil), req.Params...)
	rt.forward(s, req, func(resp *jsonrpc.Response) {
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
		rt.forward(s, req, nil)
		return
	}
	action, pending := rt.replay.subscribe(s.id, uri)
	if rt.session(s.id) != s { // ended before it registered: sessionEnded may have missed it
		rt.dropSubscriptions(s.id)
	}
	switch action {
	case subForward:
		rt.forward(s, req, func(resp *jsonrpc.Response) {
			rerr := errSubscribeLost(rt.srv.Name)
			if resp != nil {
				rerr = resp.Error
			}
			if rt.replay.resolve(uri, rerr) {
				go rt.unsubscribeBackend(uri) // every Session that wanted it has left
			}
		})
	case subWait:
		select {
		case <-pending.done:
		case <-s.ctx.Done():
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
	ctx, cancel := context.WithTimeout(rt.ctx, 10*time.Second)
	defer cancel()
	params, _ := json.Marshal(map[string]string{"uri": uri})
	if _, err := rt.request(ctx, methodUnsubscribe, params); err != nil {
		rt.log.Debug("unsubscribe not sent", "err", err)
	}
}

// replay brings a freshly started Backend back to the state it lost on a
// Reap or a crash: the logging level and the subscriptions. It runs after the
// replayed initialize, from the Start's own goroutine, and takes no hold:
// subscriptions never keep a Backend awake.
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
	resp, err := rt.request(ctx, method, params)
	switch {
	case err != nil:
		rt.log.Warn("replay after start failed", "method", method, "err", err)
	case resp.Error != nil:
		rt.log.Warn("backend refused a replayed request", "method", method, "err", resp.Error)
	}
}

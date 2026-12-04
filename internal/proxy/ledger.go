package proxy

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/JoeKarow/lazy-mcp-proxy/internal/backend"
	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
)

// The In flight ledger is one Server's record of the work its Backend still
// owes or is owed (GLOSSARY: In flight, ADR 0003 and 0006). Every item holds
// the Backend from before it is sent until it ends.
//
// Its lock is never held with another lock or across I/O: output goes through
// the outbox after unlocking, timer callbacks included. It reaches the Backend
// only through backendPort and the clock, so ledger_test.go needs no process.

// What an In flight request is errored with when its Backend exits and when
// the proxy shuts down (issue #8). errShutdown is also the cause that ends the
// ctx of a request waiting for a Backend when Shutdown begins.
const (
	reasonBackendExited = "backend exited"
	reasonShutdown      = "proxy is shutting down"
)

var errShutdown = errors.New(reasonShutdown)

// codeServerRequestTimeout is the proxy's code for a Backend request to a
// Session that went unanswered for the server-request timeout.
const codeServerRequestTimeout = -32012

// Methods the Backend may call on a client, with the capability each needs.
// Sampling is never advertised to the Backend (ADR 0003).
var serverRequestCapability = map[string]string{
	"roots/list":         "roots",
	"elicitation/create": "elicitation",
}

// backendPort is what the ledger needs of a Backend. backend.Backend
// satisfies it.
type backendPort interface {
	// Acquire starts the Backend if need be and takes a hold on it.
	Acquire(ctx context.Context) (release func(), err error)
	// Hold marks one item In flight; release is idempotent.
	Hold() (release func())
	// NextID is the next id in the Backend's own id space.
	NextID() jsonrpc.ID
}

// outbox is where the ledger's output goes. It is called only after the
// ledger has unlocked, from whatever goroutine ended the item, timers
// included.
type outbox interface {
	// SendBackend writes a message to the running Backend; sid names the
	// Session it belongs to for the logs, empty for none.
	SendBackend(ctx context.Context, sid string, msg jsonrpc.Message) error
	// WriteSession writes a message to a Session. An error means it was not
	// delivered (no GET stream, or the Session ended).
	WriteSession(s ledgerSession, msg jsonrpc.Message) error
}

// ledgerSession is a Session as the ledger sees it.
type ledgerSession interface {
	// ID identifies the Session; it is unique and never reused.
	ID() string
	// can reports whether the client advertised the capability (roots,
	// elicitation) in its initialize.
	can(capability string) bool
}

// clock starts a timer that runs f once after d and returns what stops it.
// The default is time.AfterFunc; tests use a manual one.
type clock func(d time.Duration, f func()) (stop func() bool)

func realClock(d time.Duration, f func()) func() bool { return time.AfterFunc(d, f).Stop }

type ledgerConfig struct {
	server  string // for error messages
	be      backendPort
	out     outbox
	after   clock         // default realClock
	grace   time.Duration // how long a cancelled request stays In flight
	srvWait time.Duration // how long a Backend request waits for its Session
	log     *slog.Logger
}

// callKey names a request of one Session by the id the client chose.
type callKey struct {
	sid string
	id  jsonrpc.ID
}

// sessionCall is a request a Session sent, forwarded to the Backend and not
// yet answered. A cancelled one stays In flight (its hold kept) until the
// Backend replies or the cancel grace passes; its reply is then dropped.
type sessionCall struct {
	sess     ledgerSession
	clientID jsonrpc.ID
	key      int64           // the Backend's id for it
	release  func()          // the In flight hold; end releases it
	token    string          // the progress token the Backend sees, if the request had one
	origTok  json.RawMessage // the token the client chose
	done     func(*jsonrpc.Response)

	cancelled bool        // guarded by ledger.mu while in the table
	stopGrace func() bool // stops the grace of a cancelled call
	// sent is set once the request is written to the Backend. A cancel
	// before that is owed: Forward sends it after the request, with
	// cancelReason, so the Backend never sees a cancel for an id it does not
	// know yet. Both guarded by ledger.mu.
	sent, cancelOwed bool
	cancelReason     string
}

// serverCall is a Backend request to a Session, not yet answered. It is In
// flight: it holds the Backend until it ends.
type serverCall struct {
	sess      ledgerSession
	backendID jsonrpc.ID // the id the Backend used
	clientID  jsonrpc.ID // the id the Session sees
	release   func()
	stopTimer func() bool
}

type ledger struct {
	ledgerConfig

	nextToken atomic.Int64 // progress tokens handed to the Backend
	nextSrvID atomic.Int64 // ids of the Backend's requests to Sessions

	mu       sync.Mutex
	down     bool                             // Shutdown began: Forward refuses
	waiters  sync.WaitGroup                   // Forwards still waiting for a Backend; Add only while !down
	calls    map[int64]*sessionCall           // Backend request id -> originator
	own      map[int64]chan *jsonrpc.Response // Backend request id -> the proxy's own waiter (buffered)
	waiting  map[callKey]context.CancelCauseFunc
	tokens   map[string]*sessionCall // remapped progress token -> originator
	srvCalls map[callKey]*serverCall // Backend requests to Sessions, by Session and id sent
	srvByID  map[jsonrpc.ID]*serverCall
}

func newLedger(cfg ledgerConfig) *ledger {
	l := &ledger{
		ledgerConfig: cfg,
		calls:        map[int64]*sessionCall{},
		own:          map[int64]chan *jsonrpc.Response{},
		waiting:      map[callKey]context.CancelCauseFunc{},
		tokens:       map[string]*sessionCall{},
		srvCalls:     map[callKey]*serverCall{},
		srvByID:      map[jsonrpc.ID]*serverCall{},
	}
	if l.after == nil {
		l.after = realClock
	}
	if l.log == nil {
		l.log = slog.New(slog.DiscardHandler)
	}
	return l
}

// --- errors ---------------------------------------------------------------------

func (l *ledger) rpcErr(code int64, msg string) *jsonrpc.Error {
	return rpcErrorFor(l.server, code, msg)
}

// rpcErrorFor is a JSON-RPC error that names the Server.
func rpcErrorFor(server string, code int64, msg string) *jsonrpc.Error {
	return &jsonrpc.Error{Code: code, Message: fmt.Sprintf("server %q: %s", server, msg)}
}

// backendRPCError maps an error from the Backend layer to a JSON-RPC error
// that names the Server (a StartError already does).
func backendRPCError(server string, err error) *jsonrpc.Error {
	var se *backend.StartError
	if errors.As(err, &se) {
		return &jsonrpc.Error{Code: int64(se.Code), Message: se.Error()}
	}
	return rpcErrorFor(server, jsonrpc.CodeInternalError, err.Error())
}

// --- outbox helpers -------------------------------------------------------------

func (l *ledger) reply(s ledgerSession, resp *jsonrpc.Response) {
	if err := l.out.WriteSession(s, resp); err != nil {
		l.log.Debug("response not delivered", "session", s.ID(), "err", err)
	}
}

func (l *ledger) notify(s ledgerSession, method string, params json.RawMessage) {
	if err := l.out.WriteSession(s, &jsonrpc.Request{Method: method, Params: params}); err != nil {
		l.log.Debug("notification not delivered", "session", s.ID(), "method", method, "err", err)
	}
}

// answerBackend answers a request the Backend made, if it still runs.
func (l *ledger) answerBackend(id jsonrpc.ID, result json.RawMessage, rerr error) {
	resp := &jsonrpc.Response{ID: id, Result: result, Error: rerr}
	if err := l.out.SendBackend(context.Background(), "", resp); err != nil {
		l.log.Debug("answering a backend request failed", "err", err)
	}
}

// --- Requests of Sessions -------------------------------------------------------

// Forward sends a Session's request to the Backend under a fresh id and
// arranges for the answer to find its way back to the Session. It owns the
// whole path: register as waiting (so a cancel before the send stops it),
// Acquire the Backend, remap the id and the progress token, register In
// flight, send. It blocks for as long as a Start takes, so callers run it on
// their own goroutine. ctx ends with the Session.
//
// done, if set, runs exactly once when the request ends however it ends: with
// the Backend's answer (or the error the Session gets), or nil when none will
// be delivered (cancelled, abandoned, dropped after its grace). It runs after
// the ledger unlocks and before the Session is answered.
func (l *ledger) Forward(ctx context.Context, s ledgerSession, req *jsonrpc.Request, done func(*jsonrpc.Response)) {
	if !l.beginWait() {
		l.end(&sessionCall{sess: s, clientID: req.ID, release: func() {}, done: done}, l.shutdownReply())
		return
	}
	wait := callKey{s.ID(), req.ID}
	ctx, cancel := l.register(ctx, wait)
	defer cancel(nil)

	release, err := l.be.Acquire(ctx)
	if release == nil {
		release = func() {}
	}
	id := l.be.NextID()
	params, token, origTok := l.remapToken(req.Params)
	c := &sessionCall{
		sess: s, clientID: req.ID, key: id.Raw().(int64), release: release,
		token: token, origTok: origTok, done: done,
	}

	l.mu.Lock()
	delete(l.waiting, wait)
	abandoned := ctx.Err() != nil // cancelled, or its Session ended, or Shutdown
	if err == nil && !abandoned && !l.down {
		l.calls[c.key] = c
		if token != "" {
			l.tokens[token] = c
		}
	}
	shutdown := l.down && (!abandoned || errors.Is(context.Cause(ctx), errShutdown))
	l.mu.Unlock()
	if shutdown || abandoned || err != nil {
		var resp *jsonrpc.Response // nil when nobody is to be answered
		switch {
		case shutdown:
			resp = l.shutdownReply()
		case abandoned:
		default:
			resp = &jsonrpc.Response{Error: backendRPCError(l.server, err)}
		}
		l.end(c, resp)
		l.waiters.Done() // after the reply: Shutdown returns, and the Sessions close, only then
		return
	}
	l.waiters.Done()

	err = l.out.SendBackend(ctx, s.ID(), &jsonrpc.Request{ID: id, Method: req.Method, Params: params})
	if err != nil {
		if l.take(c.key) != nil {
			l.end(c, &jsonrpc.Response{Error: backendRPCError(l.server, err)})
		}
		return
	}
	l.mu.Lock()
	c.sent = true
	owed, reason := c.cancelOwed && l.calls[c.key] == c, c.cancelReason
	l.mu.Unlock()
	if owed {
		l.sendCancel(c, reason)
	}
}

// Wait lets a Session's request that waits on something other than the Backend
// (a shared pending subscribe) be cancelled by the client: ClientCancelled ends
// the returned ctx, and the request is never answered. end must be called when
// the wait is over.
func (l *ledger) Wait(ctx context.Context, s ledgerSession, id jsonrpc.ID) (context.Context, func()) {
	key := callKey{s.ID(), id}
	ctx, cancel := l.register(ctx, key)
	return ctx, func() {
		l.mu.Lock()
		delete(l.waiting, key)
		l.mu.Unlock()
		cancel(nil)
	}
}

// register records a request as waiting, so a client cancel ends the ctx, and
// so does Shutdown, with errShutdown as the cause (born ended once it began).
func (l *ledger) register(ctx context.Context, key callKey) (context.Context, context.CancelCauseFunc) {
	ctx, cancel := context.WithCancelCause(ctx)
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.down {
		cancel(errShutdown)
		return ctx, cancel
	}
	l.waiting[key] = cancel
	return ctx, cancel
}

// beginWait counts a Forward that is about to wait for a Backend, so Shutdown
// can wait for its answer. False once Shutdown began.
func (l *ledger) beginWait() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.down {
		return false
	}
	l.waiters.Add(1)
	return true
}

func (l *ledger) shutdownReply() *jsonrpc.Response {
	return &jsonrpc.Response{Error: l.rpcErr(jsonrpc.CodeInternalError, reasonShutdown)}
}

// end finishes a session call that has left the table (or never entered it):
// its grace stops, its hold goes, done runs and, unless the client gave up or
// resp is nil, the Session is answered. This is the one place a session
// call's hold is released.
func (l *ledger) end(c *sessionCall, resp *jsonrpc.Response) {
	if c.stopGrace != nil {
		c.stopGrace()
	}
	c.release()
	if resp == nil || c.cancelled { // the client gave up: a reply, however late, is dropped
		if c.done != nil {
			c.done(nil)
		}
		return
	}
	if c.done != nil {
		c.done(resp)
	}
	l.reply(c.sess, &jsonrpc.Response{ID: c.clientID, Result: resp.Result, Error: resp.Error})
}

// take removes an In flight call from the table (and its progress token), or
// returns nil when something else already did.
func (l *ledger) take(key int64) *sessionCall {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.takeLocked(key)
}

func (l *ledger) takeLocked(key int64) *sessionCall {
	c, ok := l.calls[key]
	if !ok {
		return nil
	}
	delete(l.calls, key)
	if c.token != "" {
		delete(l.tokens, c.token)
	}
	return c
}

// sessionOf is the Session an In flight request belongs to, empty if none
// (for the wire log).
func (l *ledger) sessionOf(id jsonrpc.ID) string {
	key, ok := id.Raw().(int64)
	if !ok {
		return ""
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if c := l.calls[key]; c != nil {
		return c.sess.ID()
	}
	return ""
}

// Response routes the Backend's answer to the request it belongs to.
func (l *ledger) Response(resp *jsonrpc.Response) {
	key, ok := resp.ID.Raw().(int64)
	if !ok {
		return
	}
	l.mu.Lock()
	c := l.takeLocked(key)
	o := l.own[key]
	delete(l.own, key)
	l.mu.Unlock()
	switch {
	case c != nil:
		l.end(c, resp)
		l.settle(c.sess)
	case o != nil:
		o <- resp
	default:
		l.log.Debug("response for an unknown request id", "id", key) // a dropped late reply, usually
	}
}

// Request is a request of the proxy's own to the running Backend (Refresh,
// relist, replay, unsubscribe), answered through the same id remap as a
// Session's. It takes a hold before sending and releases it when the answer
// has come or the caller gave up, so a Reap that has begun finds it as an
// ErrNotRunning from the send, and one still to come waits.
func (l *ledger) Request(ctx context.Context, method string, params json.RawMessage) (*jsonrpc.Response, error) {
	release := l.be.Hold()
	defer release()
	id := l.be.NextID()
	key := id.Raw().(int64)
	o := make(chan *jsonrpc.Response, 1)
	l.mu.Lock()
	l.own[key] = o
	l.mu.Unlock()
	forget := func() {
		l.mu.Lock()
		delete(l.own, key)
		l.mu.Unlock()
	}
	if err := l.out.SendBackend(ctx, "", &jsonrpc.Request{ID: id, Method: method, Params: params}); err != nil {
		forget()
		return nil, err
	}
	select {
	case resp := <-o:
		return resp, nil
	case <-ctx.Done():
		forget()
		return nil, ctx.Err()
	}
}

// BackendExited errors every request that was waiting on the dead Backend.
// Its requests to Sessions are cancelled toward them.
func (l *ledger) BackendExited() { l.failInFlight(reasonBackendExited) }

// Shutdown is the ledger's part of the proxy shutting down (issue #8): from
// here on Forward refuses, every Forward still waiting for a Backend is
// answered with the shutdown error before Shutdown returns, and everything In
// flight is errored. The caller closes the Sessions after, so each reply is
// written while its Session's connection is open.
func (l *ledger) Shutdown() {
	l.mu.Lock()
	l.down = true
	for _, cancel := range l.waiting {
		cancel(errShutdown)
	}
	l.mu.Unlock()
	l.waiters.Wait() // a Forward registering after this sees down
	l.failInFlight(reasonShutdown)
}

// failInFlight errors everything In flight with reason: the Sessions' requests
// and the proxy's own get a -32603 naming the Server; the Backend's requests
// to Sessions are cancelled toward them.
func (l *ledger) failInFlight(reason string) {
	l.mu.Lock()
	calls := l.calls
	l.calls = map[int64]*sessionCall{}
	l.tokens = map[string]*sessionCall{}
	own := l.own
	l.own = map[int64]chan *jsonrpc.Response{}
	srvCalls := l.dropServerCallsLocked(func(*serverCall) bool { return true })
	l.mu.Unlock()
	for _, c := range calls {
		l.end(c, &jsonrpc.Response{Error: l.rpcErr(jsonrpc.CodeInternalError, reason)})
	}
	for _, o := range own {
		o <- &jsonrpc.Response{Error: l.rpcErr(jsonrpc.CodeInternalError, reason)}
	}
	for _, c := range srvCalls {
		l.finishServerCall(c, nil, true)
	}
}

// --- Client cancellation --------------------------------------------------------

// ClientCancelled is a Session's cancel of its request id: it is forwarded
// under the Backend's id, and the request stays In flight until the Backend
// replies or the cancel grace passes.
func (l *ledger) ClientCancelled(s ledgerSession, id jsonrpc.ID, reason string) {
	l.mu.Lock()
	if cancel, ok := l.waiting[callKey{s.ID(), id}]; ok {
		cancel(nil) // still waiting for a Backend: it is never sent
		l.mu.Unlock()
		return
	}
	var call *sessionCall
	for _, c := range l.calls {
		if c.sess.ID() == s.ID() && c.clientID == id && !c.cancelled {
			call = c
			break
		}
	}
	if call == nil {
		l.mu.Unlock()
		return // already answered, or never ours (served from the cache)
	}
	sendNow := l.markCancelledLocked(call, reason)
	l.mu.Unlock()
	if sendNow {
		l.sendCancel(call, reason)
	}
	l.settle(s)
}

// markCancelledLocked starts the grace of a call whose client gave up on it
// and reports whether the cancel can go to the Backend now; if the request is
// not written yet, Forward sends it after.
func (l *ledger) markCancelledLocked(c *sessionCall, reason string) (sendNow bool) {
	c.cancelled = true
	c.stopGrace = l.after(l.grace, func() { l.graceEnded(c) })
	if !c.sent {
		c.cancelOwed, c.cancelReason = true, reason
	}
	return c.sent
}

// graceEnded releases a cancelled request whose Backend never replied.
func (l *ledger) graceEnded(c *sessionCall) {
	l.mu.Lock()
	if l.calls[c.key] != c {
		l.mu.Unlock()
		return
	}
	l.takeLocked(c.key)
	l.mu.Unlock()
	l.log.Debug("cancelled request released after its grace", "id", c.key)
	l.end(c, nil)
}

// sendCancel tells the Backend to cancel a call, under the Backend's id.
func (l *ledger) sendCancel(c *sessionCall, reason string) {
	params := cancelParams(c.key, reason)
	if err := l.out.SendBackend(context.Background(), c.sess.ID(), &jsonrpc.Request{Method: methodCancelled, Params: params}); err != nil {
		l.log.Debug("cancel not sent to the backend", "err", err)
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

// SessionEnded cancels what an ended Session still has In flight the way a
// client cancel does and errors the Backend's requests to it. (A request
// still waiting for a Backend sees its ctx end with the Session.)
func (l *ledger) SessionEnded(s ledgerSession) {
	l.mu.Lock()
	const reason = "session ended"
	var cancelled []*sessionCall
	for _, c := range l.calls {
		if c.sess.ID() == s.ID() && !c.cancelled && l.markCancelledLocked(c, reason) {
			cancelled = append(cancelled, c)
		}
	}
	l.mu.Unlock()
	for _, c := range cancelled {
		l.sendCancel(c, reason)
	}
	l.settle(s)
}

// --- Progress -------------------------------------------------------------------

// remapToken replaces the progressToken of a request's _meta with one that
// is unique across Sessions. It returns the params to send, the new token and
// the client's own (raw), or the params untouched when there is no token.
func (l *ledger) remapToken(params json.RawMessage) (json.RawMessage, string, json.RawMessage) {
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
	token := fmt.Sprintf("lmp-%d", l.nextToken.Add(1))
	meta["progressToken"], _ = json.Marshal(token)
	top["_meta"], _ = json.Marshal(meta)
	out, err := json.Marshal(top)
	if err != nil {
		return params, "", nil
	}
	return out, token, orig
}

// Progress sends a progress notification the Backend made to the Session that
// owns its token, under the token that Session chose. One for a request that
// ended or was cancelled is dropped.
func (l *ledger) Progress(params json.RawMessage) {
	var top map[string]json.RawMessage
	if json.Unmarshal(params, &top) != nil {
		return
	}
	var token string
	if json.Unmarshal(top["progressToken"], &token) != nil {
		return
	}
	// cancelled is guarded by l.mu, so what is needed is copied under it.
	var (
		sess    ledgerSession
		origTok json.RawMessage
	)
	l.mu.Lock()
	if c := l.tokens[token]; c != nil && !c.cancelled {
		sess, origTok = c.sess, c.origTok
	}
	l.mu.Unlock()
	if sess == nil {
		return // finished, or nobody wants it
	}
	top["progressToken"] = origTok
	out, err := json.Marshal(top)
	if err != nil {
		return
	}
	l.notify(sess, methodProgress, out)
}

// --- Backend requests to Sessions -----------------------------------------------

// ServerRequest routes one request the Backend made of its client (ADR 0003).
// The caller runs it on the Backend's read loop, in the order of the
// Backend's messages: the Session is picked and the call registered then, as
// the In flight table stands when the request arrives, so a later reply that
// ends the triggering call, or the Backend's exit, finds it registered and
// ends it. What it returns does the I/O (the write to the Session, or the
// answer to the Backend), so the caller runs that off the read loop; it sends
// nothing for a call that ended in between.
func (l *ledger) ServerRequest(m *jsonrpc.Request) (deliver func()) {
	if m.Method == "ping" {
		return func() { l.answerBackend(m.ID, json.RawMessage(`{}`), nil) }
	}
	capability, ok := serverRequestCapability[m.Method]
	if !ok {
		return func() {
			l.answerBackend(m.ID, nil, l.rpcErr(jsonrpc.CodeMethodNotFound, "method not found: "+m.Method))
		}
	}
	// Picking the Session and registering the call are one critical section:
	// if the call that triggered this request ended in between, settle would
	// run before the registration and strand it until the timeout.
	release := l.be.Hold()
	l.mu.Lock()
	s := l.targetLocked(capability)
	if s == nil {
		l.mu.Unlock()
		release()
		return func() {
			l.answerBackend(m.ID, nil, l.rpcErr(jsonrpc.CodeMethodNotFound,
				fmt.Sprintf("%s needs exactly one Session with a request In flight that advertised %s", m.Method, capability)))
		}
	}
	clientID, _ := jsonrpc.MakeID(float64(l.nextSrvID.Add(1)))
	c := &serverCall{sess: s, backendID: m.ID, clientID: clientID, release: release}
	key := callKey{s.ID(), clientID}
	l.srvCalls[key] = c
	l.srvByID[m.ID] = c
	c.stopTimer = l.after(l.srvWait, func() { l.serverCallTimedOut(c) })
	l.mu.Unlock()
	return func() {
		l.mu.Lock()
		live := l.srvCalls[key] == c
		l.mu.Unlock()
		if !live {
			return // its call, its Session or its Backend ended first, and that answered it
		}
		if err := l.out.WriteSession(s, &jsonrpc.Request{ID: clientID, Method: m.Method, Params: m.Params}); err != nil {
			// No GET stream (or the Session just ended): fail fast, and there is
			// nothing to cancel at the client.
			l.log.Debug("backend request not delivered", "session", s.ID(), "method", m.Method, "err", err)
			if l.dropServerCall(c) {
				l.finishServerCall(c, &jsonrpc.Response{Error: l.rpcErr(jsonrpc.CodeMethodNotFound,
					m.Method+": the Session has no GET stream to receive it on")}, false)
			}
		}
	}
}

// RootsChanged forwards a Session's roots/list_changed to the Backend, but only
// when that Session is the one a roots/list would go to.
func (l *ledger) RootsChanged(s ledgerSession, params json.RawMessage) {
	l.mu.Lock()
	t := l.targetLocked("roots")
	l.mu.Unlock()
	if t == nil || t.ID() != s.ID() {
		return
	}
	if err := l.out.SendBackend(context.Background(), s.ID(), &jsonrpc.Request{Method: methodRootsChanged, Params: params}); err != nil {
		l.log.Debug("notification dropped, no backend running", "method", methodRootsChanged)
	}
}

// targetLocked is the only Session with a request In flight, if it advertised
// the capability. A cancelled request does not count (abandoned), and neither
// do the proxy's own, which are not in this table.
func (l *ledger) targetLocked(capability string) ledgerSession {
	var sole ledgerSession
	for _, c := range l.calls {
		if c.cancelled {
			continue
		}
		if sole != nil && sole.ID() != c.sess.ID() {
			return nil
		}
		sole = c.sess
	}
	if sole == nil || !sole.can(capability) {
		return nil
	}
	return sole
}

// ClientResponse is a Session's answer to a Backend request. One that has
// already ended (timed out, cancelled) is dropped.
func (l *ledger) ClientResponse(s ledgerSession, resp *jsonrpc.Response) {
	l.mu.Lock()
	c := l.srvCalls[callKey{s.ID(), resp.ID}]
	if c != nil {
		l.removeServerCallLocked(c)
	}
	l.mu.Unlock()
	if c == nil {
		l.log.Debug("late or unknown response from a Session", "session", s.ID())
		return
	}
	l.finishServerCall(c, &jsonrpc.Response{Result: resp.Result, Error: resp.Error}, false)
}

// BackendCancelled is the Backend cancelling a request of its own: the cancel
// goes to the Session that holds it.
func (l *ledger) BackendCancelled(id jsonrpc.ID) {
	l.mu.Lock()
	c := l.srvByID[id]
	if c != nil {
		l.removeServerCallLocked(c)
	}
	l.mu.Unlock()
	if c == nil {
		return
	}
	c.stopTimer()
	c.release()
	l.notify(c.sess, methodCancelled, cancelParams(c.clientID.Raw(), "cancelled by the server"))
}

func (l *ledger) removeServerCallLocked(c *serverCall) {
	delete(l.srvCalls, callKey{c.sess.ID(), c.clientID})
	delete(l.srvByID, c.backendID)
}

// dropServerCall removes c from the tables; false means it already ended.
func (l *ledger) dropServerCall(c *serverCall) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.srvCalls[callKey{c.sess.ID(), c.clientID}] != c {
		return false
	}
	l.removeServerCallLocked(c)
	return true
}

// dropServerCallsLocked removes and returns every call match selects.
func (l *ledger) dropServerCallsLocked(match func(*serverCall) bool) []*serverCall {
	var out []*serverCall
	for _, c := range l.srvCalls {
		if match(c) {
			out = append(out, c)
		}
	}
	for _, c := range out {
		l.removeServerCallLocked(c)
	}
	return out
}

// finishServerCall ends a call already removed from the tables: the timer
// stops, the hold goes (the one place a server call's hold is released, apart
// from the Backend cancelling the call), the Backend is sent answer (nil when
// it is gone and there is nobody to tell) and, when cancelSession, the
// Session is told to cancel the request (not when it never received it).
func (l *ledger) finishServerCall(c *serverCall, answer *jsonrpc.Response, cancelSession bool) {
	c.stopTimer()
	c.release()
	if answer != nil {
		l.answerBackend(c.backendID, answer.Result, answer.Error)
	}
	if cancelSession {
		l.notify(c.sess, methodCancelled, cancelParams(c.clientID.Raw(), "the request ended"))
	}
}

func (l *ledger) serverCallTimedOut(c *serverCall) {
	if !l.dropServerCall(c) {
		return
	}
	l.finishServerCall(c, &jsonrpc.Response{Error: l.rpcErr(codeServerRequestTimeout,
		fmt.Sprintf("the Session did not answer within %s", l.srvWait))}, true)
}

// settle ends the Backend requests to a Session once it has no request left
// In flight to answer for: the call that triggered them has ended.
func (l *ledger) settle(s ledgerSession) {
	l.mu.Lock()
	for _, c := range l.calls {
		if c.sess.ID() == s.ID() && !c.cancelled {
			l.mu.Unlock()
			return
		}
	}
	ended := l.dropServerCallsLocked(func(c *serverCall) bool { return c.sess.ID() == s.ID() })
	l.mu.Unlock()
	for _, c := range ended {
		l.finishServerCall(c, &jsonrpc.Response{Error: l.rpcErr(jsonrpc.CodeInternalError, "the call that triggered this request ended")}, true)
	}
}

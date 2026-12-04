package proxy

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
)

// These tests drive the In flight ledger through its interface only: a fake
// Backend port (holds counted), a fake outbox that records what is sent and
// checks the ledger's lock is free whenever it is called, and a manual clock.
// No HTTP, no process.

const (
	testGrace   = 30 * time.Second
	testSrvWait = 10 * time.Minute
)

// --- fakes -----------------------------------------------------------------------

type fakeSession struct {
	id   string
	caps map[string]bool
}

func (s *fakeSession) ID() string        { return s.id }
func (s *fakeSession) can(c string) bool { return s.caps[c] }
func newSess(id string, caps ...string) *fakeSession {
	s := &fakeSession{id: id, caps: map[string]bool{}}
	for _, c := range caps {
		s.caps[c] = true
	}
	return s
}

// fakeBackend is the ledger's backendPort. Every hold is tracked, so a double
// release or a leak shows.
type fakeBackend struct {
	t *testing.T

	mu         sync.Mutex
	next       int64
	holds      int
	releases   int // releases that really released
	acquireErr error
	gate       chan struct{} // when set, Acquire waits for it (or its ctx)
	acquiring  chan struct{} // receives once per Acquire that is waiting on the gate
	onHold     func()        // runs in Hold, before the hold is taken
}

func (b *fakeBackend) take() func() {
	b.mu.Lock()
	b.holds++
	b.mu.Unlock()
	var once sync.Once
	return func() {
		once.Do(func() {
			b.mu.Lock()
			b.holds--
			b.releases++
			b.mu.Unlock()
		})
	}
}

func (b *fakeBackend) Acquire(ctx context.Context) (func(), error) {
	if b.gate != nil {
		b.acquiring <- struct{}{}
		select {
		case <-b.gate:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	if b.acquireErr != nil {
		return nil, b.acquireErr
	}
	return b.take(), nil
}

func (b *fakeBackend) Hold() func() {
	if b.onHold != nil {
		b.onHold()
	}
	return b.take()
}

func (b *fakeBackend) NextID() jsonrpc.ID {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.next++
	id, _ := jsonrpc.MakeID(float64(b.next))
	return id
}

func (b *fakeBackend) heldNow() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.holds
}

type sessionMsg struct {
	s   ledgerSession
	msg jsonrpc.Message
}

type backendMsg struct {
	sid   string
	msg   jsonrpc.Message
	holds int // holds out when it was sent
}

type fakeOutbox struct {
	t  *testing.T
	be *fakeBackend
	l  *ledger // set after newLedger, to check its lock is free on every call

	mu       sync.Mutex
	toBack   []backendMsg
	toSess   []sessionMsg
	sendErr  error
	writeErr map[string]error // by Session id
	events   []string
	onSend   func(msg jsonrpc.Message) // runs in SendBackend before the message is recorded (sent)
}

func (o *fakeOutbox) checkUnlocked() {
	if o.l == nil {
		return
	}
	if !o.l.mu.TryLock() {
		o.t.Error("the outbox was called with the ledger's lock held")
		return
	}
	o.l.mu.Unlock()
}

func (o *fakeOutbox) SendBackend(_ context.Context, sid string, msg jsonrpc.Message) error {
	o.checkUnlocked()
	o.mu.Lock()
	hook := o.onSend
	o.mu.Unlock()
	if hook != nil {
		hook(msg)
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.sendErr != nil {
		return o.sendErr
	}
	o.toBack = append(o.toBack, backendMsg{sid, msg, o.be.heldNow()})
	return nil
}

func (o *fakeOutbox) WriteSession(s ledgerSession, msg jsonrpc.Message) error {
	o.checkUnlocked()
	o.mu.Lock()
	defer o.mu.Unlock()
	if err := o.writeErr[s.ID()]; err != nil {
		return err
	}
	o.toSess = append(o.toSess, sessionMsg{s, msg})
	if _, ok := msg.(*jsonrpc.Response); ok {
		o.events = append(o.events, "reply")
	}
	return nil
}

func (o *fakeOutbox) event(e string) {
	o.mu.Lock()
	o.events = append(o.events, e)
	o.mu.Unlock()
}

// backendRequests are the requests (and notifications) sent to the Backend
// with method.
func (o *fakeOutbox) backendRequests(method string) []backendMsg {
	o.mu.Lock()
	defer o.mu.Unlock()
	var out []backendMsg
	for _, m := range o.toBack {
		if r, ok := m.msg.(*jsonrpc.Request); ok && r.Method == method {
			out = append(out, m)
		}
	}
	return out
}

// backendAnswers are the responses sent to the Backend.
func (o *fakeOutbox) backendAnswers() []*jsonrpc.Response {
	o.mu.Lock()
	defer o.mu.Unlock()
	var out []*jsonrpc.Response
	for _, m := range o.toBack {
		if r, ok := m.msg.(*jsonrpc.Response); ok {
			out = append(out, r)
		}
	}
	return out
}

// sessionResponses are the responses written to s.
func (o *fakeOutbox) sessionResponses(s ledgerSession) []*jsonrpc.Response {
	o.mu.Lock()
	defer o.mu.Unlock()
	var out []*jsonrpc.Response
	for _, m := range o.toSess {
		if r, ok := m.msg.(*jsonrpc.Response); ok && m.s.ID() == s.ID() {
			out = append(out, r)
		}
	}
	return out
}

// sessionRequests are the requests and notifications written to s with method
// ("" for all).
func (o *fakeOutbox) sessionRequests(s ledgerSession, method string) []*jsonrpc.Request {
	o.mu.Lock()
	defer o.mu.Unlock()
	var out []*jsonrpc.Request
	for _, m := range o.toSess {
		if r, ok := m.msg.(*jsonrpc.Request); ok && m.s.ID() == s.ID() && (method == "" || r.Method == method) {
			out = append(out, r)
		}
	}
	return out
}

type fakeTimer struct {
	at      time.Duration
	f       func()
	stopped bool
	fired   bool
}

// fakeClock is a manual clock: timers fire only when the test advances it.
type fakeClock struct {
	mu     sync.Mutex
	now    time.Duration
	timers []*fakeTimer
}

func (c *fakeClock) after(d time.Duration, f func()) func() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	t := &fakeTimer{at: c.now + d, f: f}
	c.timers = append(c.timers, t)
	return func() bool {
		c.mu.Lock()
		defer c.mu.Unlock()
		was := !t.stopped && !t.fired
		t.stopped = true
		return was
	}
}

// advance moves the clock and runs, on this goroutine, the timers that came due.
func (c *fakeClock) advance(d time.Duration) {
	c.mu.Lock()
	c.now += d
	var due []*fakeTimer
	for _, t := range c.timers {
		if !t.stopped && !t.fired && t.at <= c.now {
			t.fired = true
			due = append(due, t)
		}
	}
	c.mu.Unlock()
	for _, t := range due {
		t.f()
	}
}

func (c *fakeClock) pending() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	n := 0
	for _, t := range c.timers {
		if !t.stopped && !t.fired {
			n++
		}
	}
	return n
}

type ledgerEnv struct {
	t   *testing.T
	be  *fakeBackend
	out *fakeOutbox
	clk *fakeClock
	l   *ledger
}

func newLedgerEnv(t *testing.T) *ledgerEnv {
	t.Helper()
	e := &ledgerEnv{t: t, be: &fakeBackend{t: t}, clk: &fakeClock{}}
	e.out = &fakeOutbox{t: t, be: e.be, writeErr: map[string]error{}}
	e.l = newLedger(ledgerConfig{
		server: "srv", be: e.be, out: e.out, after: e.clk.after,
		grace: testGrace, srvWait: testSrvWait,
	})
	e.out.l = e.l
	return e
}

func cid(n int) jsonrpc.ID {
	id, _ := jsonrpc.MakeID(float64(n))
	return id
}

// doneLog records the done hook of one request.
type doneLog struct {
	mu    sync.Mutex
	calls []*jsonrpc.Response
	n     int
}

func (d *doneLog) hook(e *ledgerEnv) func(*jsonrpc.Response) {
	return func(r *jsonrpc.Response) {
		d.mu.Lock()
		d.n++
		d.calls = append(d.calls, r)
		d.mu.Unlock()
		e.out.event("done")
	}
}

func (d *doneLog) count() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.n
}

// call forwards a request from s (client id n) and returns the id the Backend
// saw it under and its done log. The fake Acquire does not block, so Forward
// has returned with the request sent.
func (e *ledgerEnv) call(s *fakeSession, n int, params string) (backendKey int64, d *doneLog) {
	e.t.Helper()
	d = &doneLog{}
	before := len(e.out.backendRequests("tools/call"))
	var p json.RawMessage
	if params != "" {
		p = json.RawMessage(params)
	}
	e.l.Forward(context.Background(), s, &jsonrpc.Request{ID: cid(n), Method: "tools/call", Params: p}, d.hook(e))
	sent := e.out.backendRequests("tools/call")
	if len(sent) != before+1 {
		e.t.Fatalf("Forward sent %d requests, want 1", len(sent)-before)
	}
	return sent[len(sent)-1].msg.(*jsonrpc.Request).ID.Raw().(int64), d
}

func (e *ledgerEnv) answer(key int64, result string) {
	id, _ := jsonrpc.MakeID(float64(key))
	e.l.Response(&jsonrpc.Response{ID: id, Result: json.RawMessage(result)})
}

func (e *ledgerEnv) crash() { e.l.BackendExited() }

// waitSent waits, bounded, until a request with method has gone to the Backend.
func (e *ledgerEnv) waitSent(method string) {
	e.t.Helper()
	waitFor(e.t, method+" sent to the Backend", func() bool { return len(e.out.backendRequests(method)) > 0 })
}

func errCode(t *testing.T, err error) int64 {
	t.Helper()
	var je *jsonrpc.Error
	if !errors.As(err, &je) {
		t.Fatalf("error %v is not a JSON-RPC error", err)
	}
	return je.Code
}

func (e *ledgerEnv) wantHolds(n int) {
	e.t.Helper()
	if got := e.be.heldNow(); got != n {
		e.t.Fatalf("holds out = %d, want %d", got, n)
	}
}

// serverRequest has the Backend call method on its client, as it does on the
// Backend's own goroutine, and returns the Backend id it used.
func (e *ledgerEnv) serverRequest(n int, method string) jsonrpc.ID {
	id := cid(1000 + n)
	e.l.ServerRequest(&jsonrpc.Request{ID: id, Method: method, Params: json.RawMessage(`{}`)})()
	return id
}

// --- targeting (ADR 0003) --------------------------------------------------------

func TestLedgerServerRequestTargeting(t *testing.T) {
	type setup struct {
		// the Sessions with a request In flight, and which of those cancelled it
		inFlight  []*fakeSession
		cancelled []*fakeSession
		method    string
	}
	a := func(caps ...string) *fakeSession { return newSess("a", caps...) }
	b := func(caps ...string) *fakeSession { return newSess("b", caps...) }
	tests := []struct {
		name      string
		build     func() setup
		wantTo    string // Session id the request goes to, "" for -32601
		wantRoute string
	}{
		{"one Session In flight with the capability", func() setup {
			return setup{inFlight: []*fakeSession{a("roots")}, method: "roots/list"}
		}, "a", ""},
		{"elicitation needs its own capability", func() setup {
			return setup{inFlight: []*fakeSession{a("roots")}, method: "elicitation/create"}
		}, "", ""},
		{"elicitation with the capability", func() setup {
			return setup{inFlight: []*fakeSession{a("elicitation")}, method: "elicitation/create"}
		}, "a", ""},
		{"two Sessions In flight", func() setup {
			return setup{inFlight: []*fakeSession{a("roots"), b("roots")}, method: "roots/list"}
		}, "", ""},
		{"one Session with two requests is still one Session", func() setup {
			s := a("roots")
			return setup{inFlight: []*fakeSession{s, s}, method: "roots/list"}
		}, "a", ""},
		{"capability missing", func() setup {
			return setup{inFlight: []*fakeSession{a()}, method: "roots/list"}
		}, "", ""},
		{"nobody In flight", func() setup {
			return setup{method: "roots/list"}
		}, "", ""},
		{"a cancelled call is excluded from targeting", func() setup {
			x, y := a("roots"), b("roots")
			return setup{inFlight: []*fakeSession{x, y}, cancelled: []*fakeSession{x}, method: "roots/list"}
		}, "b", ""},
		{"only cancelled calls In flight: nobody to ask", func() setup {
			x := a("roots")
			return setup{inFlight: []*fakeSession{x}, cancelled: []*fakeSession{x}, method: "roots/list"}
		}, "", ""},
		{"a method the proxy does not route", func() setup {
			return setup{inFlight: []*fakeSession{a("roots")}, method: "sampling/createMessage"}
		}, "", ""},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			e := newLedgerEnv(t)
			su := tc.build()
			n := 0
			for _, s := range su.inFlight {
				n++
				e.call(s, n, "")
			}
			for _, s := range su.cancelled {
				// cancel the first request of that Session
				e.l.ClientCancelled(s, cid(1), "")
			}
			holdsBefore := e.be.heldNow()
			id := e.serverRequest(1, su.method)
			if tc.wantTo == "" {
				answers := e.out.backendAnswers()
				if len(answers) != 1 || answers[0].ID != id {
					t.Fatalf("Backend answers %+v, want one for %v", answers, id)
				}
				if got := errCode(t, answers[0].Error); got != jsonrpc.CodeMethodNotFound {
					t.Fatalf("code %d, want %d", got, jsonrpc.CodeMethodNotFound)
				}
				if e.be.heldNow() != holdsBefore {
					t.Fatalf("a refused request leaked a hold")
				}
				return
			}
			var got *fakeSession
			for _, s := range append(append([]*fakeSession{}, su.inFlight...), b(), a()) {
				if len(e.out.sessionRequests(s, su.method)) > 0 {
					got = s
				}
			}
			if got == nil || got.id != tc.wantTo {
				t.Fatalf("delivered to %v, want %s", got, tc.wantTo)
			}
			if e.be.heldNow() != holdsBefore+1 {
				t.Fatalf("a server request must hold the Backend")
			}
		})
	}
}

func TestLedgerPingIsAnsweredAtOnce(t *testing.T) {
	e := newLedgerEnv(t)
	e.l.ServerRequest(&jsonrpc.Request{ID: cid(9), Method: "ping"})()
	if a := e.out.backendAnswers(); len(a) != 1 || string(a[0].Result) != `{}` {
		t.Fatalf("ping answers: %+v", a)
	}
	e.wantHolds(0)
}

// --- server requests ending ------------------------------------------------------

func TestLedgerServerRequestEnds(t *testing.T) {
	setup := func(t *testing.T) (*ledgerEnv, *fakeSession, int64, jsonrpc.ID) {
		e := newLedgerEnv(t)
		s := newSess("a", "roots")
		key, _ := e.call(s, 1, "")
		id := e.serverRequest(1, "roots/list")
		if len(e.out.sessionRequests(s, "roots/list")) != 1 {
			t.Fatal("request not delivered")
		}
		e.wantHolds(2) // the call and the server request
		return e, s, key, id
	}
	cancelNotice := func(e *ledgerEnv, s *fakeSession) *jsonrpc.Request {
		c := e.out.sessionRequests(s, methodCancelled)
		if len(c) != 1 {
			e.t.Fatalf("the Session got %d cancel notices, want 1", len(c))
		}
		return c[0]
	}

	t.Run("the Session answers", func(t *testing.T) {
		e, s, key, id := setup(t)
		srvReq := e.out.sessionRequests(s, "roots/list")[0]
		e.l.ClientResponse(s, &jsonrpc.Response{ID: srvReq.ID, Result: json.RawMessage(`{"roots":[]}`)})
		e.wantHolds(1)
		ans := e.out.backendAnswers()
		if len(ans) != 1 || ans[0].ID != id || string(ans[0].Result) != `{"roots":[]}` || ans[0].Error != nil {
			t.Fatalf("Backend answers: %+v", ans)
		}
		if e.clk.pending() != 0 {
			t.Fatalf("the server request's timeout was not stopped (%d timers)", e.clk.pending())
		}
		e.answer(key, `{}`)
		e.wantHolds(0)
		if len(e.out.sessionRequests(s, methodCancelled)) != 0 {
			t.Fatal("an answered request must not be cancelled at the Session")
		}
	})

	t.Run("its call ends: the server request is errored", func(t *testing.T) {
		e, s, key, id := setup(t)
		e.answer(key, `{}`)
		ans := e.out.backendAnswers()
		if len(ans) != 1 || ans[0].ID != id || errCode(t, ans[0].Error) != jsonrpc.CodeInternalError {
			t.Fatalf("Backend answers: %+v", ans)
		}
		cancelNotice(e, s)
		e.wantHolds(0)
	})

	t.Run("its call is cancelled: the server request is errored", func(t *testing.T) {
		e, s, _, id := setup(t)
		e.l.ClientCancelled(s, cid(1), "")
		ans := e.out.backendAnswers()
		if len(ans) != 1 || ans[0].ID != id || errCode(t, ans[0].Error) != jsonrpc.CodeInternalError {
			t.Fatalf("Backend answers: %+v", ans)
		}
		cancelNotice(e, s)
		e.wantHolds(1) // the cancelled call, until its grace
	})

	t.Run("no answer within the timeout", func(t *testing.T) {
		e, s, key, id := setup(t)
		e.clk.advance(testSrvWait - time.Second)
		if len(e.out.backendAnswers()) != 0 {
			t.Fatal("answered before the timeout")
		}
		e.clk.advance(time.Second)
		ans := e.out.backendAnswers()
		if len(ans) != 1 || ans[0].ID != id || errCode(t, ans[0].Error) != codeServerRequestTimeout {
			t.Fatalf("Backend answers: %+v", ans)
		}
		cancelNotice(e, s)
		e.wantHolds(1)
		e.answer(key, `{}`)
		e.wantHolds(0)
	})

	t.Run("a late answer after the timeout is dropped", func(t *testing.T) {
		e, s, _, _ := setup(t)
		srvReq := e.out.sessionRequests(s, "roots/list")[0]
		e.clk.advance(testSrvWait)
		e.l.ClientResponse(s, &jsonrpc.Response{ID: srvReq.ID, Result: json.RawMessage(`{}`)})
		if n := len(e.out.backendAnswers()); n != 1 {
			t.Fatalf("Backend answered %d times, want only the timeout", n)
		}
	})

	t.Run("the Backend cancels its request", func(t *testing.T) {
		e, s, _, id := setup(t)
		e.l.BackendCancelled(id)
		e.wantHolds(1)
		cancelNotice(e, s)
		if len(e.out.backendAnswers()) != 0 {
			t.Fatal("a cancelled request is not answered")
		}
	})

	t.Run("the Session ends", func(t *testing.T) {
		e, s, key, id := setup(t)
		e.l.SessionEnded(s)
		ans := e.out.backendAnswers()
		if len(ans) != 1 || ans[0].ID != id || ans[0].Error == nil {
			t.Fatalf("Backend answers: %+v", ans)
		}
		cancels := e.out.backendRequests(methodCancelled)
		if len(cancels) != 1 || cancels[0].sid != "a" {
			t.Fatalf("cancels to the Backend: %+v", cancels)
		}
		var p struct {
			RequestID int64  `json:"requestId"`
			Reason    string `json:"reason"`
		}
		_ = json.Unmarshal(cancels[0].msg.(*jsonrpc.Request).Params, &p)
		if p.RequestID != key || p.Reason != "session ended" {
			t.Fatalf("cancel params %+v, want request %d", p, key)
		}
		e.wantHolds(1) // the call stays In flight for its grace
		e.clk.advance(testGrace)
		e.wantHolds(0)
	})

	t.Run("the Session has no stream to receive it", func(t *testing.T) {
		e := newLedgerEnv(t)
		s := newSess("a", "roots")
		e.call(s, 1, "")
		e.out.writeErr["a"] = errors.New("no GET stream")
		id := e.serverRequest(1, "roots/list")
		ans := e.out.backendAnswers()
		if len(ans) != 1 || ans[0].ID != id || errCode(t, ans[0].Error) != jsonrpc.CodeMethodNotFound {
			t.Fatalf("Backend answers: %+v", ans)
		}
		e.wantHolds(1)
		delete(e.out.writeErr, "a")
		if len(e.out.sessionRequests(s, methodCancelled)) != 0 {
			t.Fatal("nothing to cancel at a Session that never received it")
		}
	})
}

// --- grace ------------------------------------------------------------------------

func TestLedgerCancelGrace(t *testing.T) {
	cancelled := func(t *testing.T) (*ledgerEnv, *fakeSession, int64, *doneLog) {
		e := newLedgerEnv(t)
		s := newSess("a")
		key, d := e.call(s, 1, "")
		e.l.ClientCancelled(s, cid(1), "changed my mind")
		cancels := e.out.backendRequests(methodCancelled)
		if len(cancels) != 1 {
			t.Fatalf("the Backend got %d cancels, want 1", len(cancels))
		}
		var p struct {
			RequestID int64  `json:"requestId"`
			Reason    string `json:"reason"`
		}
		_ = json.Unmarshal(cancels[0].msg.(*jsonrpc.Request).Params, &p)
		if p.RequestID != key || p.Reason != "changed my mind" {
			t.Fatalf("cancel %+v, want the Backend's id %d and the reason", p, key)
		}
		e.wantHolds(1) // still In flight
		return e, s, key, d
	}

	t.Run("the grace passes first", func(t *testing.T) {
		e, s, key, d := cancelled(t)
		e.clk.advance(testGrace - time.Second)
		e.wantHolds(1)
		e.clk.advance(time.Second)
		e.wantHolds(0)
		if d.count() != 1 || d.calls[0] != nil {
			t.Fatalf("done: %d calls %v, want one with nil", d.count(), d.calls)
		}
		e.answer(key, `{}`) // a late reply is dropped
		if len(e.out.sessionResponses(s)) != 0 {
			t.Fatal("a reply to a cancelled request reached the Session")
		}
	})

	t.Run("the Backend replies first", func(t *testing.T) {
		e, s, key, d := cancelled(t)
		e.answer(key, `{}`)
		e.wantHolds(0)
		if len(e.out.sessionResponses(s)) != 0 {
			t.Fatal("a reply to a cancelled request reached the Session")
		}
		if e.clk.pending() != 0 {
			t.Fatal("the grace timer was not stopped")
		}
		e.clk.advance(testGrace) // must not release a second time
		e.wantHolds(0)
		if d.count() != 1 {
			t.Fatalf("done ran %d times", d.count())
		}
		if e.be.releases != 1 {
			t.Fatalf("hold released %d times, want 1", e.be.releases)
		}
	})

	t.Run("cancelling twice is one cancel", func(t *testing.T) {
		e, s, _, _ := cancelled(t)
		e.l.ClientCancelled(s, cid(1), "")
		if n := len(e.out.backendRequests(methodCancelled)); n != 1 {
			t.Fatalf("%d cancels sent", n)
		}
	})

	t.Run("cancelling a request that is not In flight is nothing", func(t *testing.T) {
		e := newLedgerEnv(t)
		e.l.ClientCancelled(newSess("a"), cid(7), "")
		if len(e.out.backendRequests(methodCancelled)) != 0 {
			t.Fatal("a cancel for an unknown request went to the Backend")
		}
	})
}

// --- Forward ----------------------------------------------------------------------

func TestLedgerForwardAnswersUnderTheClientsId(t *testing.T) {
	e := newLedgerEnv(t)
	s := newSess("a")
	key, d := e.call(s, 42, "")
	if e.out.toBack[0].holds != 1 {
		t.Fatalf("the hold must be taken before the send, holds at send = %d", e.out.toBack[0].holds)
	}
	e.answer(key, `{"ok":true}`)
	got := e.out.sessionResponses(s)
	if len(got) != 1 || got[0].ID != cid(42) || string(got[0].Result) != `{"ok":true}` {
		t.Fatalf("Session got %+v", got)
	}
	e.wantHolds(0)
	e.out.mu.Lock()
	events := append([]string(nil), e.out.events...)
	e.out.mu.Unlock()
	if len(events) != 2 || events[0] != "done" || events[1] != "reply" || d.count() != 1 {
		t.Fatalf("events %v: done must run once, before the reply", events)
	}
}

func TestLedgerForwardFailures(t *testing.T) {
	tests := []struct {
		name  string
		setup func(e *ledgerEnv)
	}{
		{"the Backend cannot be started", func(e *ledgerEnv) { e.be.acquireErr = errors.New("no start") }},
		{"the send fails", func(e *ledgerEnv) { e.out.sendErr = errors.New("not running") }},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			e := newLedgerEnv(t)
			tc.setup(e)
			s := newSess("a")
			d := &doneLog{}
			e.l.Forward(context.Background(), s, &jsonrpc.Request{ID: cid(1), Method: "tools/call"}, d.hook(e))
			got := e.out.sessionResponses(s)
			if len(got) != 1 || got[0].ID != cid(1) || got[0].Error == nil {
				t.Fatalf("Session got %+v, want one error", got)
			}
			e.wantHolds(0)
			if d.count() != 1 || d.calls[0] == nil || d.calls[0].Error == nil {
				t.Fatalf("done: %v", d.calls)
			}
			e.out.sendErr = nil
			// Nothing was left In flight: a server request finds nobody.
			e.serverRequest(1, "roots/list")
			if len(e.out.sessionRequests(s, "")) != 0 {
				t.Fatal("a failed request was left In flight")
			}
		})
	}
}

func TestLedgerCancelBeforeSend(t *testing.T) {
	e := newLedgerEnv(t)
	e.be.gate = make(chan struct{})
	e.be.acquiring = make(chan struct{}, 1)
	s := newSess("a")
	d := &doneLog{}
	finished := make(chan struct{})
	go func() {
		defer close(finished)
		e.l.Forward(context.Background(), s, &jsonrpc.Request{ID: cid(1), Method: "tools/call"}, d.hook(e))
	}()
	<-e.be.acquiring // Forward is waiting on the Backend, registered as waiting
	e.l.ClientCancelled(s, cid(1), "")
	close(e.be.gate) // the Start completes after the cancel...
	<-finished
	if n := len(e.out.backendRequests("tools/call")); n != 0 {
		t.Fatalf("a request cancelled while waiting was sent (%d)", n)
	}
	if n := len(e.out.backendRequests(methodCancelled)); n != 0 {
		t.Fatalf("a request never sent was cancelled at the Backend (%d)", n)
	}
	if len(e.out.sessionResponses(s)) != 0 {
		t.Fatal("a cancelled request was answered")
	}
	e.wantHolds(0)
	if d.count() != 1 || d.calls[0] != nil {
		t.Fatalf("done: %v", d.calls)
	}
}

// A cancel that arrives after a request is registered In flight but before it
// is written goes to the Backend only after the request: one sent first
// would name an id the Backend has not seen, and the call would run on.
// The same holds for a Session that ends in that window.
func TestLedgerCancelBetweenRegisterAndWriteFollowsTheRequest(t *testing.T) {
	t.Parallel()
	for name, cancel := range map[string]func(e *ledgerEnv, s *fakeSession){
		"client cancel": func(e *ledgerEnv, s *fakeSession) { e.l.ClientCancelled(s, cid(1), "") },
		"Session ended": func(e *ledgerEnv, s *fakeSession) { e.l.SessionEnded(s) },
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			e := newLedgerEnv(t)
			s := newSess("a")
			var once sync.Once
			e.out.onSend = func(msg jsonrpc.Message) {
				if r, ok := msg.(*jsonrpc.Request); ok && r.Method == "tools/call" {
					once.Do(func() { cancel(e, s) })
				}
			}
			key, _ := e.call(s, 1, "")
			var order []string
			e.out.mu.Lock()
			for _, m := range e.out.toBack {
				order = append(order, m.msg.(*jsonrpc.Request).Method)
			}
			e.out.mu.Unlock()
			if strings.Join(order, " ") != "tools/call "+methodCancelled {
				t.Fatalf("the Backend got %v, want the request, then its cancel", order)
			}
			var p struct {
				RequestID int64 `json:"requestId"`
			}
			_ = json.Unmarshal(e.out.backendRequests(methodCancelled)[0].msg.(*jsonrpc.Request).Params, &p)
			if p.RequestID != key {
				t.Fatalf("cancel names %d, want %d", p.RequestID, key)
			}
			e.wantHolds(1) // In flight for the grace
		})
	}
}

func TestLedgerRootsChangedGoesOnlyFromTheSessionARootsRequestWouldGoTo(t *testing.T) {
	e := newLedgerEnv(t)
	a, b := newSess("a", "roots"), newSess("b", "roots")
	e.l.RootsChanged(a, nil) // nothing In flight
	e.l.Forward(context.Background(), a, &jsonrpc.Request{ID: cid(1), Method: "tools/call"}, nil)
	e.l.RootsChanged(b, nil) // b has nothing In flight
	if n := len(e.out.backendRequests(methodRootsChanged)); n != 0 {
		t.Fatalf("roots/list_changed reached the Backend %d times from a Session that is not the target", n)
	}
	e.l.RootsChanged(a, nil)
	if n := len(e.out.backendRequests(methodRootsChanged)); n != 1 {
		t.Fatalf("roots/list_changed from the target reached the Backend %d times, want 1", n)
	}
}

func TestLedgerCancelOfAWaitEndsItWithoutAReply(t *testing.T) {
	e := newLedgerEnv(t)
	s := newSess("a")
	ctx, end := e.l.Wait(context.Background(), s, cid(1))
	e.l.ClientCancelled(s, cid(1), "")
	if ctx.Err() == nil {
		t.Fatal("a cancel did not end the wait")
	}
	end()
	e.l.ClientCancelled(s, cid(1), "") // after the wait: nothing registered, nothing to do
	if n := len(e.out.backendRequests(methodCancelled)); n != 0 || len(e.out.sessionResponses(s)) != 0 {
		t.Fatalf("a cancelled wait sent %d cancels to the Backend and %d replies", n, len(e.out.sessionResponses(s)))
	}
	if len(e.l.waiting) != 0 {
		t.Fatal("the wait stayed registered after end")
	}
}

func TestLedgerSessionEndingWhileWaitingAbandonsTheRequest(t *testing.T) {
	e := newLedgerEnv(t)
	e.be.gate = make(chan struct{})
	e.be.acquiring = make(chan struct{}, 1)
	s := newSess("a")
	ctx, end := context.WithCancel(context.Background()) // the Session's context
	finished := make(chan struct{})
	go func() {
		defer close(finished)
		e.l.Forward(ctx, s, &jsonrpc.Request{ID: cid(1), Method: "tools/call"}, nil)
	}()
	<-e.be.acquiring
	end()
	<-finished
	if len(e.out.backendRequests("tools/call")) != 0 {
		t.Fatal("sent for a Session that ended")
	}
	e.wantHolds(0)
}

// --- crash ------------------------------------------------------------------------

func TestLedgerCrashDrainsEverything(t *testing.T) {
	e := newLedgerEnv(t)
	a, b := newSess("a", "roots"), newSess("b")
	_, da := e.call(a, 1, "")
	_, db := e.call(b, 1, "")
	_, dc := e.call(a, 2, "")
	e.l.ClientCancelled(a, cid(2), "")
	// A server request needs a sole Session: end b's call first.
	e.answer(e.out.backendRequests("tools/call")[1].msg.(*jsonrpc.Request).ID.Raw().(int64), `{}`)
	e.serverRequest(1, "roots/list")

	ownDone := make(chan *jsonrpc.Response, 1)
	go func() {
		resp, err := e.l.Request(context.Background(), "tools/list", nil)
		if err != nil {
			t.Errorf("own request: %v", err)
		}
		ownDone <- resp
	}()
	e.waitSent("tools/list")

	e.crash()

	if got := e.out.sessionResponses(a); len(got) != 1 || got[0].ID != cid(1) || errCode(t, got[0].Error) != jsonrpc.CodeInternalError {
		t.Fatalf("Session a got %+v, want -32603 for its live call (the cancelled one is dropped)", got)
	}
	if got := e.out.sessionResponses(b); len(got) != 1 { // b was answered normally before the crash
		t.Fatalf("Session b got %+v", got)
	}
	if da.count() != 1 || db.count() != 1 || dc.count() != 1 || dc.calls[0] != nil {
		t.Fatalf("done hooks: a=%d b=%d cancelled=%d", da.count(), db.count(), dc.count())
	}
	resp := <-ownDone
	if resp.Error == nil || errCode(t, resp.Error) != jsonrpc.CodeInternalError {
		t.Fatalf("own request got %+v", resp)
	}
	if len(e.out.sessionRequests(a, methodCancelled)) != 1 {
		t.Fatal("the Session was not told its server request was cancelled")
	}
	e.wantHolds(0)
	if e.clk.pending() != 0 {
		t.Fatalf("%d timers left running after a crash", e.clk.pending())
	}
}

// --- shutdown ---------------------------------------------------------------------

// wantShutdownReply fails unless got is one -32603 for client id n that says the
// proxy is shutting down.
func wantShutdownReply(t *testing.T, got []*jsonrpc.Response, n int) {
	t.Helper()
	if len(got) != 1 || got[0].ID != cid(n) || errCode(t, got[0].Error) != jsonrpc.CodeInternalError ||
		!strings.Contains(got[0].Error.Error(), "proxy is shutting down") {
		t.Fatalf("got %+v, want one -32603 for id %d saying the proxy is shutting down", got, n)
	}
}

func TestLedgerShutdownErrorsEverythingInFlight(t *testing.T) {
	e := newLedgerEnv(t)
	a, b := newSess("a"), newSess("b")
	_, da := e.call(a, 1, "")
	_, db := e.call(b, 1, "")
	ownDone := make(chan *jsonrpc.Response, 1)
	go func() {
		resp, _ := e.l.Request(context.Background(), "tools/list", nil)
		ownDone <- resp
	}()
	e.waitSent("tools/list")

	e.l.Shutdown()

	wantShutdownReply(t, e.out.sessionResponses(a), 1)
	wantShutdownReply(t, e.out.sessionResponses(b), 1)
	if da.count() != 1 || db.count() != 1 {
		t.Fatalf("done hooks: a=%d b=%d", da.count(), db.count())
	}
	if resp := <-ownDone; resp.Error == nil || !strings.Contains(resp.Error.Error(), "proxy is shutting down") {
		t.Fatalf("own request got %+v", resp)
	}
	e.wantHolds(0)
}

// A request still waiting for a Backend is answered before Shutdown returns
// (the caller closes the Sessions right after), and later ones are refused.
func TestLedgerShutdownAnswersAWaitingRequestAndRefusesLaterOnes(t *testing.T) {
	e := newLedgerEnv(t)
	e.be.gate = make(chan struct{}) // Acquire waits for a Start that never ends
	e.be.acquiring = make(chan struct{}, 2)
	s := newSess("a")
	finished := make(chan struct{})
	go func() {
		defer close(finished)
		e.l.Forward(context.Background(), s, &jsonrpc.Request{ID: cid(1), Method: "tools/call"}, nil)
	}()
	<-e.be.acquiring

	e.l.Shutdown()

	wantShutdownReply(t, e.out.sessionResponses(s), 1) // already written when Shutdown returns
	<-finished
	e.l.Forward(context.Background(), s, &jsonrpc.Request{ID: cid(2), Method: "tools/call"}, nil)
	if got := e.out.sessionResponses(s); len(got) != 2 || got[1].ID != cid(2) || got[1].Error == nil {
		t.Fatalf("a request after Shutdown got %+v, want an error", got)
	}
	if len(e.out.backendRequests("tools/call")) != 0 || len(e.be.acquiring) != 0 {
		t.Fatal("a request reached the Backend during shutdown")
	}
	e.wantHolds(0)
	if len(e.l.waiting) != 0 {
		t.Fatal("a waiting request stayed registered")
	}
}

// --- proxy-own requests -----------------------------------------------------------

func TestLedgerOwnRequestHoldsAndReleases(t *testing.T) {
	start := func(t *testing.T, e *ledgerEnv, ctx context.Context) <-chan struct{} {
		finished := make(chan struct{})
		go func() {
			defer close(finished)
			_, _ = e.l.Request(ctx, "tools/list", nil)
		}()
		e.waitSent("tools/list")
		return finished
	}

	t.Run("answered", func(t *testing.T) {
		e := newLedgerEnv(t)
		finished := start(t, e, context.Background())
		sent := e.out.backendRequests("tools/list")[0]
		if sent.holds != 1 {
			t.Fatalf("holds at the send = %d, want the hold taken first", sent.holds)
		}
		e.wantHolds(1)
		e.answer(sent.msg.(*jsonrpc.Request).ID.Raw().(int64), `{"tools":[]}`)
		<-finished
		e.wantHolds(0)
	})

	t.Run("abandoned", func(t *testing.T) {
		e := newLedgerEnv(t)
		ctx, cancel := context.WithCancel(context.Background())
		finished := start(t, e, ctx)
		e.wantHolds(1)
		cancel()
		<-finished
		e.wantHolds(0)
		// The late answer finds nothing.
		e.answer(e.out.backendRequests("tools/list")[0].msg.(*jsonrpc.Request).ID.Raw().(int64), `{}`)
	})

	t.Run("send fails", func(t *testing.T) {
		e := newLedgerEnv(t)
		e.out.sendErr = errors.New("not running")
		if _, err := e.l.Request(context.Background(), "tools/list", nil); err == nil {
			t.Fatal("want the send error")
		}
		e.wantHolds(0)
	})

	t.Run("is not a Session's request for targeting", func(t *testing.T) {
		e := newLedgerEnv(t)
		a := newSess("a", "roots")
		start(t, e, context.Background())
		e.call(a, 1, "")
		e.serverRequest(1, "roots/list")
		if len(e.out.sessionRequests(a, "roots/list")) != 1 {
			t.Fatal("a proxy-own request must not stop the sole Session being targeted")
		}
	})

	t.Run("a proxy-own request alone is nobody to ask", func(t *testing.T) {
		e := newLedgerEnv(t)
		start(t, e, context.Background())
		e.serverRequest(1, "roots/list")
		if got := e.out.backendAnswers(); len(got) != 1 || errCode(t, got[0].Error) != jsonrpc.CodeMethodNotFound {
			t.Fatalf("Backend answers %+v", got)
		}
	})
}

// --- progress ---------------------------------------------------------------------

func TestLedgerProgressTokens(t *testing.T) {
	e := newLedgerEnv(t)
	a, b := newSess("a"), newSess("b")
	keyA, _ := e.call(a, 1, `{"_meta":{"progressToken":"mine"}}`)
	_, _ = e.call(b, 1, `{"_meta":{"progressToken":"mine"}}`)
	sent := e.out.backendRequests("tools/call")
	tokenOf := func(i int) string {
		var p struct {
			Meta struct {
				ProgressToken string `json:"progressToken"`
			} `json:"_meta"`
		}
		_ = json.Unmarshal(sent[i].msg.(*jsonrpc.Request).Params, &p)
		return p.Meta.ProgressToken
	}
	ta, tb := tokenOf(0), tokenOf(1)
	if ta == "" || ta == "mine" || ta == tb {
		t.Fatalf("tokens a=%q b=%q: want distinct and remapped", ta, tb)
	}
	progress := func(tok string) json.RawMessage {
		return json.RawMessage(`{"progressToken":"` + tok + `","progress":1}`)
	}
	e.l.Progress(progress(ta))
	got := e.out.sessionRequests(a, methodProgress)
	if len(got) != 1 || string(got[0].Params) != `{"progress":1,"progressToken":"mine"}` {
		t.Fatalf("a got %+v", got)
	}
	if len(e.out.sessionRequests(b, methodProgress)) != 0 {
		t.Fatal("b got a's progress")
	}

	// A cancelled call's progress is dropped.
	e.l.ClientCancelled(a, cid(1), "")
	e.l.Progress(progress(ta))
	if n := len(e.out.sessionRequests(a, methodProgress)); n != 1 {
		t.Fatalf("progress for a cancelled call reached the Session (%d)", n)
	}
	// So is one for a finished call.
	e.answer(keyA, `{}`)
	e.l.Progress(progress(ta))
	e.l.Progress(progress("unknown"))
	if n := len(e.out.sessionRequests(a, methodProgress)); n != 1 {
		t.Fatalf("progress after the end reached the Session (%d)", n)
	}
}

// Regression: backendProgress read a call's cancelled flag after unlocking.
// Run under -race, this fails against the old code.
func TestLedgerProgressRacesWithCancel(t *testing.T) {
	for range 50 {
		e := newLedgerEnv(t)
		e.out.l = nil // another goroutine may hold the lock legitimately
		s := newSess("a")
		e.call(s, 1, `{"_meta":{"progressToken":"t"}}`)
		tok := func() string {
			var p struct {
				Meta struct {
					ProgressToken string `json:"progressToken"`
				} `json:"_meta"`
			}
			_ = json.Unmarshal(e.out.backendRequests("tools/call")[0].msg.(*jsonrpc.Request).Params, &p)
			return p.Meta.ProgressToken
		}()
		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			e.l.Progress(json.RawMessage(`{"progressToken":"` + tok + `","progress":1}`))
		}()
		go func() {
			defer wg.Done()
			e.l.ClientCancelled(s, cid(1), "")
		}()
		wg.Wait()
	}
}

// The Session a Backend request goes to is the sole one In flight when the
// request arrives, not when its delivery gets to run: if the call that
// triggered it ends first and another Session's call begins, the request is
// errored, never sent to the newcomer.
func TestLedgerServerRequestTargetIsFixedOnArrival(t *testing.T) {
	t.Parallel()
	e := newLedgerEnv(t)
	a, b := newSess("a", "roots"), newSess("b", "roots")
	key, _ := e.call(a, 1, "")
	id := cid(1001)
	deliver := e.l.ServerRequest(&jsonrpc.Request{ID: id, Method: "roots/list", Params: json.RawMessage(`{}`)})
	e.answer(key, `{}`) // a's call ends before the delivery runs
	e.call(b, 1, "")
	deliver()

	if n := len(e.out.sessionRequests(b, "roots/list")); n != 0 {
		t.Fatal("the request went to a Session that had nothing In flight when it arrived")
	}
	if n := len(e.out.sessionRequests(a, "roots/list")); n != 0 {
		t.Fatal("the request was delivered after the call that triggered it ended")
	}
	ans := e.out.backendAnswers()
	if len(ans) != 1 || ans[0].ID != id || ans[0].Error == nil {
		t.Fatalf("Backend answers %+v, want the request errored once", ans)
	}
	e.wantHolds(1) // b's call only
}

// A Backend request read before its process crashed is failed by the crash;
// delivering it later, after a new Backend has a call In flight, sends nothing.
func TestLedgerServerRequestOfACrashedBackendIsNotDeliveredAfterARestart(t *testing.T) {
	t.Parallel()
	e := newLedgerEnv(t)
	a, b := newSess("a", "elicitation"), newSess("b", "elicitation")
	e.call(a, 1, "")
	deliver := e.l.ServerRequest(&jsonrpc.Request{ID: cid(1001), Method: "elicitation/create", Params: json.RawMessage(`{}`)})
	e.crash()
	e.call(b, 1, "") // the restarted Backend's call
	deliver()

	for _, s := range []*fakeSession{a, b} {
		if n := len(e.out.sessionRequests(s, "elicitation/create")); n != 0 {
			t.Fatalf("Session %s got the dead Backend's request", s.id)
		}
	}
	if ans := e.out.backendAnswers(); len(ans) != 0 {
		t.Fatalf("the new Backend was answered %+v for its predecessor's request", ans)
	}
	e.wantHolds(1) // b's call only
}

// Regression: serverRequest chose its Session and registered the call in two
// critical sections, so the call that triggered it could end in between and
// leave the server request stranded until the timeout. Ending the call from
// inside Hold (the point between the old target and the old registration)
// must now leave nothing behind.
func TestLedgerServerRequestRacingItsCallsEnd(t *testing.T) {
	e := newLedgerEnv(t)
	s := newSess("a", "roots")
	key, _ := e.call(s, 1, "")
	e.be.onHold = func() { e.answer(key, `{}`) } // the call ends as the request starts
	id := e.serverRequest(1, "roots/list")
	e.be.onHold = nil

	if len(e.out.sessionRequests(s, "roots/list")) != 0 {
		// The request may legitimately have been delivered and then errored,
		// but it must never be left pending.
		if len(e.out.sessionRequests(s, methodCancelled)) != 1 {
			t.Fatal("a server request outlived its call and was not cancelled")
		}
	}
	ans := e.out.backendAnswers()
	if len(ans) != 1 || ans[0].ID != id || ans[0].Error == nil {
		t.Fatalf("Backend answers %+v, want the request errored", ans)
	}
	e.wantHolds(0)
	if e.clk.pending() != 0 {
		t.Fatal("a server request is still waiting for its timeout")
	}
	e.l.mu.Lock()
	orphans := len(e.l.srvCalls) + len(e.l.srvByID)
	e.l.mu.Unlock()
	if orphans != 0 {
		t.Fatalf("%d server calls left in the ledger", orphans)
	}
}

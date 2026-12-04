//lint:file-ignore SA1019 roots and logging stay supported until the 2026-07-28 window ends; ADR 0003 routes them

package proxy_test

import (
	"context"
	"fmt"
	"net/http"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/JoeKarow/lazy-mcp-proxy/internal/proxy"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// Server->client routing, progress, cancellation and replay (ADR 0003).

func withCancelGrace(d time.Duration) func(*proxy.Options) {
	return func(o *proxy.Options) { o.CancelGrace = d }
}

func withServerRequestTimeout(d time.Duration) func(*proxy.Options) {
	return func(o *proxy.Options) { o.ServerRequestTimeout = d }
}

func testClient(opts *mcp.ClientOptions) *mcp.Client {
	return mcp.NewClient(&mcp.Implementation{Name: "test-client", Version: "0"}, opts)
}

// withRoots gives a client roots, which also advertises the capability.
func withRoots(c *mcp.Client, uris ...string) *mcp.Client {
	for _, u := range uris {
		c.AddRoots(&mcp.Root{URI: u})
	}
	return c
}

// elicitGate is an elicitation handler the test controls: it reports that it
// was called and then waits to be released or cancelled.
type elicitGate struct {
	entered, release, cancelled chan struct{}
	once                        [3]sync.Once
}

func newElicitGate() *elicitGate {
	return &elicitGate{entered: make(chan struct{}), release: make(chan struct{}), cancelled: make(chan struct{})}
}

func (g *elicitGate) handle(ctx context.Context, _ *mcp.ElicitRequest) (*mcp.ElicitResult, error) {
	g.once[0].Do(func() { close(g.entered) })
	select {
	case <-g.release:
		return &mcp.ElicitResult{Action: "decline"}, nil
	case <-ctx.Done():
		g.once[1].Do(func() { close(g.cancelled) })
		return nil, ctx.Err()
	}
}

func (g *elicitGate) client() *mcp.Client {
	return withRoots(testClient(&mcp.ClientOptions{ElicitationHandler: g.handle}), "file:///gate")
}

func waitClosed(t *testing.T, ch <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(10 * time.Second):
		t.Fatalf("timed out waiting for %s", what)
	}
}

type callOutcome struct {
	text string
	err  error
}

// callAsync starts a tool call and returns where its outcome will arrive.
func callAsync(ctx context.Context, cs *mcp.ClientSession, params *mcp.CallToolParams) <-chan callOutcome {
	ch := make(chan callOutcome, 1)
	go func() {
		res, err := cs.CallTool(ctx, params)
		var txt string
		if err == nil && len(res.Content) > 0 {
			if tc, ok := res.Content[0].(*mcp.TextContent); ok {
				txt = tc.Text
			}
		}
		ch <- callOutcome{txt, err}
	}()
	return ch
}

func toolCall(name string, args map[string]any) *mcp.CallToolParams {
	return &mcp.CallToolParams{Name: name, Arguments: args}
}

func waitOutcome(t *testing.T, ch <-chan callOutcome) callOutcome {
	t.Helper()
	select {
	case o := <-ch:
		return o
	case <-time.After(20 * time.Second):
		t.Fatal("timed out waiting for a tool call")
		return callOutcome{}
	}
}

func TestRootsListReachesTheOnlyInFlightSession(t *testing.T) {
	t.Parallel()
	h := startProxy(t, map[string]fakeSpec{"s": {}})
	cs := h.ConnectWith("s", withRoots(testClient(nil), "file:///proj"), false)
	h.waitStreams(1)
	if got := callText(t, cs, "ask_roots", nil); got != "file:///proj" {
		t.Fatalf("ask_roots = %q, want the Session's root", got)
	}
}

func TestElicitationReachesTheOnlyInFlightSession(t *testing.T) {
	t.Parallel()
	h := startProxy(t, map[string]fakeSpec{"s": {}})
	c := testClient(&mcp.ClientOptions{ElicitationHandler: func(context.Context, *mcp.ElicitRequest) (*mcp.ElicitResult, error) {
		return &mcp.ElicitResult{Action: "accept"}, nil
	}})
	cs := h.ConnectWith("s", c, false)
	h.waitStreams(1)
	if got := callText(t, cs, "ask_elicit", nil); got != "accept" {
		t.Fatalf("ask_elicit = %q, want the Session's answer", got)
	}
}

func TestServerRequestWithTwoSessionsInFlightIsMethodNotFound(t *testing.T) {
	t.Parallel()
	h := startProxy(t, map[string]fakeSpec{"s": {}})
	gate := newElicitGate()
	a := h.ConnectWith("s", gate.client(), false)
	b := h.ConnectWith("s", withRoots(testClient(nil), "file:///b"), false)
	h.waitStreams(2)

	first := callAsync(context.Background(), a, toolCall("ask_elicit", nil))
	waitClosed(t, gate.entered, "A's elicitation") // A is In flight and was the only one
	got := callText(t, b, "ask_roots", nil)        // now two Sessions are
	if !strings.HasPrefix(got, "error -32601") {
		t.Fatalf("ask_roots with two Sessions In flight = %q, want -32601", got)
	}
	close(gate.release)
	if o := waitOutcome(t, first); o.err != nil || o.text != "decline" {
		t.Fatalf("A's ask_elicit = %+v", o)
	}
}

func TestServerRequestToASessionWithoutAStreamFailsFast(t *testing.T) {
	t.Parallel()
	h := startProxy(t, map[string]fakeSpec{"s": {}})
	cs := h.ConnectWith("s", withRoots(testClient(nil), "file:///proj"), true)
	start := time.Now()
	got := callText(t, cs, "ask_roots", nil)
	if !strings.HasPrefix(got, "error -32601") {
		t.Fatalf("ask_roots with no GET stream = %q, want -32601", got)
	}
	if d := time.Since(start); d > 5*time.Second {
		t.Fatalf("took %v: not fast", d)
	}
}

func TestServerRequestToASessionWithoutTheCapabilityIsMethodNotFound(t *testing.T) {
	t.Parallel()
	h := startProxy(t, map[string]fakeSpec{"s": {}})
	cs := h.Connect("s") // a client with no elicitation handler advertises no elicitation
	h.waitStreams(1)
	if got := callText(t, cs, "ask_elicit", nil); !strings.HasPrefix(got, "error -32601") {
		t.Fatalf("ask_elicit without the capability = %q, want -32601", got)
	}
}

func TestUnansweredServerRequestTimesOut(t *testing.T) {
	t.Parallel()
	h := startProxy(t, map[string]fakeSpec{"s": {}}, withServerRequestTimeout(300*time.Millisecond))
	gate := newElicitGate()
	cs := h.ConnectWith("s", gate.client(), false)
	h.waitStreams(1)
	got := callText(t, cs, "ask_elicit", nil)
	if !strings.HasPrefix(got, "error -32012") {
		t.Fatalf("ask_elicit never answered = %q, want -32012", got)
	}
	waitClosed(t, gate.cancelled, "the client's elicitation to be cancelled")
}

func TestBackendCancelOfItsRequestReachesTheSession(t *testing.T) {
	t.Parallel()
	h := startProxy(t, map[string]fakeSpec{"s": {}})
	gate := newElicitGate()
	cs := h.ConnectWith("s", gate.client(), false)
	h.waitStreams(1)
	// The fake gives up after 200ms, which makes it cancel its own request.
	got := callText(t, cs, "ask_elicit", map[string]any{"ms": 200})
	if !strings.HasPrefix(got, "error") {
		t.Fatalf("ask_elicit = %q, want the fake's own timeout", got)
	}
	waitClosed(t, gate.cancelled, "the Backend's cancel to reach the client")
}

func TestEndingASessionReleasesItsPendingServerRequest(t *testing.T) {
	t.Parallel()
	h := startProxy(t, map[string]fakeSpec{"s": {Idle: reapIdle}})
	gate := newElicitGate()
	cs := h.ConnectWith("s", gate.client(), false)
	h.waitStreams(1)
	t.Cleanup(func() { close(gate.release) }) // runs before the client's Close, which waits for the handler
	_ = callAsync(context.Background(), cs, toolCall("ask_elicit", nil))
	waitClosed(t, gate.entered, "the elicitation")
	start := waitStarts(t, h, "s", 1)[0]
	endSession(t, h, "s", cs)
	// Nothing may hold the Backend for the 10 minute cap: it is Reaped soon.
	waitGone(t, start.Pgid, 10*time.Second)
}

func TestProgressGoesToTheSessionThatOwnsTheToken(t *testing.T) {
	t.Parallel()
	h := startProxy(t, map[string]fakeSpec{"s": {}})
	var mu sync.Mutex
	got := map[string][]string{}
	connect := func(who string) *mcp.ClientSession {
		return h.ConnectWith("s", testClient(&mcp.ClientOptions{
			ProgressNotificationHandler: func(_ context.Context, r *mcp.ProgressNotificationClientRequest) {
				mu.Lock()
				defer mu.Unlock()
				got[who] = append(got[who], r.Params.Message)
			},
		}), false)
	}
	a, b := connect("A"), connect("B")
	h.waitStreams(2)
	call := func(cs *mcp.ClientSession, tag string) <-chan callOutcome {
		p := toolCall("progress", map[string]any{"n": 3, "tag": tag, "ms": 100})
		p.SetProgressToken("same") // both Sessions pick the same token
		return callAsync(context.Background(), cs, p)
	}
	ca, cb := call(a, "A"), call(b, "B")
	if o := waitOutcome(t, ca); o.err != nil {
		t.Fatal(o.err)
	}
	if o := waitOutcome(t, cb); o.err != nil {
		t.Fatal(o.err)
	}
	deadline := time.Now().Add(10 * time.Second)
	for {
		mu.Lock()
		done := len(got["A"]) >= 3 && len(got["B"]) >= 3
		mu.Unlock()
		if done || time.Now().After(deadline) {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	time.Sleep(200 * time.Millisecond) // room for strays
	mu.Lock()
	defer mu.Unlock()
	for who, msgs := range got {
		if len(msgs) != 3 {
			t.Errorf("%s got %d progress notifications, want 3: %v", who, len(msgs), msgs)
		}
		for _, m := range msgs {
			if m != who {
				t.Errorf("%s received progress meant for %s", who, m)
			}
		}
	}
	if len(got) != 2 {
		t.Errorf("progress reached %d Sessions, want 2", len(got))
	}
}

func TestClientCancelIsForwardedAndAnEarlyReplyReleasesTheBackend(t *testing.T) {
	t.Parallel()
	h := startProxy(t, map[string]fakeSpec{"s": {Idle: reapIdle}}, withCancelGrace(time.Minute))
	cs := h.Connect("s")
	ctx, cancel := context.WithCancel(context.Background())
	call := callAsync(ctx, cs, toolCall("sleep", map[string]any{"ms": 60000}))
	start := waitStarts(t, h, "s", 1)[0]
	h.waitRecords("s", "running", 1) // the call is In flight
	cancel()
	<-call
	h.waitRecords("s", "cancelled", 1) // the fake's sleep saw the cancel
	// It replied to the cancel, so the hold went at once, not after the grace.
	waitGone(t, start.Pgid, 10*time.Second)
}

func TestCancelledRequestKeepsTheBackendForTheGraceThenReleasesIt(t *testing.T) {
	t.Parallel()
	const grace = 1000 * time.Millisecond
	h := startProxy(t, map[string]fakeSpec{"s": {Idle: reapIdle}}, withCancelGrace(grace))
	cs := h.Connect("s")
	ctx, cancel := context.WithCancel(context.Background())
	call := callAsync(ctx, cs, toolCall("sleep_deaf", map[string]any{"ms": 60000}))
	start := waitStarts(t, h, "s", 1)[0]
	h.waitRecords("s", "running", 1) // the call is In flight
	cancelled := time.Now()
	cancel()
	<-call
	time.Sleep(650 * time.Millisecond) // over 2x the idle time, inside the grace
	if !alive(start.Pid) {
		t.Fatal("the Backend was Reaped while a cancelled request was inside its grace")
	}
	waitGone(t, start.Pgid, 10*time.Second)
	if d := time.Since(cancelled); d < grace {
		t.Fatalf("the Backend went %v after the cancel, before the %v grace", d, grace)
	}
	wantStarts(t, h, "s", 1)
}

// endSession ends a client's Session with a DELETE, without the client's own
// Close, which waits for the calls it still has pending.
func endSession(t *testing.T, h *harness, name string, cs *mcp.ClientSession) {
	t.Helper()
	if r := h.raw(http.MethodDelete, name, map[string]string{"Mcp-Session-Id": cs.ID()}, ""); r.Status != http.StatusNoContent {
		t.Fatalf("DELETE: status %d", r.Status)
	}
}

// abandonOnCleanup returns a context that ends when the test does, before the
// client's Close (which waits for its pending calls) runs.
func abandonOnCleanup(t *testing.T) context.Context {
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	return ctx
}

func TestEndingASessionCancelsItsRequestsLikeAClientCancel(t *testing.T) {
	t.Parallel()
	const grace = 1000 * time.Millisecond
	h := startProxy(t, map[string]fakeSpec{"s": {Idle: reapIdle}}, withCancelGrace(grace))
	cs := h.Connect("s")
	ctx := abandonOnCleanup(t)
	_ = callAsync(ctx, cs, toolCall("sleep_deaf", map[string]any{"ms": 60000}))
	start := waitStarts(t, h, "s", 1)[0]
	h.waitRecords("s", "running", 1)
	ended := time.Now()
	endSession(t, h, "s", cs)
	time.Sleep(650 * time.Millisecond)
	if !alive(start.Pid) {
		t.Fatal("the Backend was Reaped while the ended Session's request was inside its grace")
	}
	waitGone(t, start.Pgid, 10*time.Second)
	if d := time.Since(ended); d < grace {
		t.Fatalf("the Backend went %v after the Session ended, before the %v grace", d, grace)
	}
}

func TestEndingASessionForwardsTheCancelToTheBackend(t *testing.T) {
	t.Parallel()
	h := startProxy(t, map[string]fakeSpec{"s": {Idle: reapIdle}}, withCancelGrace(time.Minute))
	cs := h.Connect("s")
	ctx := abandonOnCleanup(t)
	_ = callAsync(ctx, cs, toolCall("sleep", map[string]any{"ms": 60000}))
	start := waitStarts(t, h, "s", 1)[0]
	h.waitRecords("s", "running", 1)
	endSession(t, h, "s", cs)
	h.waitRecords("s", "cancelled", 1)
	waitGone(t, start.Pgid, 10*time.Second)
}

func TestLoggingLevelAndSubscriptionsSurviveAReapAndRestart(t *testing.T) {
	t.Parallel()
	h := startProxy(t, map[string]fakeSpec{"s": {Args: []string{"--subscribe"}, Idle: reapIdle}})
	cs := h.Connect("s")
	ctx := context.Background()
	if err := cs.SetLoggingLevel(ctx, &mcp.SetLoggingLevelParams{Level: "warning"}); err != nil {
		t.Fatal(err)
	}
	if err := cs.Subscribe(ctx, &mcp.SubscribeParams{URI: "file:///watched"}); err != nil {
		t.Fatal(err)
	}
	first := waitStarts(t, h, "s", 1)[0]
	waitGone(t, first.Pgid, 10*time.Second) // the subscription did not keep it awake
	callText(t, cs, "echo", map[string]any{"text": "again"})
	second := waitStarts(t, h, "s", 2)[1]
	has := func(kind, arg string) bool {
		for _, r := range h.Records("s", kind) {
			if r.Pid == second.Pid && r.Arg == arg {
				return true
			}
		}
		return false
	}
	deadline := time.Now().Add(10 * time.Second)
	for !(has("setlevel", "warning") && has("subscribe", "file:///watched")) {
		if time.Now().After(deadline) {
			t.Fatalf("the restarted Backend was not told the level and subscription: setlevel %v, subscribe %v",
				h.Records("s", "setlevel"), h.Records("s", "subscribe"))
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// Replay is part of the Start (ADR 0004): the restarted Backend hears the
// level and the subscription before the request that triggered the Start.
func TestReplayReachesTheBackendBeforeTheTriggeringCall(t *testing.T) {
	t.Parallel()
	h := startProxy(t, map[string]fakeSpec{"s": {Args: []string{"--subscribe"}, Idle: reapIdle}})
	cs := h.Connect("s")
	ctx := context.Background()
	if err := cs.SetLoggingLevel(ctx, &mcp.SetLoggingLevelParams{Level: "warning"}); err != nil {
		t.Fatal(err)
	}
	if err := cs.Subscribe(ctx, &mcp.SubscribeParams{URI: "file:///watched"}); err != nil {
		t.Fatal(err)
	}
	for cycle := 1; cycle <= 3; cycle++ {
		waitGone(t, waitStarts(t, h, "s", cycle)[cycle-1].Pgid, 10*time.Second)
		callText(t, cs, "echo", map[string]any{"text": "again"}) // triggers Start number cycle+1
		next := waitStarts(t, h, "s", cycle+1)[cycle]
		data, err := os.ReadFile(h.pidLogPath("s"))
		if err != nil {
			t.Fatal(err)
		}
		var order []string
		for _, line := range strings.Split(string(data), "\n") {
			if f := strings.Fields(line); len(f) >= 2 && f[1] == fmt.Sprint(next.Pid) {
				switch f[0] {
				case "setlevel", "subscribe", "toolcall":
					order = append(order, f[0])
				}
			}
		}
		if got := strings.Join(order, " "); got != "setlevel subscribe toolcall" {
			t.Fatalf("cycle %d: the restarted Backend received %q, want setlevel, subscribe, then the call", cycle, got)
		}
	}
}

func TestClientNotificationsWhileStoppedNeverStartTheBackend(t *testing.T) {
	t.Parallel()
	h := startProxy(t, map[string]fakeSpec{"s": {Idle: reapIdle}})
	fillAndReap(t, h, "s")
	sid := h.rawInitialize("s") // answered from the Cache entry
	for _, body := range []string{
		`{"jsonrpc":"2.0","method":"notifications/initialized"}`,
		`{"jsonrpc":"2.0","method":"notifications/roots/list_changed"}`,
		`{"jsonrpc":"2.0","method":"notifications/cancelled","params":{"requestId":99}}`,
	} {
		r := h.raw(http.MethodPost, "s", map[string]string{"Mcp-Session-Id": sid}, body)
		if r.Status != http.StatusAccepted {
			t.Fatalf("%s: status %d", body, r.Status)
		}
	}
	time.Sleep(300 * time.Millisecond)
	wantStarts(t, h, "s", 1)
}

func TestRootsListChangedIsForwardedOnlyFromARoutableSession(t *testing.T) {
	t.Parallel()
	h := startProxy(t, map[string]fakeSpec{"s": {}})
	a := withRoots(testClient(nil), "file:///a")
	b := withRoots(testClient(nil), "file:///b")
	csA := h.ConnectWith("s", a, false)
	h.ConnectWith("s", b, false)
	h.waitStreams(2)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	_ = callAsync(ctx, csA, toolCall("sleep", map[string]any{"ms": 60000})) // A is In flight, B is not
	waitStarts(t, h, "s", 1)
	h.waitRecords("s", "running", 1)

	withRoots(b, "file:///b2")         // B is not routable
	time.Sleep(200 * time.Millisecond) // nothing may reach the Backend inside this window
	if n := len(h.Records("s", "roots_changed")); n != 0 {
		t.Fatalf("roots/list_changed from a Session with nothing In flight reached the Backend (%d)", n)
	}
	withRoots(a, "file:///a2")
	h.waitRecords("s", "roots_changed", 1)
}

func TestLoggingMessagesGoToEverySession(t *testing.T) {
	t.Parallel()
	h := startProxy(t, map[string]fakeSpec{"s": {}})
	var mu sync.Mutex
	got := map[string][]string{}
	connect := func(who string) *mcp.ClientSession {
		return h.ConnectWith("s", testClient(&mcp.ClientOptions{
			LoggingMessageHandler: func(_ context.Context, r *mcp.LoggingMessageRequest) {
				mu.Lock()
				defer mu.Unlock()
				got[who] = append(got[who], r.Params.Data.(string))
			},
		}), false)
	}
	a, b := connect("A"), connect("B")
	h.waitStreams(2)
	if err := a.SetLoggingLevel(context.Background(), &mcp.SetLoggingLevelParams{Level: "info"}); err != nil {
		t.Fatal(err)
	}
	_ = b
	callText(t, a, "log", map[string]any{"text": "hello"})
	deadline := time.Now().Add(10 * time.Second)
	for {
		mu.Lock()
		n := len(got["A"]) + len(got["B"])
		mu.Unlock()
		if n >= 2 || time.Now().After(deadline) {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(got["A"]) != 1 || len(got["B"]) != 1 {
		t.Fatalf("logging/message reached A %v and B %v, want one each", got["A"], got["B"])
	}
}

func TestResourceUpdatedGoesToSubscribersAndEndingASessionUnsubscribes(t *testing.T) {
	t.Parallel()
	const uri = "file:///watched"
	h := startProxy(t, map[string]fakeSpec{"s": {Args: []string{"--subscribe"}, Idle: "1m"}})
	var mu sync.Mutex
	got := map[string]int{}
	connect := func(who string) *mcp.ClientSession {
		return h.ConnectWith("s", testClient(&mcp.ClientOptions{
			ResourceUpdatedHandler: func(_ context.Context, r *mcp.ResourceUpdatedNotificationRequest) {
				mu.Lock()
				defer mu.Unlock()
				got[who]++
			},
		}), false)
	}
	a, b, c := connect("A"), connect("B"), connect("C")
	h.waitStreams(3)
	ctx := context.Background()
	for _, cs := range []*mcp.ClientSession{a, b} {
		if err := cs.Subscribe(ctx, &mcp.SubscribeParams{URI: uri}); err != nil {
			t.Fatal(err)
		}
	}
	callText(t, c, "notify_updated", map[string]any{"uri": uri})
	deadline := time.Now().Add(10 * time.Second)
	for {
		mu.Lock()
		n := got["A"] + got["B"]
		mu.Unlock()
		if n >= 2 || time.Now().After(deadline) {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	time.Sleep(200 * time.Millisecond)
	mu.Lock()
	if got["A"] != 1 || got["B"] != 1 || got["C"] != 0 {
		t.Errorf("resources/updated reached A=%d B=%d C=%d, want 1 1 0", got["A"], got["B"], got["C"])
	}
	mu.Unlock()
	if n := len(h.Records("s", "subscribe")); n != 1 {
		t.Errorf("the Backend was subscribed %d times, want once", n)
	}

	_ = a.Close() // B still holds the URI
	time.Sleep(200 * time.Millisecond)
	if n := len(h.Records("s", "unsubscribe")); n != 0 {
		t.Fatalf("unsubscribed while another Session still held the URI (%d)", n)
	}
	_ = b.Close()
	if r := h.waitRecords("s", "unsubscribe", 1); r[0].Arg != uri {
		t.Fatalf("unsubscribed %q, want %q", r[0].Arg, uri)
	}
}

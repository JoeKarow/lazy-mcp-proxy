package proxy_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/JoeKarow/lazy-mcp-proxy/internal/backend"
	"github.com/JoeKarow/lazy-mcp-proxy/internal/proxy"
	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
)

const callCountBody = `{"jsonrpc":"2.0","id":7,"method":"tools/call","params":{"name":"count","arguments":{}}}`

func sid(id string) map[string]string { return map[string]string{"Mcp-Session-Id": id} }

// Done-when: with no Backend running, a go-sdk client's tools/call starts the
// fake (the pid log shows one Start) and returns the result.
func TestLazyStartOnToolsCall(t *testing.T) {
	t.Parallel()
	h := startProxy(t, map[string]fakeSpec{"echo": {}})
	cs := h.Connect("echo")
	if got := callText(t, cs, "echo", map[string]any{"text": "hi"}); got != "hi" {
		t.Fatalf("echo = %q, want hi", got)
	}
	if n := len(h.Starts("echo")); n != 1 {
		t.Fatalf("pid log shows %d Starts, want 1", n)
	}
}

// A second Session on the same Server shares the one Backend, and the two
// Sessions can use the same request id without crossing (id remap).
func TestSessionsShareOneBackendAndIdsDoNotCollide(t *testing.T) {
	t.Parallel()
	h := startProxy(t, map[string]fakeSpec{"echo": {}})
	a, b := h.rawInitialize("echo"), h.rawInitialize("echo")
	ra := h.raw(http.MethodPost, "echo", sid(a), callCountBody)
	rb := h.raw(http.MethodPost, "echo", sid(b), callCountBody)
	for _, r := range []rawResponse{ra, rb} {
		if r.Status != http.StatusOK || r.Message["id"] != float64(7) || r.Message["result"] == nil {
			t.Fatalf("call = %d %q, want a result for id 7", r.Status, r.Body)
		}
	}
	if !strings.Contains(ra.Body, `"1"`) || !strings.Contains(rb.Body, `"2"`) {
		t.Errorf("counts should be 1 then 2 from one process: %q / %q", ra.Body, rb.Body)
	}
	if n := len(h.Starts("echo")); n != 1 {
		t.Errorf("pid log shows %d Starts, want 1", n)
	}
}

// initialize is answered with the Backend's negotiated version, whatever the
// client offered (the raw body offers 2025-11-25).
func TestInitializeAnswersWithBackendProtocolVersion(t *testing.T) {
	t.Parallel()
	h := startProxy(t, map[string]fakeSpec{"echo": {}})
	r := h.raw(http.MethodPost, "echo", nil, initializeBody)
	res, _ := r.Message["result"].(map[string]any)
	if res["protocolVersion"] != backend.ProtocolVersion {
		t.Fatalf("protocolVersion = %v, want %s (body %q)", res["protocolVersion"], backend.ProtocolVersion, r.Body)
	}
	if info, _ := res["serverInfo"].(map[string]any); info["name"] != "fake" {
		t.Errorf("serverInfo = %v, want the Backend's", res["serverInfo"])
	}
	if ct := r.Header.Get("Content-Type"); !strings.HasPrefix(ct, "text/event-stream") {
		t.Errorf("Content-Type = %q, responses are always SSE", ct)
	}
}

func TestUnknownSessionIs404WithCode32001AndClientCanReinitialise(t *testing.T) {
	t.Parallel()
	h := startProxy(t, map[string]fakeSpec{"echo": {}})
	for _, method := range []string{http.MethodPost, http.MethodGet, http.MethodDelete} {
		hdr := sid("no-such-session")
		if method == http.MethodGet {
			hdr["Accept"] = "text/event-stream"
		}
		r := h.raw(method, "echo", hdr, map[bool]string{true: callCountBody}[method == http.MethodPost])
		if r.Status != http.StatusNotFound || r.RPCError() != -32001 {
			t.Errorf("%s: %d code %d (%q), want 404 and -32001", method, r.Status, r.RPCError(), r.Body)
		}
	}
	if len(h.Starts("echo")) != 0 {
		t.Error("an unknown session must not start a Backend")
	}
	id := h.rawInitialize("echo")
	if r := h.raw(http.MethodPost, "echo", sid(id), callCountBody); r.Message["result"] == nil {
		t.Errorf("a fresh Session should work: %q", r.Body)
	}
}

func TestModernRequestsAreRejectedWith400AndCode32600(t *testing.T) {
	t.Parallel()
	h := startProxy(t, map[string]fakeSpec{"echo": {}})
	probe := `{"jsonrpc":"2.0","id":1,"method":"server/discover","params":{}}`
	cases := map[string]struct {
		hdr  map[string]string
		body string
	}{
		"server/discover probe":     {map[string]string{"Mcp-Protocol-Version": "2026-07-28", "Mcp-Method": "server/discover"}, probe},
		"session-less tools/call":   {nil, callCountBody},
		"session-less notification": {nil, `{"jsonrpc":"2.0","method":"notifications/initialized"}`},
	}
	for name, c := range cases {
		r := h.raw(http.MethodPost, "echo", c.hdr, c.body)
		if r.Status != http.StatusBadRequest || r.RPCError() != -32600 {
			t.Errorf("%s: %d code %d (%q), want 400 and -32600", name, r.Status, r.RPCError(), r.Body)
		}
	}
	if len(h.Starts("echo")) != 0 {
		t.Error("a modern probe must not start a Backend")
	}
}

func TestRequestChecks(t *testing.T) {
	t.Parallel()
	h := startProxy(t, map[string]fakeSpec{"echo": {}})
	if r := h.raw(http.MethodPost, "echo", map[string]string{"Content-Type": "text/plain"}, initializeBody); r.Status != http.StatusUnsupportedMediaType {
		t.Errorf("bad Content-Type = %d, want 415", r.Status)
	}
	if r := h.raw(http.MethodPost, "echo", map[string]string{"Accept": "application/json"}, initializeBody); r.Status != http.StatusBadRequest {
		t.Errorf("Accept without text/event-stream = %d, want 400", r.Status)
	}
	if r := h.raw(http.MethodPost, "echo", map[string]string{"Accept": "application/json, text/event-stream;q=0"}, initializeBody); r.Status != http.StatusBadRequest {
		t.Errorf("Accept refusing text/event-stream with q=0 = %d, want 400", r.Status)
	}
	if r := h.raw(http.MethodPost, "echo", map[string]string{"Accept": "*/*;q=0.0, application/json"}, initializeBody); r.Status != http.StatusBadRequest {
		t.Errorf("Accept refusing the wildcard with q=0.0 = %d, want 400", r.Status)
	}
	if r := h.raw(http.MethodPost, "echo", map[string]string{"Accept": "application/json;q=0.5, text/event-stream; q=1"}, initializeBody); r.Status != http.StatusOK {
		t.Errorf("Accept with non-zero q values = %d, want 200", r.Status)
	}
	if r := h.raw(http.MethodGet, "echo", map[string]string{"Accept": "application/json"}, ""); r.Status != http.StatusBadRequest {
		t.Errorf("GET without text/event-stream = %d, want 400", r.Status)
	}
	id := h.rawInitialize("echo")
	if r := h.raw(http.MethodPost, "echo", map[string]string{"Mcp-Session-Id": id, "Mcp-Protocol-Version": "2024-11-05"}, callCountBody); r.Status != http.StatusBadRequest {
		t.Errorf("protocol version other than the Backend's = %d, want 400", r.Status)
	}
	if r := h.raw(http.MethodPost, "echo", map[string]string{"Mcp-Session-Id": id, "Mcp-Protocol-Version": backend.ProtocolVersion}, callCountBody); r.Message["result"] == nil {
		t.Errorf("the Backend's version must be accepted: %q", r.Body)
	}
}

// An initialize without its required params mints no Session and starts no
// Backend: it is -32602.
func TestInitializeWithBadParamsIsInvalidParams(t *testing.T) {
	t.Parallel()
	h := startProxy(t, map[string]fakeSpec{"echo": {}})
	for name, params := range map[string]string{
		"no params":                `null`,
		"params not an object":     `[]`,
		"no protocolVersion":       `{"capabilities":{},"clientInfo":{"name":"c","version":"0"}}`,
		"protocolVersion a number": `{"protocolVersion":1,"capabilities":{},"clientInfo":{"name":"c","version":"0"}}`,
		"no capabilities":          `{"protocolVersion":"2025-11-25","clientInfo":{"name":"c","version":"0"}}`,
		"capabilities not object":  `{"protocolVersion":"2025-11-25","capabilities":"x","clientInfo":{"name":"c","version":"0"}}`,
		"no clientInfo":            `{"protocolVersion":"2025-11-25","capabilities":{}}`,
		"clientInfo without name":  `{"protocolVersion":"2025-11-25","capabilities":{},"clientInfo":{"version":"0"}}`,
	} {
		body := `{"jsonrpc":"2.0","id":1,"method":"initialize","params":` + params + `}`
		r := h.raw(http.MethodPost, "echo", nil, body)
		if r.RPCError() != -32602 || r.Header.Get("Mcp-Session-Id") != "" {
			t.Errorf("%s: %d code %d session %q (%q), want -32602 and no Session", name, r.Status, r.RPCError(), r.Header.Get("Mcp-Session-Id"), r.Body)
		}
	}
	if len(h.Starts("echo")) != 0 {
		t.Error("a bad initialize must not start a Backend")
	}
}

func TestDeleteEndsTheSession(t *testing.T) {
	t.Parallel()
	h := startProxy(t, map[string]fakeSpec{"echo": {}})
	id := h.rawInitialize("echo")
	if r := h.raw(http.MethodDelete, "echo", sid(id), ""); r.Status != http.StatusNoContent {
		t.Fatalf("DELETE = %d, want 204", r.Status)
	}
	if r := h.raw(http.MethodPost, "echo", sid(id), callCountBody); r.Status != http.StatusNotFound || r.RPCError() != -32001 {
		t.Errorf("after DELETE: %d code %d, want 404 and -32001", r.Status, r.RPCError())
	}
}

func TestSessionExpiryEndsTheSession(t *testing.T) {
	t.Parallel()
	h := startProxy(t, map[string]fakeSpec{"echo": {}}, func(o *proxy.Options) { o.SessionExpiry = 150 * time.Millisecond })
	id := h.rawInitialize("echo")
	h.waitLog("session expired") // not a probe: any request would reset the expiry
	if r := h.raw(http.MethodPost, "echo", sid(id), callCountBody); r.Status != http.StatusNotFound || r.RPCError() != -32001 {
		t.Errorf("after expiry: %d code %d, want 404 and -32001", r.Status, r.RPCError())
	}
}

// A POST whose body is still arriving is activity: the Session does not
// expire under it.
func TestSlowRequestBodyKeepsTheSessionAlive(t *testing.T) {
	t.Parallel()
	h := startProxy(t, map[string]fakeSpec{"echo": {}}, func(o *proxy.Options) { o.SessionExpiry = 150 * time.Millisecond })
	id := h.rawInitialize("echo")
	pr, pw := io.Pipe()
	go func() {
		_, _ = io.WriteString(pw, callCountBody[:10])
		time.Sleep(450 * time.Millisecond) // three expiries while the body is arriving
		_, _ = io.WriteString(pw, callCountBody[10:])
		_ = pw.Close()
	}()
	req, err := http.NewRequest(http.MethodPost, h.URL("echo"), pr)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json, text/event-stream")
	req.Header.Set("Mcp-Session-Id", id)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	resp, err := http.DefaultClient.Do(req.WithContext(ctx))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusOK || !strings.Contains(string(body), `"result"`) {
		t.Fatalf("slow POST = %d %q, want a result", resp.StatusCode, body)
	}
	if strings.Contains(h.Logs.String(), "session expired") {
		t.Error("the Session expired while its request body was arriving")
	}
}

// A Session with an open GET stream does not expire.
func TestOpenStreamKeepsTheSessionAlive(t *testing.T) {
	t.Parallel()
	h := startProxy(t, map[string]fakeSpec{"echo": {}}, func(o *proxy.Options) { o.SessionExpiry = 150 * time.Millisecond })
	cs := h.Connect("echo")            // the go-sdk client holds a GET stream
	time.Sleep(450 * time.Millisecond) // three expiries with the stream open
	if got := callText(t, cs, "echo", map[string]any{"text": "alive"}); got != "alive" {
		t.Fatalf("echo = %q", got)
	}
}

func TestBackendStderrIsLoggedWithServerName(t *testing.T) {
	t.Parallel()
	h := startProxy(t, map[string]fakeSpec{"echo": {}})
	h.Connect("echo")
	logs := h.Logs.String()
	if !strings.Contains(logs, "msg=stderr server=echo") || !strings.Contains(logs, "fake: booting") {
		t.Errorf("fake's stderr line not logged with the server name:\n%s", logs)
	}
}

func TestFailStartReturns32010(t *testing.T) {
	t.Parallel()
	h := startProxy(t, map[string]fakeSpec{"bad": {Args: []string{"--fail-start"}}})
	r := h.raw(http.MethodPost, "bad", nil, initializeBody)
	if r.RPCError() != backend.CodeStartFailed {
		t.Fatalf("--fail-start: code %d (%q), want -32010", r.RPCError(), r.Body)
	}
	if r.Header.Get("Mcp-Session-Id") != "" {
		t.Error("a failed Start must not mint a Session")
	}
	// Issue #5: POST responses are always SSE, an error answer included.
	if ct := r.Header.Get("Content-Type"); r.Status != http.StatusOK || !strings.HasPrefix(ct, "text/event-stream") {
		t.Errorf("failed cold initialize: status %d, Content-Type %q; want 200 text/event-stream", r.Status, ct)
	}
	// The go-sdk client sees the same code.
	_, err := h.TryConnect("bad")
	var je *jsonrpc.Error
	if !errors.As(err, &je) || je.Code != backend.CodeStartFailed {
		t.Errorf("client error = %v, want JSON-RPC -32010", err)
	}
}

// Issue #6/#23: every error message the proxy makes names the Server.
func TestEveryProxyErrorNamesTheServer(t *testing.T) {
	t.Parallel()
	h := startProxy(t, map[string]fakeSpec{"named": {}, "broken": {Args: []string{"--fail-start"}}})
	id := h.rawInitialize("named")
	crash := `{"jsonrpc":"2.0","id":9,"method":"tools/call","params":{"name":"crash","arguments":{}}}`
	for name, r := range map[string]rawResponse{
		"parse error":        h.raw(http.MethodPost, "named", nil, `{`),
		"no initialize":      h.raw(http.MethodPost, "named", nil, `{"jsonrpc":"2.0","id":1,"method":"tools/list"}`),
		"unknown session":    h.raw(http.MethodPost, "named", sid("nope"), callCountBody),
		"method not found":   h.raw(http.MethodPost, "named", sid(id), `{"jsonrpc":"2.0","id":2,"method":"prompts/list"}`),
		"backend exited":     h.raw(http.MethodPost, "named", sid(id), crash),
		"failed cold start":  h.raw(http.MethodPost, "broken", nil, initializeBody),
		"gate open (second)": h.raw(http.MethodPost, "broken", nil, initializeBody),
	} {
		e, _ := r.Message["error"].(map[string]any)
		msg, _ := e["message"].(string)
		want := `server "named"`
		if strings.HasPrefix(name, "failed") || strings.HasPrefix(name, "gate") {
			want = `server "broken"`
		}
		if !strings.Contains(msg, want) {
			t.Errorf("%s: error message %q does not name the server (%s)", name, msg, want)
		}
	}
}

// Issue #10: at DEBUG the full JSON-RPC bodies are logged in all four
// directions with the Server and the Session; at INFO none of it is.
func TestDebugLogsJSONRPCBodiesInBothDirections(t *testing.T) {
	t.Parallel()
	run := func(level slog.Level) []string {
		logs := &syncBuffer{}
		h := startProxy(t, map[string]fakeSpec{"echo": {}}, func(o *proxy.Options) {
			o.Logger = slog.New(slog.NewTextHandler(logs, &slog.HandlerOptions{Level: level}))
		})
		callText(t, h.Connect("echo"), "echo", map[string]any{"text": "needle-xyz"})
		h.Proxy.Close()
		return strings.Split(logs.String(), "\n")
	}
	debug := run(slog.LevelDebug)
	for _, dir := range []string{"client->proxy", "proxy->backend", "backend->proxy", "proxy->client"} {
		found := false
		for _, line := range debug {
			if strings.Contains(line, "dir="+dir) && strings.Contains(line, "needle-xyz") {
				found = true
				if !strings.Contains(line, "server=echo") || (dir != "proxy->backend" && dir != "backend->proxy" && !strings.Contains(line, "session=")) {
					t.Errorf("%s line lacks the server or Session: %s", dir, line)
				}
			}
		}
		if !found {
			t.Errorf("no DEBUG line with dir=%s carrying the tools/call body", dir)
		}
	}
	for _, line := range run(slog.LevelInfo) {
		if strings.Contains(line, "needle-xyz") || strings.Contains(line, "tools/call") {
			t.Errorf("INFO logged a body: %s", line)
		}
	}
}

func TestStartDelayBeyondTimeoutReturns32011(t *testing.T) {
	t.Parallel()
	h := startProxy(t, map[string]fakeSpec{"slow": {Args: []string{"--start-delay", "5s"}, StartTimeout: "300ms"}})
	began := time.Now()
	r := h.raw(http.MethodPost, "slow", nil, initializeBody)
	if r.RPCError() != backend.CodeStartTimeout {
		t.Fatalf("--start-delay past the timeout: code %d (%q), want -32011", r.RPCError(), r.Body)
	}
	if took := time.Since(began); took > 3*time.Second {
		t.Errorf("took %v, the 300ms start timeout should bound it", took)
	}
	// The timed-out process is gone, not left running.
	starts := h.Starts("slow")
	if len(starts) == 0 {
		return // killed before it logged its pid
	}
	waitGone(t, starts[0].Pgid, 5*time.Second)
}

// Closing the proxy stops every Backend's whole process group, a spawned
// grandchild and a SIGTERM-ignoring Backend included.
func TestCloseStopsTheProcessGroup(t *testing.T) {
	t.Parallel()
	h := startProxy(t, map[string]fakeSpec{"echo": {Args: []string{"--spawn-child", "--ignore-sigterm"}}}, withStopWait(300*time.Millisecond))
	cs := h.Connect("echo")
	callText(t, cs, "echo", map[string]any{"text": "up"})
	starts := h.Starts("echo")
	if len(starts) != 1 {
		t.Fatalf("pid log shows %d Starts, want 1", len(starts))
	}
	h.Proxy.Close()
	waitGone(t, starts[0].Pgid, 10*time.Second)
}

// A Backend crash errors the request that was waiting (-32603); the next call
// starts a fresh Backend on demand.
func TestCrashErrorsInFlightAndNextCallRestarts(t *testing.T) {
	t.Parallel()
	h := startProxy(t, map[string]fakeSpec{"echo": {}})
	id := h.rawInitialize("echo")
	crash := `{"jsonrpc":"2.0","id":9,"method":"tools/call","params":{"name":"crash","arguments":{}}}`
	other := h.rawInitialize("echo")
	sleeping := make(chan rawResponse, 1)
	go func() {
		sleeping <- h.raw(http.MethodPost, "echo", sid(other),
			`{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"sleep","arguments":{"ms":20000}}}`)
	}()
	h.waitRecords("echo", "running", 1)
	r := h.raw(http.MethodPost, "echo", sid(id), crash)
	if r.RPCError() != -32603 || !strings.Contains(r.Body, `server \"echo\"`) || !strings.Contains(r.Body, "backend exited") {
		t.Fatalf("crash call: code %d (%q), want -32603 naming the server", r.RPCError(), r.Body)
	}
	select {
	case r := <-sleeping:
		if r.RPCError() != -32603 || !strings.Contains(r.Body, `server \"echo\"`) {
			t.Fatalf("the other Session's In flight call: code %d (%q), want -32603 naming the server", r.RPCError(), r.Body)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("an In flight call was not answered when the Backend crashed")
	}
	// A lazy Backend never restarts while idle.
	time.Sleep(300 * time.Millisecond)
	if n := len(h.Starts("echo")); n != 1 {
		t.Fatalf("pid log shows %d Starts after the crash with nothing asking, want 1", n)
	}
	if r := h.raw(http.MethodPost, "echo", sid(id), callCountBody); !strings.Contains(r.Body, `"1"`) {
		t.Errorf("after a crash the next call should hit a fresh Backend: %q", r.Body)
	}
	if n := len(h.Starts("echo")); n != 2 {
		t.Errorf("pid log shows %d Starts, want 2", n)
	}
}

// A crash cancels the Backend's In flight request to a Session toward that
// Session, and the call that was waiting gets -32603.
func TestCrashCancelsInFlightServerRequestToSession(t *testing.T) {
	t.Parallel()
	h := startProxy(t, map[string]fakeSpec{"s": {}})
	gate := newElicitGate()
	cs := h.ConnectWith("s", gate.client(), false)
	h.waitStreams(1)
	asking := callAsync(context.Background(), cs, toolCall("ask_elicit", nil))
	waitClosed(t, gate.entered, "the elicitation to reach the client")
	crashed := callAsync(context.Background(), cs, toolCall("crash", nil))
	for _, ch := range []<-chan callOutcome{asking, crashed} {
		var je *jsonrpc.Error
		if o := waitOutcome(t, ch); !errors.As(o.err, &je) || je.Code != -32603 || !strings.Contains(je.Message, `"s"`) {
			t.Errorf("In flight call = %+v, want -32603 naming the server", o)
		}
	}
	waitClosed(t, gate.cancelled, "the client's elicitation to be cancelled")
}

// Done-when: N parallel first calls against a stopped, slow-starting Backend
// share one Start.
func TestConcurrentFirstCallsShareOneStart(t *testing.T) {
	t.Parallel()
	h := startProxy(t, map[string]fakeSpec{"slow": {Args: []string{"--start-delay", "400ms"}, Idle: reapIdle}})
	const n = 6
	ids := make([]string, n)
	for i := range ids {
		ids[i] = h.rawInitialize("slow")
	}
	h.waitLog("backend reaped")
	if got := len(h.Starts("slow")); got != 1 {
		t.Fatalf("pid log shows %d Starts before the calls, want 1", got)
	}
	results := make(chan rawResponse, n)
	for _, id := range ids {
		go func() { results <- h.raw(http.MethodPost, "slow", sid(id), callCountBody) }()
	}
	for range n {
		if r := <-results; r.Message["result"] == nil {
			t.Errorf("parallel first call failed: %q", r.Body)
		}
	}
	if got := len(h.Starts("slow")); got != 2 {
		t.Errorf("pid log shows %d Starts after %d parallel calls, want 2 (one shared)", got, n)
	}
}

// A failing Server opens the gate: requests inside the window get -32010 with
// the last reason and spawn nothing; once it closes one retry happens.
func TestFailStartOpensBackoffGate(t *testing.T) {
	t.Parallel()
	h := startProxy(t, map[string]fakeSpec{"bad": {Args: []string{"--fail-start"}}}, withBackoff(600*time.Millisecond, 5*time.Second))
	if r := h.raw(http.MethodPost, "bad", nil, initializeBody); r.RPCError() != backend.CodeStartFailed {
		t.Fatalf("first request: code %d (%q), want -32010", r.RPCError(), r.Body)
	}
	h.waitLog("fake: failing start on request")
	for range 3 {
		r := h.raw(http.MethodPost, "bad", nil, initializeBody)
		if r.RPCError() != backend.CodeStartFailed || !strings.Contains(r.Body, `server \"bad\"`) || !strings.Contains(r.Body, "backing off") {
			t.Fatalf("request inside the window: code %d (%q), want -32010 naming the server and the gate", r.RPCError(), r.Body)
		}
	}
	if n := h.failedStarts(); n != 1 {
		t.Fatalf("%d processes launched inside the window, want 1", n)
	}
	eventually(t, "the retry after the window", func() bool {
		h.raw(http.MethodPost, "bad", nil, initializeBody)
		return h.failedStarts() >= 2
	})
	if n := h.failedStarts(); n != 2 {
		t.Errorf("%d launches, want exactly one retry (the window doubled)", n)
	}
}

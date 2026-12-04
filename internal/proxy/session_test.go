package proxy_test

import (
	"errors"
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
	// The go-sdk client sees the same code.
	_, err := h.TryConnect("bad")
	var je *jsonrpc.Error
	if !errors.As(err, &je) || je.Code != backend.CodeStartFailed {
		t.Errorf("client error = %v, want JSON-RPC -32010", err)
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
	if r := h.raw(http.MethodPost, "echo", sid(id), crash); r.RPCError() != -32603 {
		t.Fatalf("crash call: code %d (%q), want -32603", r.RPCError(), r.Body)
	}
	if r := h.raw(http.MethodPost, "echo", sid(id), callCountBody); !strings.Contains(r.Body, `"1"`) {
		t.Errorf("after a crash the next call should hit a fresh Backend: %q", r.Body)
	}
	if n := len(h.Starts("echo")); n != 2 {
		t.Errorf("pid log shows %d Starts, want 2", n)
	}
}

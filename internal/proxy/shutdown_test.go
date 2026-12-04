package proxy_test

import (
	"net/http"
	"strings"
	"testing"
	"time"
)

// Proxy shutdown (issue #8): In flight requests are errored while their Session
// is still open, so the client reads a JSON-RPC error, not a dropped stream.

const sleepCall = `{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"sleep","arguments":{"ms":20000}}}`

// wantShuttingDown fails unless r is the -32603 a request gets when the proxy
// shuts down, naming the Server.
func wantShuttingDown(t *testing.T, what string, r rawResponse) {
	t.Helper()
	if r.RPCError() != -32603 || !strings.Contains(r.Body, "proxy is shutting down") || !strings.Contains(r.Body, `server \"s\"`) {
		t.Fatalf("%s: status %d, code %d, body %q; want -32603 naming the Server and saying the proxy is shutting down",
			what, r.Status, r.RPCError(), r.Body)
	}
}

func TestCloseErrorsAnInFlightCall(t *testing.T) {
	t.Parallel()
	h := startProxy(t, map[string]fakeSpec{"s": {}})
	id := h.rawInitialize("s")
	reply := make(chan rawResponse, 1)
	go func() { reply <- h.raw(http.MethodPost, "s", sid(id), sleepCall) }()
	h.waitRecords("s", "running", 1)

	h.Proxy.Close()

	select {
	case r := <-reply:
		wantShuttingDown(t, "In flight call", r)
	case <-time.After(10 * time.Second):
		t.Fatal("the In flight call was never answered")
	}
}

func TestCloseErrorsARequestWaitingForAStart(t *testing.T) {
	t.Parallel()
	// After a Reap the next Start hangs in the replay of the logging level, so
	// the call waits for it.
	h := startProxy(t, map[string]fakeSpec{"s": {
		Args: []string{"--setlevel-fault", "hang", "--setlevel-fault-after", "1"}, Idle: reapIdle,
	}})
	id := h.rawInitialize("s")
	h.raw(http.MethodPost, "s", sid(id), `{"jsonrpc":"2.0","id":2,"method":"logging/setLevel","params":{"level":"warning"}}`)
	h.waitStatus("the Backend reaped", func(b statusBody) bool { return b.Servers["s"].State == "stopped" })
	reply := make(chan rawResponse, 1)
	go func() { reply <- h.raw(http.MethodPost, "s", sid(id), sleepCall) }()
	h.waitStatus("the second Start in progress", func(b statusBody) bool { return b.Servers["s"].State == "starting" })

	h.Proxy.Close()

	select {
	case r := <-reply:
		wantShuttingDown(t, "request waiting for a Start", r)
	case <-time.After(10 * time.Second):
		t.Fatal("the request waiting for a Start was never answered")
	}
}

// A Backend still in its Start does not hold shutdown to the start timeout.
func TestCloseDoesNotWaitOutASlowStart(t *testing.T) {
	t.Parallel()
	h := startProxy(t, map[string]fakeSpec{"s": {Args: []string{"--start-delay", "20s"}, StartTimeout: "60s"}})
	reply := make(chan rawResponse, 1)
	go func() { reply <- h.raw(http.MethodPost, "s", nil, initializeBody) }()
	h.waitStatus("the Start in progress", func(b statusBody) bool { return b.Servers["s"].State == "starting" })

	closed := make(chan struct{})
	go func() { h.Proxy.Close(); close(closed) }()
	select {
	case <-closed:
	case <-time.After(5 * time.Second):
		t.Fatal("Close did not return while a Backend was mid-Start")
	}
	select {
	case <-reply:
	case <-time.After(5 * time.Second):
		t.Fatal("the initialize that raced the shutdown was never answered")
	}
}

func TestRequestsAfterCloseAreRefused(t *testing.T) {
	t.Parallel()
	h := startProxy(t, map[string]fakeSpec{"s": {}})
	id := h.rawInitialize("s") // also fills the Cache entry
	h.Proxy.Close()

	r := h.raw(http.MethodPost, "s", sid(id), sleepCall)
	if r.Status != http.StatusNotFound || r.RPCError() != -32001 {
		t.Fatalf("call on a Session after Close: status %d, code %d, body %q; want 404 and -32001", r.Status, r.RPCError(), r.Body)
	}
	r = h.raw(http.MethodPost, "s", nil, initializeBody)
	if r.Status != http.StatusServiceUnavailable || r.Header.Get("Mcp-Session-Id") != "" {
		t.Fatalf("initialize after Close: status %d, session %q, body %q; want 503 and no Session", r.Status, r.Header.Get("Mcp-Session-Id"), r.Body)
	}
	if r.RPCError() != -32603 || !strings.Contains(r.Body, "proxy is shutting down") {
		t.Fatalf("initialize after Close: code %d, body %q; want -32603 saying the proxy is shutting down", r.RPCError(), r.Body)
	}
}

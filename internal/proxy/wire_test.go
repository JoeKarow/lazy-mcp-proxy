package proxy_test

// Wire-quirk tests: hand-coded raw-HTTP replays of the sequences captured from
// Claude Code and Claude Desktop (issue #11, test harness design #13).
//
// Host 421 / Origin 403 are covered by TestHostCheck and TestOriginCheck in
// proxy_test.go, which already assert exactly those statuses on every route.

import (
	"context"
	"net/http"
	"strings"
	"sync"
	"testing"

	"github.com/JoeKarow/lazy-mcp-proxy/internal/backend"
)

const (
	listToolsBody  = `{"jsonrpc":"2.0","id":2,"method":"tools/list"}`
	initializedMsg = `{"jsonrpc":"2.0","method":"notifications/initialized"}`
	discoverProbe  = `{"jsonrpc":"2.0","id":"server-discover-probe-1","method":"server/discover","params":{"_meta":{"io.modelcontextprotocol/protocolVersion":"2026-07-28","io.modelcontextprotocol/clientInfo":{"name":"claude-code","version":"2.1.305"},"io.modelcontextprotocol/clientCapabilities":{"roots":{"listChanged":true},"elicitation":{"form":{},"url":{}},"extensions":{"io.modelcontextprotocol/tasks":{}}}}}}`
)

var discoverHeaders = map[string]string{"Mcp-Method": "server/discover", "MCP-Protocol-Version": "2026-07-28"}

// openStream opens a Session's GET stream and returns its status and
// Content-Type once the headers arrive; the stream stays open until cleanup.
func (h *harness) openStream(name, session string) (int, string) {
	h.t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, h.URL(name), nil)
	if err != nil {
		cancel()
		h.t.Fatal(err)
	}
	req.Header.Set("Accept", "text/event-stream")
	req.Header.Set("Mcp-Session-Id", session)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		cancel()
		h.t.Fatal(err)
	}
	h.t.Cleanup(func() { cancel(); resp.Body.Close() })
	return resp.StatusCode, resp.Header.Get("Content-Type")
}

// Claude Code opens with a server/discover probe. The proxy answers 400 with
// -32600; Claude Code then sends a legacy initialize, which works.
func TestWireDiscoverProbeFallsBackToInitialize(t *testing.T) {
	t.Parallel()
	h := startProxy(t, map[string]fakeSpec{"echo": {}})

	probe := h.raw(http.MethodPost, "echo", discoverHeaders, discoverProbe)
	if probe.Status != http.StatusBadRequest || probe.RPCError() != -32600 {
		t.Fatalf("probe = %d code %d (%q), want 400 and -32600", probe.Status, probe.RPCError(), probe.Body)
	}
	if probe.Header.Get("Mcp-Session-Id") != "" {
		t.Error("a rejected probe must not mint a Session")
	}

	init := h.raw(http.MethodPost, "echo", nil, initializeBody)
	id := init.Header.Get("Mcp-Session-Id")
	if init.Status != http.StatusOK || id == "" || init.Message["result"] == nil {
		t.Fatalf("fallback initialize = %d session %q (%q)", init.Status, id, init.Body)
	}
	hdr := map[string]string{"Mcp-Session-Id": id, "MCP-Protocol-Version": backend.ProtocolVersion}
	if r := h.raw(http.MethodPost, "echo", hdr, initializedMsg); r.Status != http.StatusAccepted {
		t.Errorf("notifications/initialized = %d, want 202", r.Status)
	}
	if r := h.raw(http.MethodPost, "echo", hdr, listToolsBody); r.Message["result"] == nil {
		t.Errorf("tools/list on the fallback Session: %q", r.Body)
	}
}

// After a lost Session (proxy restart: here an id the proxy never minted) the
// 404 makes Claude Code re-probe, initialise twice in parallel, keep one and
// retry the failed tools/call once on it.
func TestWire404ReinitialisesWithDuplicateInitBurst(t *testing.T) {
	t.Parallel()
	h := startProxy(t, map[string]fakeSpec{"echo": {}})

	if r := h.raw(http.MethodPost, "echo", sid("lost-session"), callCountBody); r.Status != http.StatusNotFound {
		t.Fatalf("call on a lost Session = %d (%q), want 404", r.Status, r.Body)
	}
	for range 2 { // two probes, as captured
		if r := h.raw(http.MethodPost, "echo", discoverHeaders, discoverProbe); r.Status != http.StatusBadRequest {
			t.Fatalf("re-probe = %d, want 400", r.Status)
		}
	}

	ids := make([]string, 2)
	var wg sync.WaitGroup
	for i := range ids {
		wg.Go(func() {
			r := h.raw(http.MethodPost, "echo", nil, initializeBody)
			ids[i] = r.Header.Get("Mcp-Session-Id")
		})
	}
	wg.Wait()
	if ids[0] == "" || ids[1] == "" || ids[0] == ids[1] {
		t.Fatalf("the burst should mint two distinct Sessions, got %q", ids)
	}

	// Keep one, retry the call once; drop the other (DELETE).
	if r := h.raw(http.MethodPost, "echo", sid(ids[0]), callCountBody); r.Message["result"] == nil {
		t.Errorf("retry on the kept Session: %q", r.Body)
	}
	if r := h.raw(http.MethodDelete, "echo", sid(ids[1]), ""); r.Status != http.StatusNoContent {
		t.Errorf("dropping the duplicate Session = %d, want 204", r.Status)
	}
	if r := h.raw(http.MethodPost, "echo", sid(ids[0]), callCountBody); r.Message["result"] == nil {
		t.Errorf("the kept Session must survive its sibling's DELETE: %q", r.Body)
	}
	if n := len(h.Starts("echo")); n != 1 {
		t.Errorf("pid log shows %d Starts after the burst, want 1", n)
	}
}

// Claude Desktop opens two Sessions per Server (chat and agent mode), each
// with its own capabilities, each initialising, opening a GET stream, then
// listing tools. Both are served by one Backend.
func TestWireDesktopTwoSessionsPerServer(t *testing.T) {
	t.Parallel()
	h := startProxy(t, map[string]fakeSpec{"echo": {}})

	initBody := func(name, version, caps string) string {
		return `{"jsonrpc":"2.0","id":0,"method":"initialize","params":{"protocolVersion":"2025-11-25","capabilities":` + caps + `,"clientInfo":{"name":"` + name + `","version":"` + version + `"}}}`
	}
	chat := h.raw(http.MethodPost, "echo", nil, initBody("claude-ai", "0.1.0",
		`{"elicitation":{"form":{},"url":{}},"extensions":{"io.modelcontextprotocol/ui":{"mimeTypes":["text/html;profile=mcp-app"]}}}`))
	agent := h.raw(http.MethodPost, "echo", nil, initBody("local-agent-mode-echo", "1.0.0",
		`{"roots":{"listChanged":true},"extensions":{"io.modelcontextprotocol/ui":{"mimeTypes":["text/html;profile=mcp-app"]}}}`))
	a, b := chat.Header.Get("Mcp-Session-Id"), agent.Header.Get("Mcp-Session-Id")
	if a == "" || b == "" || a == b {
		t.Fatalf("want two distinct Sessions, got %q and %q", a, b)
	}

	for _, id := range []string{a, b} {
		hdr := map[string]string{"Mcp-Session-Id": id, "MCP-Protocol-Version": backend.ProtocolVersion}
		if r := h.raw(http.MethodPost, "echo", hdr, initializedMsg); r.Status != http.StatusAccepted {
			t.Errorf("notifications/initialized = %d, want 202", r.Status)
		}
		if status, ct := h.openStream("echo", id); status != http.StatusOK || !strings.HasPrefix(ct, "text/event-stream") {
			t.Errorf("GET stream = %d %q, want 200 text/event-stream", status, ct)
		}
		if r := h.raw(http.MethodPost, "echo", hdr, listToolsBody); r.Message["result"] == nil {
			t.Errorf("tools/list: %q", r.Body)
		}
	}
	// The agent-mode Session's roots/list_changed notification is accepted.
	agentHdr := map[string]string{"Mcp-Session-Id": b, "MCP-Protocol-Version": backend.ProtocolVersion}
	if r := h.raw(http.MethodPost, "echo", agentHdr, `{"jsonrpc":"2.0","method":"notifications/roots/list_changed"}`); r.Status != http.StatusAccepted {
		t.Errorf("roots/list_changed = %d, want 202", r.Status)
	}
	h.waitStreams(2)
	if n := len(h.Starts("echo")); n != 1 {
		t.Errorf("pid log shows %d Starts for two Sessions, want 1", n)
	}
}

// Every captured client offers 2025-11-25 and accepts an older answer: the
// reply carries the Backend's 2025-06-18, and follow-up requests with
// MCP-Protocol-Version 2025-06-18 (as mcp-remote sends) are accepted.
func TestWireClientOffering20251125Gets20250618(t *testing.T) {
	t.Parallel()
	h := startProxy(t, map[string]fakeSpec{"echo": {}})

	r := h.raw(http.MethodPost, "echo", nil, initializeBody) // offers 2025-11-25
	res, _ := r.Message["result"].(map[string]any)
	if res["protocolVersion"] != "2025-06-18" {
		t.Fatalf("protocolVersion = %v, want 2025-06-18 (%q)", res["protocolVersion"], r.Body)
	}
	hdr := map[string]string{"Mcp-Session-Id": r.Header.Get("Mcp-Session-Id"), "MCP-Protocol-Version": "2025-06-18"}
	if r := h.raw(http.MethodPost, "echo", hdr, callCountBody); r.Message["result"] == nil {
		t.Errorf("follow-up with MCP-Protocol-Version 2025-06-18: %q", r.Body)
	}
}

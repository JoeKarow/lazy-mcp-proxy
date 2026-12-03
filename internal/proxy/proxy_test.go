package proxy_test

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/JoeKarow/lazy-mcp-proxy/internal/config"
	"github.com/JoeKarow/lazy-mcp-proxy/internal/proxy"
)

const secret = "SECRET-s3cr3t-value"

const servers = `{"mcpServers":{
  "alpha":    {"command":"run-alpha","args":["--token","` + secret + `"],"env":{"API_KEY":"` + secret + `"}},
  "beta":     {"command":"run-beta"},
  "disabled": {"command":"run-off","enabled":false}
}}`

func newProxy(t *testing.T, opts proxy.Options) *proxy.Proxy {
	t.Helper()
	if opts.Config == nil {
		cfg, err := config.Parse([]byte(servers))
		if err != nil {
			t.Fatal(err)
		}
		opts.Config = cfg
	}
	p, err := proxy.New(opts)
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func do(p *proxy.Proxy, method, target string, hdr map[string]string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(method, target, nil)
	req.Host = "127.0.0.1:8080" // httptest defaults to example.com
	for k, v := range hdr {
		if k == "Host" {
			req.Host = v
			continue
		}
		req.Header.Set(k, v)
	}
	rec := httptest.NewRecorder()
	p.ServeHTTP(rec, req)
	return rec
}

func TestNewRequiresConfig(t *testing.T) {
	if _, err := proxy.New(proxy.Options{}); err == nil {
		t.Fatal("New without a Config must fail")
	}
}

func TestHealthz(t *testing.T) {
	p := newProxy(t, proxy.Options{})
	for _, method := range []string{http.MethodGet, http.MethodHead} {
		rec := do(p, method, "/servers/alpha/healthz", nil)
		if rec.Code != http.StatusNoContent {
			t.Errorf("%s healthz = %d, want 204", method, rec.Code)
		}
		if rec.Body.Len() != 0 {
			t.Errorf("%s healthz body = %q, want empty", method, rec.Body)
		}
	}
}

func TestUnknownAndDisabledAreAPlain404(t *testing.T) {
	p := newProxy(t, proxy.Options{})
	for _, target := range []string{
		"/servers/nope/healthz",
		"/servers/nope/mcp",
		"/servers/nope/mcp/",
		"/servers/disabled/healthz",
		"/servers/disabled/mcp",
		"/servers/disabled/mcp/",
		"/",
		"/servers",
		"/servers/",
		"/servers/alpha",
		"/servers/alpha/other",
		"/servers/alpha/mcp/extra",
		"/servers//mcp",
		"/status/extra",
	} {
		for _, method := range []string{http.MethodGet, http.MethodPost} {
			rec := do(p, method, target, nil)
			if rec.Code != http.StatusNotFound {
				t.Errorf("%s %s = %d, want 404", method, target, rec.Code)
			}
			body := strings.TrimSpace(rec.Body.String())
			if strings.HasPrefix(body, "{") || strings.Contains(body, "jsonrpc") {
				t.Errorf("%s %s: 404 body must not be JSON-RPC: %q", method, target, body)
			}
			if ct := rec.Header().Get("Content-Type"); strings.Contains(ct, "json") {
				t.Errorf("%s %s: 404 Content-Type = %q, want plain", method, target, ct)
			}
		}
	}
	// Other methods on healthz and /status are not routes either.
	if rec := do(p, http.MethodPost, "/servers/alpha/healthz", nil); rec.Code != http.StatusNotFound {
		t.Errorf("POST healthz = %d, want 404", rec.Code)
	}
	if rec := do(p, http.MethodPost, "/status", nil); rec.Code != http.StatusNotFound {
		t.Errorf("POST /status = %d, want 404", rec.Code)
	}
}

// Until the tracer bullet, a configured Server's MCP endpoint is a plain 501
// at both spellings, with no redirect.
func TestMCPEndpointIsNotImplementedYet(t *testing.T) {
	p := newProxy(t, proxy.Options{})
	for _, target := range []string{"/servers/alpha/mcp", "/servers/alpha/mcp/"} {
		for _, method := range []string{http.MethodGet, http.MethodPost, http.MethodDelete} {
			if rec := do(p, method, target, nil); rec.Code != http.StatusNotImplemented {
				t.Errorf("%s %s = %d, want 501", method, target, rec.Code)
			}
		}
	}
}

func TestHostCheck(t *testing.T) {
	p := newProxy(t, proxy.Options{})
	for _, host := range []string{"evil.example.com", "evil.example.com:8080", "localhost.evil.com", "10.0.0.1:80", "0.0.0.0"} {
		for _, target := range []string{"/status", "/servers/alpha/healthz", "/servers/alpha/mcp", "/servers/nope/mcp", "/"} {
			if rec := do(p, http.MethodGet, target, map[string]string{"Host": host}); rec.Code != http.StatusMisdirectedRequest {
				t.Errorf("Host %q %s = %d, want 421", host, target, rec.Code)
			}
		}
	}
	for _, host := range []string{"localhost", "localhost:8080", "LOCALHOST:1", "127.0.0.1", "127.0.0.1:9000", "[::1]", "[::1]:9000"} {
		if rec := do(p, http.MethodGet, "/status", map[string]string{"Host": host}); rec.Code != http.StatusOK {
			t.Errorf("Host %q /status = %d, want 200", host, rec.Code)
		}
	}
}

func TestOriginCheck(t *testing.T) {
	p := newProxy(t, proxy.Options{})
	for _, origin := range []string{"http://evil.example.com", "https://evil.example.com:3000", "http://localhost.evil.com", "null", "not a url"} {
		for _, target := range []string{"/status", "/servers/alpha/healthz", "/servers/alpha/mcp"} {
			if rec := do(p, http.MethodGet, target, map[string]string{"Origin": origin}); rec.Code != http.StatusForbidden {
				t.Errorf("Origin %q %s = %d, want 403", origin, target, rec.Code)
			}
		}
	}
	for _, origin := range []string{"http://localhost:3000", "https://localhost", "http://127.0.0.1:8080", "http://[::1]:5"} {
		if rec := do(p, http.MethodGet, "/status", map[string]string{"Origin": origin}); rec.Code != http.StatusOK {
			t.Errorf("Origin %q /status = %d, want 200", origin, rec.Code)
		}
	}
	// Host is checked before Origin: a bad Host wins with 421.
	rec := do(p, http.MethodGet, "/status", map[string]string{"Host": "evil.example.com", "Origin": "http://evil.example.com"})
	if rec.Code != http.StatusMisdirectedRequest {
		t.Errorf("bad Host and Origin = %d, want 421", rec.Code)
	}
}

func TestStatusShape(t *testing.T) {
	p := newProxy(t, proxy.Options{Version: "v1.2.3"})
	rec := do(p, http.MethodGet, "/status", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d", rec.Code)
	}
	if ct := rec.Header().Get("Content-Type"); !strings.HasPrefix(ct, "application/json") {
		t.Errorf("Content-Type = %q", ct)
	}
	var got map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	// mcp-proxy's three keys, plus the version ADR 0006 puts in /status.
	for _, k := range []string{"api_last_activity", "active_sse_connections", "server_instances", "version"} {
		if _, ok := got[k]; !ok {
			t.Errorf("missing key %q in %v", k, got)
		}
	}
	if len(got) != 4 {
		t.Errorf("unexpected keys: %v", got)
	}
	if got["active_sse_connections"] != float64(0) {
		t.Errorf("active_sse_connections = %v, want 0", got["active_sse_connections"])
	}
	if got["version"] != "v1.2.3" {
		t.Errorf("version = %v", got["version"])
	}
	inst, _ := got["server_instances"].(map[string]any)
	if len(inst) != 2 || inst["alpha"] != "configured" || inst["beta"] != "configured" {
		t.Errorf("server_instances = %v, want alpha and beta configured, no disabled", inst)
	}
	ts, _ := got["api_last_activity"].(string)
	if _, err := time.Parse(time.RFC3339Nano, ts); err != nil {
		t.Errorf("api_last_activity %q is not a timestamp: %v", ts, err)
	}
}

func TestAPILastActivityMovesOnlyOnMCPRequests(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	p := newProxy(t, proxy.Options{Now: func() time.Time { return now }})
	activity := func() string {
		var got struct {
			Activity string `json:"api_last_activity"`
		}
		if err := json.Unmarshal(do(p, http.MethodGet, "/status", nil).Body.Bytes(), &got); err != nil {
			t.Fatal(err)
		}
		return got.Activity
	}
	start := activity()
	if start != "2026-01-01T00:00:00Z" {
		t.Fatalf("initial api_last_activity = %q", start)
	}

	now = now.Add(time.Minute)
	do(p, http.MethodGet, "/servers/alpha/healthz", nil)
	do(p, http.MethodGet, "/status", nil)
	do(p, http.MethodGet, "/servers/nope/mcp", nil)
	if got := activity(); got != start {
		t.Errorf("healthz, /status and unknown names moved api_last_activity to %q", got)
	}

	do(p, http.MethodPost, "/servers/alpha/mcp", nil)
	if got := activity(); got != "2026-01-01T00:01:00Z" {
		t.Errorf("an MCP request should move api_last_activity; got %q", got)
	}
}

// Config args and env never reach log output, even at debug level.
func TestLogsNeverContainConfigValues(t *testing.T) {
	var buf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug}))
	p := newProxy(t, proxy.Options{Logger: logger})
	for _, target := range []string{"/status", "/servers/alpha/healthz", "/servers/alpha/mcp", "/servers/nope/mcp"} {
		do(p, http.MethodGet, target, nil)
	}
	out := buf.String()
	if out == "" {
		t.Fatal("expected debug output")
	}
	for _, leak := range []string{secret, "--token", "API_KEY"} {
		if strings.Contains(out, leak) {
			t.Errorf("log output leaks %q:\n%s", leak, out)
		}
	}
	if !strings.Contains(out, "[redacted]") || !strings.Contains(out, "run-alpha") {
		t.Errorf("expected the Server record with argv[0] and [redacted]:\n%s", out)
	}
}

func TestOptionsTimingDefaults(t *testing.T) {
	p := newProxy(t, proxy.Options{})
	got := p.Timing()
	want := proxy.Timing{SessionExpiry: time.Hour, CancelGrace: 30 * time.Second, BackoffBase: time.Second, BackoffMax: time.Minute}
	if got != want {
		t.Errorf("Timing() = %+v, want %+v", got, want)
	}
	p = newProxy(t, proxy.Options{SessionExpiry: time.Second, CancelGrace: time.Millisecond, BackoffBase: time.Millisecond, BackoffMax: 2 * time.Millisecond})
	want = proxy.Timing{SessionExpiry: time.Second, CancelGrace: time.Millisecond, BackoffBase: time.Millisecond, BackoffMax: 2 * time.Millisecond}
	if got := p.Timing(); got != want {
		t.Errorf("Timing() = %+v, want %+v", got, want)
	}
}

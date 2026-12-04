package proxy_test

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/JoeKarow/lazy-mcp-proxy/internal/config"
	"github.com/JoeKarow/lazy-mcp-proxy/internal/proxy"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

func TestMain(m *testing.M) {
	if os.Getenv(fakeEnv) == "1" {
		runFake(os.Args[1:])
		return
	}
	os.Exit(m.Run())
}

// fakeSpec describes one Server backed by the fake. Args are the fake's
// startup flags; the harness adds --pidlog itself.
type fakeSpec struct {
	Args         []string
	StartTimeout string // servers.json duration; empty takes the default
	Idle         string
	CacheMaxAge  string
	Env          map[string]string // extra configured env, besides the fake marker
	Resident     bool              // `lazy: false`
}

// harness is an in-process proxy behind httptest, with the fakes it launches.
type harness struct {
	t      *testing.T
	Proxy  *proxy.Proxy
	Server *httptest.Server
	Logs   *syncBuffer
	dir    string
}

type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// startProxy builds a proxy for the given fake Servers and serves it.
func startProxy(t *testing.T, specs map[string]fakeSpec, mutate ...func(*proxy.Options)) *harness {
	t.Helper()
	return startProxyIn(t, t.TempDir(), specs, mutate...)
}

// startProxyIn is startProxy with a chosen working directory, which holds the
// pid logs and the default cache. Two proxies on one dir share both, so the
// second sees the first's Cache entries and its Starts.
func startProxyIn(t *testing.T, dir string, specs map[string]fakeSpec, mutate ...func(*proxy.Options)) *harness {
	t.Helper()
	h := &harness{t: t, Logs: &syncBuffer{}, dir: dir}
	servers := map[string]any{}
	for name, spec := range specs {
		args := append([]string{"--pidlog", h.pidLogPath(name)}, spec.Args...)
		opts := map[string]any{}
		if spec.StartTimeout != "" {
			opts["startTimeout"] = spec.StartTimeout
		}
		if spec.Idle != "" {
			opts["idle"] = spec.Idle
		}
		if spec.Resident {
			opts["lazy"] = false
		}
		if spec.CacheMaxAge != "" {
			opts["cacheMaxAge"] = spec.CacheMaxAge
		}
		env := map[string]string{fakeEnv: "1"}
		for k, v := range spec.Env {
			env[k] = v
		}
		servers[name] = map[string]any{
			"command":      os.Args[0],
			"args":         args,
			"env":          env,
			"lazyMcpProxy": opts,
		}
	}
	raw, err := json.Marshal(map[string]any{"mcpServers": servers})
	if err != nil {
		t.Fatal(err)
	}
	cfg, err := config.Parse(raw)
	if err != nil {
		t.Fatal(err)
	}
	o := proxy.Options{
		Config:   cfg,
		Logger:   slog.New(slog.NewTextHandler(h.Logs, &slog.HandlerOptions{Level: slog.LevelDebug})),
		CacheDir: h.CacheDir(), // never the real user cache
	}
	for _, m := range mutate {
		m(&o)
	}
	if h.Proxy, err = proxy.New(o); err != nil {
		t.Fatal(err)
	}
	h.Server = httptest.NewServer(h.Proxy)
	t.Cleanup(func() {
		h.Server.Close()
		h.Proxy.Close()
	})
	return h
}

func (h *harness) pidLogPath(name string) string { return filepath.Join(h.dir, name+".pids") }

// CacheDir is the harness's default cache directory.
func (h *harness) CacheDir() string { return filepath.Join(h.dir, "cache") }

// URL is the MCP endpoint of a Server.
func (h *harness) URL(name string) string { return h.Server.URL + "/servers/" + name + "/mcp" }

// pidEntry is one line of a pid log.
type pidEntry struct {
	Kind string // "start" or "child"
	Pid  int
	Pgid int // start lines only
}

// Starts returns the "start" lines of a Server's pid log: one per Backend launched.
func (h *harness) Starts(name string) []pidEntry {
	h.t.Helper()
	f, err := os.Open(h.pidLogPath(name))
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		h.t.Fatal(err)
	}
	defer f.Close()
	var out []pidEntry
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		var e pidEntry
		fields := strings.Fields(sc.Text())
		if len(fields) < 2 {
			continue
		}
		e.Kind = fields[0]
		e.Pid = atoi(h.t, fields[1])
		if e.Kind == "start" && len(fields) > 2 {
			e.Pgid = atoi(h.t, fields[2])
		}
		if e.Kind == "start" {
			out = append(out, e)
		}
	}
	if err := sc.Err(); err != nil {
		h.t.Fatal(err)
	}
	return out
}

// waitStarts polls until the Server's pid log holds at least n Starts and
// returns them.
func waitStarts(t *testing.T, h *harness, name string, n int) []pidEntry {
	t.Helper()
	var starts []pidEntry
	eventually(t, fmt.Sprintf("%d Starts of %s", n, name), func() bool {
		starts = h.Starts(name)
		return len(starts) >= n
	})
	return starts
}

// wantStarts fails unless the pid log holds exactly n Starts right now.
func wantStarts(t *testing.T, h *harness, name string, n int) {
	t.Helper()
	if got := len(h.Starts(name)); got != n {
		t.Fatalf("%s: %d Backend Starts in the pid log, want %d", name, got, n)
	}
}

// failedStarts counts the launches of a --fail-start fake, which dies before
// it reaches the pid log, by the stderr line the proxy logged for each.
func (h *harness) failedStarts() int {
	return strings.Count(h.Logs.String(), "fake: failing start on request")
}

// Options mutators for startProxy.

func withClock(c *clock) func(*proxy.Options) {
	return func(o *proxy.Options) { o.Now = c.Now }
}

func withStopWait(d time.Duration) func(*proxy.Options) {
	return func(o *proxy.Options) { o.StopWait = d }
}

func withBackoff(base, ceiling time.Duration) func(*proxy.Options) {
	return func(o *proxy.Options) { o.BackoffBase, o.BackoffMax = base, ceiling }
}

func withCancelGrace(d time.Duration) func(*proxy.Options) {
	return func(o *proxy.Options) { o.CancelGrace = d }
}

func withServerRequestTimeout(d time.Duration) func(*proxy.Options) {
	return func(o *proxy.Options) { o.ServerRequestTimeout = d }
}

func atoi(t *testing.T, s string) int {
	t.Helper()
	var n int
	for _, c := range s {
		if c < '0' || c > '9' {
			t.Fatalf("bad number %q", s)
		}
		n = n*10 + int(c-'0')
	}
	return n
}

// waitGone polls kill(-pgid, 0) until the process group is gone.
func waitGone(t *testing.T, pgid int, within time.Duration) {
	t.Helper()
	deadline := time.Now().Add(within)
	for time.Now().Before(deadline) {
		if err := syscall.Kill(-pgid, 0); err == syscall.ESRCH {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("process group %d still exists after %v", pgid, within)
}

// eventually polls cond every 10ms until it holds, failing the test after 10s.
// Use it to wait FOR something; a pause that proves something does not happen
// stays a plain time.Sleep window.
func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// waitLog waits until the proxy's log holds substr.
func (h *harness) waitLog(substr string) {
	h.t.Helper()
	eventually(h.t, "log line "+substr, func() bool { return strings.Contains(h.Logs.String(), substr) })
}

// Connect opens a go-sdk client Session on a Server.
func (h *harness) Connect(name string) *mcp.ClientSession {
	h.t.Helper()
	cs, err := h.TryConnect(name)
	if err != nil {
		h.t.Fatalf("connect %s: %v", name, err)
	}
	return cs
}

// TryConnect is Connect that returns the error instead of failing the test.
func (h *harness) TryConnect(name string) (*mcp.ClientSession, error) {
	return h.tryConnectWith(name, mcp.NewClient(&mcp.Implementation{Name: "test-client", Version: "0"}, nil), false)
}

// ConnectWith is Connect for a client the test built (roots, handlers).
// noStream skips the standalone GET stream, so the Session can receive
// nothing but replies.
func (h *harness) ConnectWith(name string, client *mcp.Client, noStream bool) *mcp.ClientSession {
	h.t.Helper()
	cs, err := h.tryConnectWith(name, client, noStream)
	if err != nil {
		h.t.Fatalf("connect %s: %v", name, err)
	}
	return cs
}

func (h *harness) tryConnectWith(name string, client *mcp.Client, noStream bool) (*mcp.ClientSession, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	cs, err := client.Connect(ctx, &mcp.StreamableClientTransport{Endpoint: h.URL(name), DisableStandaloneSSE: noStream}, nil)
	if err != nil {
		return nil, err
	}
	h.t.Cleanup(func() { _ = cs.Close() })
	return cs, nil
}

// waitStreams waits until n GET streams are open, as /status reports, plus a
// moment for the last one to register with its Session.
func (h *harness) waitStreams(n int) {
	h.t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		resp, err := http.Get(h.Server.URL + "/status")
		if err != nil {
			h.t.Fatal(err)
		}
		var st struct {
			Active int `json:"active_sse_connections"`
		}
		err = json.NewDecoder(resp.Body).Decode(&st)
		resp.Body.Close()
		if err != nil {
			h.t.Fatal(err)
		}
		if st.Active >= n {
			time.Sleep(100 * time.Millisecond)
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	h.t.Fatalf("fewer than %d GET streams open", n)
}

// fakeRecord is one line the fake wrote about something it received.
type fakeRecord struct {
	Pid int
	Arg string
}

// Records returns what the fakes of a Server logged under kind ("setlevel",
// "subscribe", "unsubscribe", "cancelled"), oldest first.
func (h *harness) Records(name, kind string) []fakeRecord {
	h.t.Helper()
	data, err := os.ReadFile(h.pidLogPath(name))
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		h.t.Fatal(err)
	}
	var out []fakeRecord
	for _, line := range strings.Split(string(data), "\n") {
		f := strings.Fields(line)
		if len(f) < 2 || f[0] != kind {
			continue
		}
		r := fakeRecord{Pid: atoi(h.t, f[1])}
		if len(f) > 2 {
			r.Arg = f[2]
		}
		out = append(out, r)
	}
	return out
}

// waitRecords polls until the fakes have logged at least n lines of kind.
func (h *harness) waitRecords(name, kind string, n int) []fakeRecord {
	h.t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if r := h.Records(name, kind); len(r) >= n {
			return r
		}
		time.Sleep(10 * time.Millisecond)
	}
	h.t.Fatalf("fewer than %d %q records for %s: %v", n, kind, name, h.Records(name, kind))
	return nil
}

// callText calls a tool and returns its text content.
func callText(t *testing.T, cs *mcp.ClientSession, tool string, args map[string]any) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	res, err := cs.CallTool(ctx, &mcp.CallToolParams{Name: tool, Arguments: args})
	if err != nil {
		t.Fatalf("call %s: %v", tool, err)
	}
	if res.IsError || len(res.Content) == 0 {
		t.Fatalf("call %s: error result %+v", tool, res)
	}
	tc, ok := res.Content[0].(*mcp.TextContent)
	if !ok {
		t.Fatalf("call %s: content %T", tool, res.Content[0])
	}
	return tc.Text
}

// rawResponse is a raw-HTTP reply, with the SSE body flattened to JSON-RPC
// messages when it is a stream.
type rawResponse struct {
	Status  int
	Header  http.Header
	Body    string
	Message map[string]any // first JSON-RPC message in the body, if any
}

// RPCError returns the JSON-RPC error code of the first message, or 0.
func (r rawResponse) RPCError() int {
	e, _ := r.Message["error"].(map[string]any)
	if e == nil {
		return 0
	}
	code, _ := e["code"].(float64)
	return int(code)
}

// raw sends one HTTP request to a Server's MCP endpoint and reads the reply
// to the end. Default headers suit a POST; hdr overrides, and an empty value
// removes one.
func (h *harness) raw(method, name string, hdr map[string]string, body string) rawResponse {
	h.t.Helper()
	headers := map[string]string{}
	if method == http.MethodPost {
		headers["Content-Type"] = "application/json"
		headers["Accept"] = "application/json, text/event-stream"
	}
	for k, v := range hdr {
		headers[k] = v
	}
	var rdr io.Reader
	if body != "" {
		rdr = strings.NewReader(body)
	}
	req, err := http.NewRequest(method, h.URL(name), rdr)
	if err != nil {
		h.t.Fatal(err)
	}
	for k, v := range headers {
		if v != "" {
			req.Header.Set(k, v)
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	resp, err := http.DefaultClient.Do(req.WithContext(ctx))
	if err != nil {
		h.t.Fatal(err)
	}
	defer resp.Body.Close()
	data, _ := io.ReadAll(resp.Body)
	out := rawResponse{Status: resp.StatusCode, Header: resp.Header, Body: string(data)}
	payload := out.Body
	for _, line := range strings.Split(out.Body, "\n") {
		if d, ok := strings.CutPrefix(line, "data:"); ok && strings.TrimSpace(d) != "" {
			payload = d
			break
		}
	}
	_ = json.Unmarshal([]byte(payload), &out.Message)
	return out
}

const initializeBody = `{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-11-25","capabilities":{},"clientInfo":{"name":"raw","version":"0"}}}`

// rawInitialize initialises a Session and returns its id.
func (h *harness) rawInitialize(name string) string {
	h.t.Helper()
	r := h.raw(http.MethodPost, name, nil, initializeBody)
	id := r.Header.Get("Mcp-Session-Id")
	if r.Status != http.StatusOK || id == "" {
		h.t.Fatalf("initialize: status %d, session %q, body %q", r.Status, id, r.Body)
	}
	return id
}

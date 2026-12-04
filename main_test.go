package main_test

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"
)

const secret = "SECRET-s3cr3t-value"

const goodConfig = `{"mcpServers":{
  "alpha":    {"command":"run-alpha","args":["--token","` + secret + `"],"env":{"API_KEY":"` + secret + `"}},
  "off":      {"command":"run-off","enabled":false}
}}`

var (
	buildOnce sync.Once
	binPath   string
	buildErr  error
)

// binary builds lazy-mcp-proxy once per test run.
func binary(t *testing.T) string {
	t.Helper()
	buildOnce.Do(func() {
		dir, err := os.MkdirTemp("", "lazy-mcp-proxy-test")
		if err != nil {
			buildErr = err
			return
		}
		binPath = filepath.Join(dir, "lazy-mcp-proxy")
		if out, err := exec.Command("go", "build", "-o", binPath, ".").CombinedOutput(); err != nil {
			buildErr = fmt.Errorf("go build: %v\n%s", err, out)
		}
	})
	if buildErr != nil {
		t.Fatal(buildErr)
	}
	return binPath
}

func TestMain(m *testing.M) {
	if os.Getenv(fakeBackendEnv) == "1" {
		runFakeBackend(os.Args[1])
		return
	}
	code := m.Run()
	if binPath != "" {
		_ = os.RemoveAll(filepath.Dir(binPath))
	}
	os.Exit(code)
}

func writeConfig(t *testing.T, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "servers.json")
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func freePort(t *testing.T) int {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	return l.Addr().(*net.TCPAddr).Port
}

type safeBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *safeBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *safeBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

// runFailing runs the binary expecting a startup failure, and returns stderr.
func runFailing(t *testing.T, args ...string) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	var stderr safeBuffer
	cmd := exec.CommandContext(ctx, binary(t), args...)
	cmd.Stderr = &stderr
	err := cmd.Run()
	if ctx.Err() != nil {
		t.Fatalf("%v: still running after 10s (it must fail at startup); stderr:\n%s", args, stderr.String())
	}
	if err == nil {
		t.Fatalf("%v: exited 0, want a startup failure", args)
	}
	if _, ok := err.(*exec.ExitError); !ok {
		t.Fatalf("%v: %v", args, err)
	}
	if strings.TrimSpace(stderr.String()) == "" {
		t.Errorf("%v: failed without explaining on stderr", args)
	}
	return stderr.String()
}

type running struct {
	port   int
	cmd    *exec.Cmd
	stderr *safeBuffer
	done   chan error
}

// start runs the binary with the four flags and waits for /status to answer.
func start(t *testing.T, logLevel, config string) *running {
	t.Helper()
	port := freePort(t)
	r := &running{port: port, stderr: &safeBuffer{}, done: make(chan error, 1)}
	args := []string{"--host", "127.0.0.1", "--port", fmt.Sprint(port), "--named-server-config", config}
	if logLevel != "" {
		args = append(args, "--log-level", logLevel)
	}
	r.cmd = exec.Command(binary(t), args...)
	r.cmd.Env = append(os.Environ(), "XDG_CACHE_HOME="+t.TempDir(), "HOME="+t.TempDir()) // never the user's cache
	r.cmd.Stderr = r.stderr
	if err := r.cmd.Start(); err != nil {
		t.Fatal(err)
	}
	go func() { r.done <- r.cmd.Wait() }()
	t.Cleanup(func() { _ = r.cmd.Process.Kill() })

	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		select {
		case err := <-r.done:
			t.Fatalf("exited early: %v\nstderr:\n%s", err, r.stderr.String())
		default:
		}
		resp, err := http.Get(r.url("/status"))
		if err == nil {
			resp.Body.Close()
			return r
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("never answered /status; stderr:\n%s", r.stderr.String())
	return nil
}

func (r *running) url(path string) string { return fmt.Sprintf("http://127.0.0.1:%d%s", r.port, path) }

// stop sends SIGTERM and expects a clean exit.
func (r *running) stop(t *testing.T) {
	t.Helper()
	// Idle keep-alive connections of ours (a speculative dial never used) would
	// hold the server's graceful shutdown for its whole 5s timeout.
	http.DefaultClient.CloseIdleConnections()
	if err := r.cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-r.done:
		if err != nil {
			t.Errorf("SIGTERM exit: %v\nstderr:\n%s", err, r.stderr.String())
		}
	case <-time.After(10 * time.Second):
		t.Fatal("did not exit on SIGTERM")
	}
}

func TestFourFlagsServe(t *testing.T) {
	t.Parallel()
	r := start(t, "debug", writeConfig(t, goodConfig))

	resp, err := http.Get(r.url("/status"))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var status struct {
		Instances map[string]string `json:"server_instances"`
		Version   string            `json:"version"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&status); err != nil {
		t.Fatal(err)
	}
	if len(status.Instances) != 1 || status.Instances["alpha"] != "configured" {
		t.Errorf("server_instances = %v", status.Instances)
	}
	if status.Version == "" {
		t.Error("/status reports no version")
	}

	resp2, err := http.Get(r.url("/servers/alpha/healthz"))
	if err != nil {
		t.Fatal(err)
	}
	resp2.Body.Close()
	if resp2.StatusCode != http.StatusNoContent {
		t.Errorf("healthz = %d, want 204", resp2.StatusCode)
	}
	resp3, err := http.Get(r.url("/servers/off/healthz"))
	if err != nil {
		t.Fatal(err)
	}
	resp3.Body.Close()
	if resp3.StatusCode != http.StatusNotFound {
		t.Errorf("disabled healthz = %d, want 404", resp3.StatusCode)
	}

	r.stop(t)
	log := r.stderr.String()
	if !strings.Contains(log, "version=") {
		t.Errorf("startup should log the version:\n%s", log)
	}
	if !strings.Contains(log, fmt.Sprintf("127.0.0.1:%d", r.port)) {
		t.Errorf("startup should log the listen address:\n%s", log)
	}
	// Redaction, end to end at DEBUG: no config value reaches stderr.
	for _, leak := range []string{secret, "--token", "API_KEY"} {
		if strings.Contains(log, leak) {
			t.Errorf("stderr leaks %q:\n%s", leak, log)
		}
	}
	if !strings.Contains(log, "[redacted]") || !strings.Contains(log, "run-alpha") {
		t.Errorf("expected the Server record (argv[0], [redacted]) in:\n%s", log)
	}
	if !strings.Contains(log, "level=DEBUG") {
		t.Errorf("--log-level debug should produce DEBUG records:\n%s", log)
	}
}

func TestLogLevelIsCaseInsensitiveAndDefaultsToInfo(t *testing.T) {
	t.Parallel()
	cfg := writeConfig(t, goodConfig)

	r := start(t, "", cfg)
	r.stop(t)
	if log := r.stderr.String(); !strings.Contains(log, "level=INFO") || strings.Contains(log, "level=DEBUG") {
		t.Errorf("default level should be info:\n%s", log)
	}

	// Each spelling maps to the right effective level: the start-up INFO record
	// is shown at debug and info, the DEBUG Server record only at debug.
	for _, tc := range []struct {
		level       string
		debug, info bool
	}{{"DEBUG", true, true}, {"Info", false, true}, {"WARN", false, false}, {"error", false, false}} {
		r := start(t, tc.level, cfg)
		r.stop(t)
		log := r.stderr.String()
		if got := strings.Contains(log, "level=DEBUG"); got != tc.debug {
			t.Errorf("--log-level %s: DEBUG records present = %v, want %v:\n%s", tc.level, got, tc.debug, log)
		}
		if got := strings.Contains(log, "level=INFO"); got != tc.info {
			t.Errorf("--log-level %s: INFO records present = %v, want %v:\n%s", tc.level, got, tc.info, log)
		}
	}

	r = start(t, "ERROR", cfg)
	r.stop(t)
	if log := r.stderr.String(); strings.Contains(log, "level=INFO") {
		t.Errorf("--log-level ERROR should hide INFO records:\n%s", log)
	}
}

func TestStartupFailures(t *testing.T) {
	t.Parallel()
	good := writeConfig(t, goodConfig)
	bad := writeConfig(t, `{"mcpServers":{"Bad Name":{"command":"x","args":["`+secret+`"]},"b":{"env":{"K":"`+secret+`"}}}}`)
	notJSON := writeConfig(t, `{"mcpServers": `+secret)

	cases := []struct {
		name string
		args []string
	}{
		{"unknown flag", []string{"--named-server-config", good, "--nope"}},
		{"removed mcp-proxy flag", []string{"--named-server-config", good, "--stateless"}},
		{"bad log level", []string{"--named-server-config", good, "--log-level", "trace"}},
		{"mcp-proxy's WARNING level is not accepted", []string{"--named-server-config", good, "--log-level", "WARNING"}},
		{"empty log level", []string{"--named-server-config", good, "--log-level", ""}},
		{"missing config flag", []string{"--port", "0"}},
		{"missing config file", []string{"--named-server-config", filepath.Join(t.TempDir(), "nope.json")}},
		{"bad port", []string{"--named-server-config", good, "--port", "70000"}},
		{"non-numeric port", []string{"--named-server-config", good, "--port", "abc"}},
		{"stray argument", []string{"--named-server-config", good, "extra"}},
		{"invalid servers.json", []string{"--named-server-config", bad}},
		{"servers.json is not JSON", []string{"--named-server-config", notJSON}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			stderr := runFailing(t, tc.args...)
			if strings.Contains(stderr, secret) {
				t.Errorf("stderr leaks a config value:\n%s", stderr)
			}
		})
	}

	// A bad servers.json names every bad Server and field.
	stderr := runFailing(t, "--named-server-config", bad)
	for _, want := range []string{"Bad Name", "b", "command"} {
		if !strings.Contains(stderr, want) {
			t.Errorf("stderr should mention %q:\n%s", want, stderr)
		}
	}
}

// fakeBackendEnv makes the test binary a minimal stdio MCP Server instead of
// running the tests: argv[1] is a log that gets "start <pid> <pgid>" and
// "running" (a tools/call arrived, which it never answers). It exits on stdin EOF.
const fakeBackendEnv = "LAZY_MCP_MAIN_FAKE"

func runFakeBackend(logPath string) {
	logLine := func(s string) {
		if f, err := os.OpenFile(logPath, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o600); err == nil {
			_, _ = f.WriteString(s + "\n")
			_ = f.Close()
		}
	}
	logLine(fmt.Sprintf("start %d %d", os.Getpid(), syscall.Getpgrp()))
	out := json.NewEncoder(os.Stdout)
	sc := bufio.NewScanner(os.Stdin)
	for sc.Scan() {
		var m struct {
			ID     json.RawMessage `json:"id"`
			Method string          `json:"method"`
		}
		if json.Unmarshal(sc.Bytes(), &m) != nil || m.ID == nil {
			continue // a notification
		}
		var result any = map[string]any{}
		switch m.Method {
		case "initialize":
			result = map[string]any{
				"protocolVersion": "2025-06-18",
				"capabilities":    map[string]any{"tools": map[string]any{}},
				"serverInfo":      map[string]any{"name": "fake", "version": "0"},
			}
		case "tools/list":
			result = map[string]any{"tools": []any{}}
		case "tools/call":
			logLine("running")
			continue
		}
		_ = out.Encode(map[string]any{"jsonrpc": "2.0", "id": m.ID, "result": result})
	}
	if err := sc.Err(); err != nil {
		logLine("stdin: " + err.Error())
	}
}

// shutdownWindow mirrors main's shutdownTimeout.
const shutdownWindow = 5 * time.Second

// Proxy shutdown (issue #8): one window, not two in a row. With a Session's
// GET stream open and a call In flight, SIGTERM errors the call, ends the
// stream, stops the Backend and exits well inside it.
func TestSIGTERMWithAStreamAndACallInFlightExitsQuickly(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	pidlog := filepath.Join(dir, "backend.log")
	cfg, err := json.Marshal(map[string]any{"mcpServers": map[string]any{"s": map[string]any{
		"command": os.Args[0], "args": []string{pidlog}, "env": map[string]string{fakeBackendEnv: "1"},
	}}})
	if err != nil {
		t.Fatal(err)
	}
	r := start(t, "", writeConfig(t, string(cfg)))
	client := &http.Client{}
	post := func(sid, body string) (*http.Response, error) {
		req, err := http.NewRequest(http.MethodPost, r.url("/servers/s/mcp"), strings.NewReader(body))
		if err != nil {
			return nil, err
		}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Accept", "application/json, text/event-stream")
		if sid != "" {
			req.Header.Set("Mcp-Session-Id", sid)
		}
		return client.Do(req)
	}

	resp, err := post("", `{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-06-18","capabilities":{},"clientInfo":{"name":"t","version":"0"}}}`)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
	sid := resp.Header.Get("Mcp-Session-Id")
	if sid == "" {
		t.Fatalf("initialize gave no Session; status %d", resp.StatusCode)
	}

	streamEnded := make(chan struct{})
	go func() { // the Session's GET stream
		defer close(streamEnded)
		req, _ := http.NewRequest(http.MethodGet, r.url("/servers/s/mcp"), nil)
		req.Header.Set("Accept", "text/event-stream")
		req.Header.Set("Mcp-Session-Id", sid)
		if resp, err := client.Do(req); err == nil {
			_, _ = io.Copy(io.Discard, resp.Body)
			resp.Body.Close()
		}
	}()
	called := make(chan string, 1)
	go func() {
		resp, err := post(sid, `{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"hang","arguments":{}}}`)
		if err != nil {
			called <- "transport error: " + err.Error()
			return
		}
		defer resp.Body.Close()
		body, _ := io.ReadAll(resp.Body)
		called <- string(body)
	}()

	var pgid int
	deadline := time.Now().Add(10 * time.Second)
	for {
		data, _ := os.ReadFile(pidlog)
		log := string(data)
		if strings.Contains(log, "running") {
			if _, err := fmt.Sscanf(log, "start %d %d", new(int), &pgid); err != nil {
				t.Fatalf("pid log %q: %v", log, err)
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("the call never reached the Backend; pid log %q", log)
		}
		time.Sleep(10 * time.Millisecond)
	}
	for { // the GET stream is open once /status counts it
		resp, err := http.Get(r.url("/status"))
		if err != nil {
			t.Fatal(err)
		}
		var st struct {
			Active int `json:"active_sse_connections"`
		}
		err = json.NewDecoder(resp.Body).Decode(&st)
		resp.Body.Close()
		if err != nil {
			t.Fatal(err)
		}
		if st.Active >= 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the GET stream never opened")
		}
		time.Sleep(10 * time.Millisecond)
	}

	began := time.Now()
	if err := r.cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-r.done:
		if err != nil {
			t.Errorf("SIGTERM exit: %v\nstderr:\n%s", err, r.stderr.String())
		}
	case <-time.After(2 * shutdownWindow):
		t.Fatalf("did not exit within two shutdown windows; stderr:\n%s", r.stderr.String())
	}
	t.Logf("SIGTERM to exit: %v", time.Since(began))
	if took, limit := time.Since(began), shutdownWindow-2*time.Second; took > limit {
		t.Errorf("SIGTERM to exit took %v, want under %v (one window, not two in a row)", took, limit)
	}

	select {
	case body := <-called:
		if !strings.Contains(body, "-32603") || !strings.Contains(body, "proxy is shutting down") {
			t.Errorf("the In flight call got %q, want a -32603 saying the proxy is shutting down", body)
		}
	case <-time.After(5 * time.Second):
		t.Error("the In flight call never ended")
	}
	<-streamEnded
	for time.Now().Before(deadline.Add(10 * time.Second)) {
		if syscall.Kill(-pgid, 0) == syscall.ESRCH {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("the Backend's process group %d outlived the proxy", pgid)
}

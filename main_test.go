package main_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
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

	for _, level := range []string{"DEBUG", "Info", "WARN", "error"} {
		r := start(t, level, cfg)
		r.stop(t)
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

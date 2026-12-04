package proxy_test

import (
	"context"
	"os"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/JoeKarow/lazy-mcp-proxy/internal/proxy"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

const reapIdle = "300ms"

func withStopWait(d time.Duration) func(*proxy.Options) {
	return func(o *proxy.Options) { o.StopWait = d }
}

func alive(pid int) bool { return syscall.Kill(pid, 0) == nil }

func waitStarts(t *testing.T, h *harness, name string, n int) []pidEntry {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if s := h.Starts(name); len(s) >= n {
			return s
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("fewer than %d starts of %s", n, name)
	return nil
}

func TestIdleReapKillsTheWholeProcessGroup(t *testing.T) {
	h := startProxy(t, map[string]fakeSpec{"s": {Args: []string{"--spawn-child"}, Idle: reapIdle}})
	cs := h.Connect("s")
	callText(t, cs, "echo", map[string]any{"text": "hi"})
	start := waitStarts(t, h, "s", 1)[0]
	child := childPid(t, h.pidLogPath("s"))
	if !alive(child) {
		t.Fatal("grandchild is not running before the Reap")
	}
	waitGone(t, start.Pgid, 10*time.Second) // kill(-pgid, 0) == ESRCH
	if alive(child) {
		t.Fatal("grandchild survived the Reap")
	}
}

func childPid(t *testing.T, pidlog string) int {
	t.Helper()
	data, err := os.ReadFile(pidlog)
	if err != nil {
		t.Fatal(err)
	}
	for _, line := range strings.Split(string(data), "\n") {
		if f := strings.Fields(line); len(f) == 2 && f[0] == "child" {
			return atoi(t, f[1])
		}
	}
	t.Fatal("no child line in pid log")
	return 0
}

func TestReapSIGKILLsAProcessThatIgnoresSIGTERM(t *testing.T) {
	const stopWait = 700 * time.Millisecond
	h := startProxy(t, map[string]fakeSpec{"s": {Args: []string{"--ignore-sigterm"}, Idle: reapIdle}}, withStopWait(stopWait))
	cs := h.Connect("s")
	callText(t, cs, "echo", map[string]any{"text": "hi"})
	start := waitStarts(t, h, "s", 1)[0]
	// Alive well into the stop wait: it ignores SIGTERM and stdin EOF.
	deadline := time.Now().Add(10 * time.Second)
	for !strings.Contains(h.Logs.String(), "backend reaped") {
		if time.Now().After(deadline) {
			t.Fatal("no Reap")
		}
		time.Sleep(5 * time.Millisecond)
	}
	reaped := time.Now()
	time.Sleep(stopWait / 3)
	if syscall.Kill(-start.Pgid, 0) != nil {
		t.Fatal("process group gone before the stop wait elapsed")
	}
	waitGone(t, start.Pgid, 10*time.Second)
	// The Reap log line comes just before the stop starts; allow for the poll.
	if took := time.Since(reaped); took < stopWait-150*time.Millisecond {
		t.Fatalf("group gone after %v, before the %v stop wait", took, stopWait)
	}
}

func TestCallAfterAReapStartsANewBackend(t *testing.T) {
	h := startProxy(t, map[string]fakeSpec{"s": {Idle: reapIdle}})
	cs := h.Connect("s")
	if got := callText(t, cs, "count", nil); got != "1" {
		t.Fatalf("first count = %q", got)
	}
	first := waitStarts(t, h, "s", 1)[0]
	waitGone(t, first.Pgid, 10*time.Second)

	// The Session outlives the Reap; the next call needs a Backend again.
	if got := callText(t, cs, "count", nil); got != "1" {
		t.Fatalf("count after the Reap = %q, want 1 from a fresh process", got)
	}
	starts := h.Starts("s")
	if len(starts) != 2 || starts[1].Pid == first.Pid {
		t.Fatalf("starts = %+v, want a second, different process", starts)
	}
}

func TestLongCallKeepsTheBackendPastTheIdleTime(t *testing.T) {
	h := startProxy(t, map[string]fakeSpec{"s": {Idle: reapIdle}})
	cs := h.Connect("s")
	done := make(chan string, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		res, err := cs.CallTool(ctx, &mcp.CallToolParams{Name: "sleep", Arguments: map[string]any{"ms": 1200}})
		if err != nil {
			done <- err.Error()
			return
		}
		done <- res.Content[0].(*mcp.TextContent).Text
	}()
	first := waitStarts(t, h, "s", 1)[0]
	time.Sleep(900 * time.Millisecond) // 3x the idle time, call still running
	if syscall.Kill(-first.Pgid, 0) != nil {
		t.Fatal("Backend was reaped under an In flight call")
	}
	if got := <-done; got != "slept" {
		t.Fatalf("sleep call = %q", got)
	}
	waitGone(t, first.Pgid, 10*time.Second) // and it is reaped once idle
	if n := len(h.Starts("s")); n != 1 {
		t.Fatalf("%d starts, want 1", n)
	}
}

func TestRequestRacingAReapGetsOneFreshStartAndNeverTwoBackends(t *testing.T) {
	// The old process ignores SIGTERM, so the stopping window is the whole
	// stop wait; the request arrives inside it.
	h := startProxy(t, map[string]fakeSpec{"s": {Args: []string{"--ignore-sigterm"}, Idle: reapIdle}}, withStopWait(800*time.Millisecond))
	cs := h.Connect("s")
	callText(t, cs, "echo", map[string]any{"text": "hi"})
	first := waitStarts(t, h, "s", 1)[0]
	deadline := time.Now().Add(10 * time.Second)
	for !strings.Contains(h.Logs.String(), "backend reaped") {
		if time.Now().After(deadline) {
			t.Fatal("no Reap")
		}
		time.Sleep(5 * time.Millisecond)
	}
	if syscall.Kill(-first.Pgid, 0) != nil {
		t.Fatal("old group already gone: the request would not race the Reap")
	}
	callText(t, cs, "echo", map[string]any{"text": "again"}) // waits for the old group, then Starts
	if syscall.Kill(-first.Pgid, 0) != syscall.ESRCH {
		t.Fatal("a second Backend is running while the old process group still exists")
	}
	if n := len(h.Starts("s")); n != 2 {
		t.Fatalf("%d starts, want exactly 2", n)
	}
}

func TestProxyCloseStopsEveryBackendGroup(t *testing.T) {
	h := startProxy(t, map[string]fakeSpec{
		"a": {Args: []string{"--spawn-child"}},
		"b": {Args: []string{"--ignore-sigterm"}},
	}, withStopWait(300*time.Millisecond))
	callText(t, h.Connect("a"), "echo", map[string]any{"text": "x"})
	callText(t, h.Connect("b"), "echo", map[string]any{"text": "x"})
	a, b := waitStarts(t, h, "a", 1)[0], waitStarts(t, h, "b", 1)[0]
	h.Proxy.Close()
	for _, e := range []pidEntry{a, b} {
		if err := syscall.Kill(-e.Pgid, 0); err != syscall.ESRCH {
			t.Errorf("group %d after Close: %v, want ESRCH", e.Pgid, err)
		}
	}
}

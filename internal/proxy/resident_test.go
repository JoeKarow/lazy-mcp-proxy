package proxy_test

import (
	"context"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/JoeKarow/lazy-mcp-proxy/internal/proxy"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

func withBackoff(base, ceiling time.Duration) func(*proxy.Options) {
	return func(o *proxy.Options) { o.BackoffBase, o.BackoffMax = base, ceiling }
}

// A Resident Server is running right after boot with no client request, and
// stays up past the idle time that Reaps its lazy sibling.
func TestResidentStartsAtBootAndIsNeverReaped(t *testing.T) {
	t.Parallel()
	h := startProxy(t, map[string]fakeSpec{
		"res":  {Resident: true, Idle: reapIdle},
		"lazy": {Idle: reapIdle},
	})
	res := waitStarts(t, h, "res", 1)[0] // nobody has connected
	if n := len(h.Starts("lazy")); n != 0 {
		t.Fatalf("lazy sibling started at boot: %d starts", n)
	}
	callText(t, h.Connect("lazy"), "echo", map[string]any{"text": "hi"})
	waitGone(t, waitStarts(t, h, "lazy", 1)[0].Pgid, 10*time.Second)
	time.Sleep(2 * 300 * time.Millisecond) // proving it is not Reaped
	if syscall.Kill(-res.Pgid, 0) != nil {
		t.Fatal("Resident Backend was Reaped")
	}
	if n := len(h.Starts("res")); n != 1 {
		t.Fatalf("Resident Starts = %d, want 1", n)
	}
	// A request is served by the Backend already running.
	if got := callText(t, h.Connect("res"), "count", nil); got != "1" {
		t.Fatalf("count = %q, want 1 from the boot process", got)
	}
}

// A crashed Resident comes back on its own, no sooner than the gate.
func TestResidentRestartsAfterCrashNotBeforeTheGate(t *testing.T) {
	t.Parallel()
	const base = 400 * time.Millisecond
	h := startProxy(t, map[string]fakeSpec{"res": {Resident: true}}, withBackoff(base, base))
	first := waitStarts(t, h, "res", 1)[0]
	cs := h.Connect("res")
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	crashed := time.Now()
	_, _ = cs.CallTool(ctx, &mcp.CallToolParams{Name: "crash"}) // the error is the point
	waitGone(t, first.Pgid, 10*time.Second)
	second := waitStarts(t, h, "res", 2)[1]
	if took := time.Since(crashed); took < base {
		t.Fatalf("restarted %v after the crash, before the %v gate", took, base)
	}
	if second.Pid == first.Pid || syscall.Kill(second.Pid, 0) != nil {
		t.Fatalf("second Start %+v is not a new running process", second)
	}
}

// A Resident whose Start keeps failing retries on 1x, 2x, 4x ... capped, and
// never faster.
func TestResidentFailStartRetriesOnTheGrowingGate(t *testing.T) {
	t.Parallel()
	const base = 200 * time.Millisecond
	began := time.Now()
	h := startProxy(t, map[string]fakeSpec{"res": {Resident: true, Args: []string{"--fail-start"}}},
		withBackoff(base, 2*base))
	eventually(t, "three failed Starts", func() bool {
		return strings.Count(h.Logs.String(), "backend start failed") >= 3
	})
	elapsed := time.Since(began)
	// Failures at 0, >= base, >= base+2*base: the third cannot come sooner.
	if elapsed < 3*base {
		t.Fatalf("third failed Start after %v, want at least %v", elapsed, 3*base)
	}
	var delays []string
	for _, line := range strings.Split(h.Logs.String(), "\n") {
		if strings.Contains(line, "backend start failed") {
			_, after, _ := strings.Cut(line, "retry_in=")
			delays = append(delays, strings.Fields(after)[0])
		}
	}
	if got := strings.Join(delays[:3], " "); got != "200ms 400ms 400ms" {
		t.Fatalf("retry delays = %s, want 200ms 400ms 400ms", got)
	}
}

// Close ends the restart loop with the Backends: nothing starts after it.
func TestResidentRestartLoopEndsWithClose(t *testing.T) {
	t.Parallel()
	h := startProxy(t, map[string]fakeSpec{"res": {Resident: true}}, withBackoff(200*time.Millisecond, 200*time.Millisecond))
	first := waitStarts(t, h, "res", 1)[0]
	h.Proxy.Close()
	waitGone(t, first.Pgid, 10*time.Second)
	time.Sleep(500 * time.Millisecond) // proving nothing restarts it
	if n := len(h.Starts("res")); n != 1 {
		t.Fatalf("%d Starts after Close, want 1", n)
	}
}

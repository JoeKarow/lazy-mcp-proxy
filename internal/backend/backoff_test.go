package backend

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/JoeKarow/lazy-mcp-proxy/internal/config"
)

func newGateBackend(t *testing.T, env *fakeEnv, base, ceiling time.Duration) *Backend {
	b := New(Options{
		Server:      &config.Server{Name: "s", Idle: testIdle, StartTimeout: 30 * time.Second},
		BackoffBase: base,
		BackoffMax:  ceiling,
	})
	b.launchFn = env.launch
	t.Cleanup(b.Stop)
	return b
}

func startErr(t *testing.T, err error) *StartError {
	t.Helper()
	var se *StartError
	if !errors.As(err, &se) {
		t.Fatalf("error = %v, want a *StartError", err)
	}
	return se
}

// N callers that need a stopped Backend share one Start, and State reports
// starting while it runs instead of blocking behind it.
func TestConcurrentCallersShareOneStart(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		env := &fakeEnv{launchDelay: 2 * time.Second}
		b := newTestBackend(t, env)
		var wg sync.WaitGroup
		var failed atomic.Int32
		for range 8 {
			wg.Go(func() {
				release, err := b.Acquire(context.Background())
				if err != nil {
					failed.Add(1)
					return
				}
				release()
			})
		}
		synctest.Wait()
		if got := b.State(); got != StateStarting {
			t.Fatalf("State during a Start = %v, want starting", got)
		}
		wg.Wait()
		if failed.Load() != 0 || env.launches.Load() != 1 {
			t.Fatalf("failed %d, launches %d; want 0, 1", failed.Load(), env.launches.Load())
		}
		if got := b.State(); got != StateRunning {
			t.Fatalf("State = %v, want running", got)
		}
	})
}

// A waiter that gives up does not cancel the Start the others share.
func TestWaiterCancelDoesNotCancelSharedStart(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		env := &fakeEnv{launchDelay: 2 * time.Second}
		b := newTestBackend(t, env)
		ctx, cancel := context.WithCancel(context.Background())
		var first, second error
		var wg sync.WaitGroup
		wg.Go(func() { first = b.Ensure(ctx) })
		synctest.Wait()
		wg.Go(func() { second = b.Ensure(context.Background()) })
		synctest.Wait()
		cancel()
		wg.Wait()
		if !errors.Is(first, context.Canceled) {
			t.Errorf("cancelled waiter got %v, want context.Canceled", first)
		}
		if second != nil || env.launches.Load() != 1 || b.State() != StateRunning {
			t.Errorf("second = %v, launches %d, state %v; want nil, 1, running", second, env.launches.Load(), b.State())
		}
	})
}

// Concurrent callers of a failing Start all get the one failure.
func TestSharedStartFailureReachesEveryWaiter(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		env := &fakeEnv{launchDelay: time.Second}
		env.failLaunch.Store(true)
		b := newGateBackend(t, env, time.Second, time.Minute)
		errs := make([]error, 4)
		var wg sync.WaitGroup
		for i := range errs {
			wg.Go(func() { errs[i] = b.Ensure(context.Background()) })
		}
		wg.Wait()
		for _, err := range errs {
			if startErr(t, err).Code != CodeStartFailed {
				t.Errorf("error = %v, want -32010", err)
			}
		}
		if env.launches.Load() != 1 {
			t.Errorf("launches = %d, want 1", env.launches.Load())
		}
	})
}

// The gate: 1s, 2s, 4s, capped at max. Inside a window nothing launches and the
// error carries the last reason; the first call after it retries.
func TestBackoffGateDoublesAndCaps(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		env := &fakeEnv{}
		env.failLaunch.Store(true)
		b := newGateBackend(t, env, time.Second, 4*time.Second)
		ctx := context.Background()

		first := startErr(t, b.Ensure(ctx))
		if b.State() != StateBackoff {
			t.Fatalf("State after a failed Start = %v, want backoff", b.State())
		}
		for i, window := range []time.Duration{time.Second, 2 * time.Second, 4 * time.Second, 4 * time.Second} {
			want := int32(i + 1)
			if env.launches.Load() != want {
				t.Fatalf("window %d: launches = %d, want %d", i, env.launches.Load(), want)
			}
			st := b.Status()
			if got := time.Until(st.RetryAt); got != window {
				t.Fatalf("window %d: RetryAt in %v, want %v", i, got, window)
			}
			time.Sleep(window - time.Millisecond)
			err := startErr(t, b.Ensure(ctx))
			if err.Code != CodeStartFailed || env.launches.Load() != want {
				t.Fatalf("window %d: inside the window got %v with %d launches", i, err, env.launches.Load())
			}
			if st.LastError != first.Reason || !strings.Contains(err.Reason, first.Reason) {
				t.Fatalf("window %d: reason %q / status %q, want the last failure %q", i, err.Reason, st.LastError, first.Reason)
			}
			time.Sleep(time.Millisecond)
			if b.State() != StateStopped {
				t.Fatalf("window %d: State after the gate closes = %v, want stopped", i, b.State())
			}
			startErr(t, b.Ensure(ctx)) // the retry, which fails again
		}
	})
}

// A successful Start resets the gate: the next failure waits the base again.
func TestSuccessResetsBackoff(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		env := &fakeEnv{}
		env.failLaunch.Store(true)
		b := newGateBackend(t, env, time.Second, time.Minute)
		ctx := context.Background()
		startErr(t, b.Ensure(ctx))
		time.Sleep(time.Second)
		startErr(t, b.Ensure(ctx)) // second failure: gate is now 2s
		time.Sleep(2 * time.Second)
		env.failLaunch.Store(false)
		if err := b.Ensure(ctx); err != nil {
			t.Fatalf("retry after the gate: %v", err)
		}
		if st := b.Status(); st.State != StateRunning || st.LastError != "" || !st.RetryAt.IsZero() {
			t.Fatalf("status after success = %+v, want running with no error", st)
		}
		env.last.Load().end() // crash
		synctest.Wait()
		env.failLaunch.Store(true)
		startErr(t, b.Ensure(ctx))
		if got := time.Until(b.Status().RetryAt); got != time.Second {
			t.Fatalf("gate after a reset = %v, want 1s", got)
		}
	})
}

// A crash during a Start (the process dies before initialize completes) and a
// Start timeout both count as failed Starts.
func TestCrashAndTimeoutDuringStartOpenTheGate(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		env := &fakeEnv{}
		env.dieOnInit.Store(true)
		b := newGateBackend(t, env, time.Second, time.Minute)
		ctx := context.Background()
		if startErr(t, b.Ensure(ctx)).Code != CodeStartFailed || b.State() != StateBackoff {
			t.Fatalf("crash during Start: state %v", b.State())
		}
		time.Sleep(time.Second)
		env.dieOnInit.Store(false)
		env.mute.Store(true)
		if startErr(t, b.Ensure(ctx)).Code != CodeStartTimeout {
			t.Fatal("want -32011 for a mute Backend")
		}
		// Inside the gate even a timeout is reported as -32010.
		if err := startErr(t, b.Ensure(ctx)); err.Code != CodeStartFailed {
			t.Fatalf("inside the gate: code %d, want -32010", err.Code)
		}
		if env.launches.Load() != 2 {
			t.Fatalf("launches = %d, want 2", env.launches.Load())
		}
	})
}

// A running Backend that exits goes to stopped with no gate and no retry; it
// starts again only for the next request, and a lazy Backend never restarts
// while idle.
func TestCrashGoesToStoppedAndDoesNotRestartWhileIdle(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		env := &fakeEnv{}
		var exits atomic.Int32
		b := New(Options{
			Server: &config.Server{Name: "s", Idle: testIdle, StartTimeout: 30 * time.Second},
			OnExit: func(error) { exits.Add(1) },
		})
		b.launchFn = env.launch
		t.Cleanup(b.Stop)
		ctx := context.Background()
		if err := b.Ensure(ctx); err != nil {
			t.Fatal(err)
		}
		env.last.Load().end()
		synctest.Wait()
		if b.State() != StateStopped || exits.Load() != 1 {
			t.Fatalf("after a crash: state %v, exits %d; want stopped, 1", b.State(), exits.Load())
		}
		time.Sleep(time.Hour)
		if env.launches.Load() != 1 {
			t.Fatalf("launches while idle = %d, want 1", env.launches.Load())
		}
		if err := b.Ensure(ctx); err != nil || env.launches.Load() != 2 {
			t.Fatalf("next request: err %v, launches %d; want nil, 2", err, env.launches.Load())
		}
	})
}

// Stop during a Start waits for it and leaves nothing running.
func TestStopDuringStartLeavesNothingRunning(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		env := &fakeEnv{launchDelay: 2 * time.Second}
		b := newTestBackend(t, env)
		var err error
		var wg sync.WaitGroup
		wg.Go(func() { err = b.Ensure(context.Background()) })
		synctest.Wait()
		b.Stop()
		wg.Wait()
		if err == nil || env.live.Load() != 0 {
			t.Fatalf("Ensure = %v, live %d; want an error and no live process", err, env.live.Load())
		}
	})
}

// A crash's OnExit cleanup finishes before a request can Start the next
// process, so it can only ever touch the dead process's calls.
func TestOnExitRunsBeforeANewStartCanBegin(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		env := &fakeEnv{}
		exitGate := make(chan struct{})
		b := New(Options{
			Server: &config.Server{Name: "s", Idle: testIdle, StartTimeout: 30 * time.Second},
			OnExit: func(error) { <-exitGate },
		})
		b.launchFn = env.launch
		t.Cleanup(b.Stop)
		if err := b.Ensure(context.Background()); err != nil {
			t.Fatal(err)
		}
		env.last.Load().end() // crash; OnExit now blocks
		synctest.Wait()
		var err error
		var wg sync.WaitGroup
		wg.Go(func() { err = b.Ensure(context.Background()) })
		synctest.Wait()
		if n := env.launches.Load(); n != 1 {
			t.Fatalf("launches while OnExit runs = %d, want 1", n)
		}
		close(exitGate)
		wg.Wait()
		if err != nil || env.launches.Load() != 2 {
			t.Fatalf("after OnExit: err %v, launches %d; want nil, 2", err, env.launches.Load())
		}
	})
}

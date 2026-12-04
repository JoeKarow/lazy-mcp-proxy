package backend

import (
	"testing"
	"testing/synctest"
	"time"
)

// A Resident Backend starts with no request and is never Reaped, whatever
// idle time the Server carries.
func TestResidentStartsAtOnceAndIsNeverReaped(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		env := &fakeEnv{}
		b := newTestBackend(t, env, withBackoff(time.Second, time.Minute), asResident)
		b.Run()
		synctest.Wait()
		if b.State() != StateRunning || env.launches.Load() != 1 {
			t.Fatalf("after Run: state %v, launches %d; want running, 1", b.State(), env.launches.Load())
		}
		time.Sleep(100 * testIdle)
		synctest.Wait()
		if b.State() != StateRunning || env.stops.Load() != 0 {
			t.Fatalf("past the idle time: state %v, stops %d; want running, 0", b.State(), env.stops.Load())
		}
	})
}

// Run does nothing for a lazy Server: its Backend waits for a request.
func TestRunLeavesALazyBackendStopped(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		env := &fakeEnv{}
		b := newTestBackend(t, env)
		b.Run()
		synctest.Wait()
		if b.State() != StateStopped || env.launches.Load() != 0 {
			t.Fatalf("after Run: state %v, launches %d; want stopped, 0", b.State(), env.launches.Load())
		}
	})
}

// A crash brings the Resident back on the gate, not before it.
func TestResidentRestartsAfterCrashOnTheGate(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		env := &fakeEnv{}
		b := newTestBackend(t, env, withBackoff(5*time.Second, time.Minute), asResident)
		b.Run()
		synctest.Wait()
		env.last.Load().end() // crash
		synctest.Wait()
		if got := b.State(); got != StateBackoff {
			t.Fatalf("right after the crash: state %v, want backoff", got)
		}
		time.Sleep(5*time.Second - time.Millisecond)
		synctest.Wait()
		if env.launches.Load() != 1 {
			t.Fatalf("launches before the gate closes = %d, want 1", env.launches.Load())
		}
		time.Sleep(time.Millisecond)
		synctest.Wait()
		if env.launches.Load() != 2 || b.State() != StateRunning {
			t.Fatalf("after the gate: launches %d, state %v; want 2, running", env.launches.Load(), b.State())
		}
	})
}

// A Resident whose Start fails retries on 1s, 2s, 4s ... and never faster.
func TestResidentRetriesFailedStartOnGrowingGate(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		env := &fakeEnv{}
		env.failLaunch.Store(true)
		b := newTestBackend(t, env, withBackoff(time.Second, 4*time.Second), asResident)
		b.Run()
		synctest.Wait()
		for i, gate := range []time.Duration{time.Second, 2 * time.Second, 4 * time.Second, 4 * time.Second} {
			want := int32(i + 1)
			if env.launches.Load() != want {
				t.Fatalf("gate %d: launches = %d, want %d", i, env.launches.Load(), want)
			}
			time.Sleep(gate - time.Millisecond)
			synctest.Wait()
			if env.launches.Load() != want {
				t.Fatalf("gate %d: retried %v early", i, time.Millisecond)
			}
			time.Sleep(time.Millisecond)
			synctest.Wait()
		}
		env.failLaunch.Store(false)
		time.Sleep(4 * time.Second)
		synctest.Wait()
		if b.State() != StateRunning {
			t.Fatalf("after the fault clears: state %v, want running", b.State())
		}
	})
}

// Stop ends the restart loop: nothing is launched after it, even mid-gate.
func TestResidentLoopEndsWithStop(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		env := &fakeEnv{}
		env.failLaunch.Store(true)
		b := newTestBackend(t, env, withBackoff(time.Second, time.Minute), asResident)
		b.Run()
		synctest.Wait()
		b.Stop() // waits for the loop; synctest fails the test if it leaks
		n := env.launches.Load()
		time.Sleep(time.Hour)
		if env.launches.Load() != n {
			t.Fatalf("launches after Stop: %d, want %d", env.launches.Load(), n)
		}
	})
}

// A Resident that starts cleanly and dies at once restarts on a growing gate,
// not on the base gate every time; one that stayed up for the max gate starts
// over from the base.
func TestResidentCrashLoopBacksOff(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		env := &fakeEnv{}
		b := newTestBackend(t, env, withBackoff(time.Second, 8*time.Second), asResident)
		b.Run()
		synctest.Wait()
		for i, gate := range []time.Duration{time.Second, 2 * time.Second, 4 * time.Second, 8 * time.Second, 8 * time.Second} {
			env.last.Load().end() // crash right after a clean Start
			synctest.Wait()
			want := env.launches.Load() + 1
			time.Sleep(gate - time.Millisecond)
			synctest.Wait()
			if env.launches.Load() == want {
				t.Fatalf("crash %d: restarted before the %v gate", i, gate)
			}
			time.Sleep(time.Millisecond)
			synctest.Wait()
			if env.launches.Load() != want {
				t.Fatalf("crash %d: launches = %d after the %v gate, want %d", i, env.launches.Load(), gate, want)
			}
		}
		// Stable for the max gate: the next crash is back on the base gate.
		time.Sleep(8 * time.Second)
		env.last.Load().end()
		synctest.Wait()
		want := env.launches.Load() + 1
		time.Sleep(time.Second)
		synctest.Wait()
		if env.launches.Load() != want {
			t.Fatalf("crash after a stable run: launches = %d, want %d on the base gate", env.launches.Load(), want)
		}
	})
}

package backend

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/JoeKarow/lazy-mcp-proxy/internal/config"
	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
)

// fakeProc is a process with no OS behind it: it answers the handshake and
// counts how many are alive at once.
type fakeProc struct {
	env  *fakeEnv
	out  chan jsonrpc.Message
	dead chan struct{}
	once sync.Once
}

type fakeEnv struct {
	launches atomic.Int32
	live     atomic.Int32
	maxLive  atomic.Int32
	stops    atomic.Int32
	// stopGate, when non-nil, holds every graceful stop until it is closed.
	stopGate chan struct{}
	// launchDelay is how long a launch takes (fake time inside a bubble).
	launchDelay time.Duration
	// failLaunch makes launch return an error; dieOnInit makes a process end
	// when it is sent initialize; mute makes it never answer.
	failLaunch, dieOnInit, mute atomic.Bool
	last                        atomic.Pointer[fakeProc]
}

func (e *fakeEnv) launch() (process, error) {
	e.launches.Add(1)
	if e.launchDelay > 0 {
		time.Sleep(e.launchDelay)
	}
	if e.failLaunch.Load() {
		return nil, errors.New("exec: no such file")
	}
	n := e.live.Add(1)
	for {
		m := e.maxLive.Load()
		if n <= m || e.maxLive.CompareAndSwap(m, n) {
			break
		}
	}
	p := &fakeProc{env: e, out: make(chan jsonrpc.Message, 4), dead: make(chan struct{})}
	e.last.Store(p)
	return p, nil
}

func (p *fakeProc) Write(_ context.Context, msg jsonrpc.Message) error {
	if req, ok := msg.(*jsonrpc.Request); ok && req.Method == "initialize" {
		if p.env.dieOnInit.Load() {
			p.end()
			return nil
		}
		if p.env.mute.Load() {
			return nil
		}
		p.out <- &jsonrpc.Response{ID: req.ID, Result: []byte(`{"protocolVersion":"2025-06-18"}`)}
	}
	return nil
}

func (p *fakeProc) Read(ctx context.Context) (jsonrpc.Message, error) {
	select {
	case m := <-p.out:
		return m, nil
	case <-p.dead:
		return nil, io.EOF
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (p *fakeProc) end() {
	p.once.Do(func() {
		close(p.dead)
		p.env.live.Add(-1)
	})
}

func (p *fakeProc) stop(time.Duration) {
	p.env.stops.Add(1)
	if g := p.env.stopGate; g != nil {
		<-g
	}
	p.end()
}
func (p *fakeProc) kill()             { p.end() }
func (p *fakeProc) pid() int          { return 1 }
func (p *fakeProc) Close() error      { p.end(); return nil }
func (p *fakeProc) SessionID() string { return "" }

const testIdle = 10 * time.Second

func withBackoff(base, ceiling time.Duration) func(*Options) {
	return func(o *Options) { o.BackoffBase, o.BackoffMax = base, ceiling }
}

func asResident(o *Options) { o.Server.Lazy = false }

func withOnStart(fn func(context.Context, json.RawMessage, func()) error) func(*Options) {
	return func(o *Options) {
		o.OnStart = func(ctx context.Context, r json.RawMessage, release func()) error { return fn(ctx, r, release) }
	}
}

// dieInOnStart is an OnStart that waits for proceed, then ends the process the
// way a crash does and returns only once the read loop has seen it.
func dieInOnStart(env *fakeEnv, proceed <-chan struct{}) func(context.Context, json.RawMessage, func()) error {
	return func(_ context.Context, _ json.RawMessage, release func()) error {
		defer release()
		<-proceed
		env.last.Load().end()
		synctest.Wait()
		return nil
	}
}

// newTestBackend is a Backend for Server "s" launched by env, with its
// Options adjusted by mutate.
func newTestBackend(t *testing.T, env *fakeEnv, mutate ...func(*Options)) *Backend {
	opts := Options{Server: &config.Server{Name: "s", Lazy: true, Idle: testIdle, StartTimeout: 30 * time.Second}}
	for _, m := range mutate {
		m(&opts)
	}
	b := New(opts)
	b.launchFn = env.launch
	t.Cleanup(func() { // inside the bubble: leaves no read loop behind
		if env.stopGate != nil {
			select {
			case <-env.stopGate:
			default:
				close(env.stopGate)
			}
		}
		b.Stop()
	})
	return b
}

// The Backend owns its defaults: a zero Options takes the gate and the stop
// wait itself, and a Resident Server is read off the Server.
func TestNewTakesItsOwnDefaults(t *testing.T) {
	b := newTestBackend(t, &fakeEnv{})
	if b.opts.BackoffBase != time.Second || b.opts.BackoffMax != time.Minute || b.opts.StopWait != 5*time.Second {
		t.Errorf("defaults = base %v max %v stop wait %v, want 1s 1m0s 5s", b.opts.BackoffBase, b.opts.BackoffMax, b.opts.StopWait)
	}
	b = newTestBackend(t, &fakeEnv{}, withBackoff(time.Millisecond, 2*time.Millisecond), func(o *Options) { o.StopWait = time.Second })
	if b.opts.BackoffBase != time.Millisecond || b.opts.BackoffMax != 2*time.Millisecond || b.opts.StopWait != time.Second {
		t.Errorf("overrides = base %v max %v stop wait %v", b.opts.BackoffBase, b.opts.BackoffMax, b.opts.StopWait)
	}
}

func TestReapsAfterIdleWithNothingInFlight(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		env := &fakeEnv{}
		b := newTestBackend(t, env)
		release, err := b.Acquire(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		release() // the idle time counts from here
		time.Sleep(testIdle - time.Second)
		if got := b.State(); got != StateRunning {
			t.Fatalf("before idle time: state %v, want running", got)
		}
		time.Sleep(time.Second)
		synctest.Wait()
		if got := b.State(); got != StateStopped || env.stops.Load() != 1 {
			t.Fatalf("after idle time: state %v, stops %d; want stopped, 1", got, env.stops.Load())
		}
	})
}

func TestHoldKeepsBackendAliveUntilReleased(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		env := &fakeEnv{}
		b := newTestBackend(t, env)
		release, err := b.Acquire(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		time.Sleep(10 * testIdle)
		synctest.Wait()
		if got := b.State(); got != StateRunning {
			t.Fatalf("held for 10x idle: state %v, want running", got)
		}
		release()
		release() // idempotent
		time.Sleep(testIdle - time.Second)
		if got := b.State(); got != StateRunning {
			t.Fatalf("idle time not yet elapsed since release: state %v", got)
		}
		time.Sleep(time.Second)
		synctest.Wait()
		if got := b.State(); got != StateStopped {
			t.Fatalf("state %v, want stopped", got)
		}
	})
}

func TestHoldTakenJustBeforeTheTimerDefersTheReap(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		env := &fakeEnv{}
		b := newTestBackend(t, env)
		release, _ := b.Acquire(t.Context())
		release()
		time.Sleep(testIdle - time.Millisecond)
		release = b.Hold() // the old timer must not reap under this hold
		time.Sleep(time.Second)
		synctest.Wait()
		if got := b.State(); got != StateRunning {
			t.Fatalf("state %v with a hold out, want running", got)
		}
		release()
	})
}

func TestStartNobodyHoldsStillGetsTheIdleTimer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		env := &fakeEnv{}
		b := newTestBackend(t, env)
		if err := b.ensure(t.Context()); err != nil {
			t.Fatal(err)
		}
		time.Sleep(testIdle)
		synctest.Wait()
		if got := b.State(); got != StateStopped {
			t.Fatalf("state %v, want stopped", got)
		}
	})
}

func TestAcquireAfterReapStartsAFreshBackend(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		env := &fakeEnv{}
		b := newTestBackend(t, env)
		release, _ := b.Acquire(t.Context())
		release()
		time.Sleep(testIdle)
		synctest.Wait()
		release, err := b.Acquire(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		release()
		if env.launches.Load() != 2 || b.State() != StateRunning {
			t.Fatalf("launches %d, state %v; want 2, running", env.launches.Load(), b.State())
		}
	})
}

func TestRequestDuringStoppingWaitsThenStartsOnceAndNeverOverlaps(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		env := &fakeEnv{stopGate: make(chan struct{})}
		b := newTestBackend(t, env)
		release, _ := b.Acquire(t.Context())
		release()
		time.Sleep(testIdle)
		synctest.Wait()
		if got := b.State(); got != StateStopping {
			t.Fatalf("state %v, want stopping (stop is gated)", got)
		}

		var wg sync.WaitGroup
		for range 3 {
			wg.Go(func() {
				rel, err := b.Acquire(t.Context())
				if err != nil {
					t.Error(err)
					return
				}
				rel()
			})
		}
		synctest.Wait()
		if env.launches.Load() != 1 {
			t.Fatalf("launched %d while the old Backend was stopping, want 1", env.launches.Load())
		}
		close(env.stopGate)
		wg.Wait()
		if env.launches.Load() != 2 || env.maxLive.Load() != 1 {
			t.Fatalf("launches %d, max live %d; want 2 and 1", env.launches.Load(), env.maxLive.Load())
		}
	})
}

func TestWaitingForStoppingHonoursContext(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		env := &fakeEnv{stopGate: make(chan struct{})}
		b := newTestBackend(t, env)
		release, _ := b.Acquire(t.Context())
		release()
		time.Sleep(testIdle)
		synctest.Wait()
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		if _, err := b.Acquire(ctx); err != context.DeadlineExceeded {
			t.Fatalf("Acquire = %v, want deadline exceeded", err)
		}
		close(env.stopGate)
	})
}

func TestStopEndsTheProcessAndRefusesNewStarts(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		env := &fakeEnv{}
		b := newTestBackend(t, env)
		if err := b.ensure(t.Context()); err != nil {
			t.Fatal(err)
		}
		b.Stop()
		if env.live.Load() != 0 || b.State() != StateStopped {
			t.Fatalf("live %d, state %v after Stop", env.live.Load(), b.State())
		}
		if err := b.ensure(t.Context()); err != errClosed {
			t.Fatalf("ensure after Stop = %v, want errClosed", err)
		}
	})
}

func TestCrashGoesToStoppedAndDoesNotRestartOnItsOwn(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		env := &fakeEnv{}
		exited := make(chan error, 1)
		b := newTestBackend(t, env)
		b.opts.OnExit = func(err error) { exited <- err }
		rel, _ := b.Acquire(t.Context())
		b.mu.Lock()
		p := b.run.(*fakeProc)
		b.mu.Unlock()
		p.end() // the process dies under a hold
		<-exited
		synctest.Wait() // OnExit runs before the read loop stores stopped
		if got := b.State(); got != StateStopped {
			t.Fatalf("state %v after crash, want stopped", got)
		}
		rel() // releasing a hold on a dead Backend arms nothing
		time.Sleep(10 * testIdle)
		synctest.Wait()
		if env.launches.Load() != 1 {
			t.Fatalf("launches %d, want 1: nothing restarts on its own", env.launches.Load())
		}
	})
}

// Package backend owns the process behind one Server: launching it over the
// go-sdk CommandTransport, Start (launch + initialize + initialized + the
// router's OnStart replay, all under one start timeout), Reap when idle,
// stderr logging and the id counter the router remaps onto (ADR 0001,
// ADR 0004, ADR 0006).
//
// Every caller that needs a running Backend goes through ensureLocked, the
// only place that launches one: concurrent callers share one Start, and a
// failed Start opens the backoff gate (ADR 0004).
package backend

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/exec"
	"runtime"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/JoeKarow/lazy-mcp-proxy/internal/config"
	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// Proxy error codes for a Start that did not produce a running Backend (ADR 0004).
const (
	CodeStartFailed  = -32010
	CodeStartTimeout = -32011
)

// ProtocolVersion is the protocol version the proxy offers every Backend.
const ProtocolVersion = "2025-06-18"

// defaultStopWait is how long a stopping Backend gets to exit after SIGTERM
// before its process group is SIGKILLed.
const defaultStopWait = 5 * time.Second

// stderrLineCap bounds one logged stderr line; the rest of a longer line is dropped.
const stderrLineCap = 64 * 1024

// errNotRunning is returned by Send when no Backend process is running.
var errNotRunning = errors.New("backend not running")

// errClosed is returned once Stop has been called: the proxy is shutting down.
var errClosed = errors.New("backend stopped for shutdown")

// StartError is a failed Start. Code is CodeStartFailed or CodeStartTimeout.
type StartError struct {
	Code   int
	Server string
	Reason string
}

func (e *StartError) Error() string {
	return fmt.Sprintf("server %q failed to start: %s", e.Server, e.Reason)
}

// Options configures New.
type Options struct {
	Server  *config.Server
	Logger  *slog.Logger // the Server's own: it already carries server=<name>
	Version string       // proxy version, sent as clientInfo.version

	// StopWait is how long a stopping Backend gets after SIGTERM before its
	// process group is SIGKILLed. Default 5s.
	StopWait time.Duration
	// BackoffBase and BackoffMax bound the failed-Start gate: base, 2x base,
	// 4x base ... capped at max. Defaults 1s and 60s.
	BackoffBase time.Duration
	BackoffMax  time.Duration
	// ParentEnv is the environment the Backend's safe set is taken from.
	// Default os.Environ().
	ParentEnv []string

	// OnMessage receives every message the Backend sends after Start:
	// responses, notifications and server-to-client requests. It runs on the
	// Backend's read loop, so it must not block.
	OnMessage func(jsonrpc.Message)
	// OnStart is called after the handshake of every Start, with the raw
	// initialize result and a hold on the Backend that the callee must
	// release. It is part of the Start (ADR 0004): ctx carries the Start's one
	// deadline, the Backend is still starting, so no caller is let through
	// until it returns, and it may Send (the router replays setLevel and
	// subscriptions from it). A non-nil error fails the Start: the Backend
	// calls release itself, kills the process group and opens the gate. It
	// runs without the lock and must stay short: anything slow belongs in its
	// own goroutine, like the router's Refresh.
	OnStart func(ctx context.Context, initResult json.RawMessage, release func()) error
	// OnExit is called once when a running Backend's process ends without
	// a Reap or Stop having been asked for it (a crash).
	OnExit func(error)
}

// State is where a Backend is in its lifecycle (ADR 0004). StateBackoff is
// stopped with the gate open: it is derived by Status, never stored.
type State int

const (
	StateStopped State = iota
	StateStarting
	StateRunning
	StateStopping
	StateBackoff
)

func (s State) String() string {
	switch s {
	case StateStopped:
		return "stopped"
	case StateStarting:
		return "starting"
	case StateRunning:
		return "running"
	case StateStopping:
		return "stopping"
	case StateBackoff:
		return "backoff"
	}
	return "unknown"
}

// process is one launched Backend process: a connection plus the means to end
// it and its process group.
type process interface {
	mcp.Connection
	// stop is the graceful end: close stdin and SIGTERM the group, wait up to
	// wait for the process to exit, then SIGKILL the group. It returns when
	// the group is gone.
	stop(wait time.Duration)
	// kill SIGKILLs the group at once.
	kill()
	pid() int
}

// Backend is the single process for a Server, started on demand and Reaped
// when nothing has been In flight for the Server's idle time.
//
// One mutex covers admission (ensure, Acquire, Hold) and Reap, so a request
// either gets the running process before a Reap begins or waits for the old
// process group to be gone and triggers a fresh Start. A Server never has two
// Backends. A Start runs in its own goroutine without the mutex: callers that
// arrive meanwhile wait for it (each on its own context, none able to cancel
// it) and share its outcome.
type Backend struct {
	opts   Options
	log    *slog.Logger
	nextID atomic.Int64

	// launchFn starts the process; tests replace it.
	launchFn func() (process, error)

	// Lock-free mirrors for Status; written under mu.
	stateA  atomic.Int32
	retryAt atomic.Int64 // unix nanos the gate closes; 0 when it is not open
	lastErr atomic.Pointer[string]
	pidA    atomic.Int64
	holdsA  atomic.Int64
	usedAt  atomic.Int64 // unix nanos a hold was last taken or released; 0 before

	mu         sync.Mutex // guards everything below; NOT held across a Start
	state      State
	starting   *startRun // set while state is StateStarting
	fails      int       // the gate's exponent: failed Starts, and for a Resident also crashes
	startedAt  time.Time // when the running process finished its Start
	lastReason string
	run        process     // set while running
	holds      int         // In flight items
	idleTimer  *time.Timer // armed while running with no holds
	idleGen    uint64      // invalidates a timer that already fired
	stopped    chan struct{}
	closed     bool

	// Resident loop (Run): crashed signals a crash to it, quit is
	// closed by Stop, residentDone closes when the loop has returned.
	crashed      chan struct{}
	quit         chan struct{}
	residentDone chan struct{}
}

// New returns a stopped Backend.
func New(opts Options) *Backend {
	b := &Backend{opts: opts, log: opts.Logger, quit: make(chan struct{})}
	b.launchFn = b.launch
	if b.log == nil {
		b.log = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	if b.opts.ParentEnv == nil {
		b.opts.ParentEnv = os.Environ()
	}
	if b.opts.StopWait == 0 {
		b.opts.StopWait = defaultStopWait
	}
	if b.opts.BackoffBase == 0 {
		b.opts.BackoffBase = time.Second
	}
	if b.opts.BackoffMax == 0 {
		b.opts.BackoffMax = time.Minute
	}
	return b
}

// NextID returns the next id in the Backend's own id space. The router sends
// every client request to the Backend under one of these.
func (b *Backend) NextID() jsonrpc.ID {
	id, _ := jsonrpc.MakeID(float64(b.nextID.Add(1)))
	return id
}

// Status is a lock-free snapshot of the lifecycle, for /status and for a
// Resident Server's auto-restart. While State is StateBackoff, LastError is
// the failed Start's reason and RetryAt is when the gate next closes; a
// Resident Server waits until RetryAt and then Starts again. Both are zero
// outside backoff.
//
// PID is the running process's pid, 0 unless State is StateRunning. InFlight is
// the number of holds out. LastUsed is when a hold was last taken or released
// (the Backend was last wanted, or last finished work), zero before the first.
type Status struct {
	State     State
	LastError string
	RetryAt   time.Time
	PID       int
	InFlight  int
	LastUsed  time.Time
}

// Status reports the lifecycle without taking the Backend's lock, so it
// answers while a Start is under way.
func (b *Backend) Status() Status {
	st := Status{State: State(b.stateA.Load()), InFlight: int(b.holdsA.Load())}
	if st.State == StateRunning {
		st.PID = int(b.pidA.Load())
	}
	if at := b.usedAt.Load(); at != 0 {
		st.LastUsed = time.Unix(0, at)
	}
	if at := b.retryAt.Load(); at != 0 {
		if t := time.Unix(0, at); time.Now().Before(t) {
			st.RetryAt = t
			if reason := b.lastErr.Load(); reason != nil {
				st.LastError = *reason
			}
			if st.State == StateStopped {
				st.State = StateBackoff
			}
		}
	}
	return st
}

// State reports the lifecycle state. It never waits for a Start.
func (b *Backend) State() State { return b.Status().State }

// setStateLocked changes the state and publishes it for Status.
func (b *Backend) setStateLocked(s State) {
	b.state = s
	b.stateA.Store(int32(s))
}

// ensure returns once a Backend process is running, starting one if needed.
// A failed Start is a *StartError. It takes no hold: use Acquire when work is
// about to be sent.
func (b *Backend) ensure(ctx context.Context) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.ensureLocked(ctx)
}

// Acquire is ensure plus a hold taken under the same lock, so a Reap cannot
// slip in between. Call release when the work is answered; it is idempotent.
func (b *Backend) Acquire(ctx context.Context) (release func(), err error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if err := b.ensureLocked(ctx); err != nil {
		return nil, err
	}
	return b.holdLocked(), nil
}

// Hold marks one item In flight until the returned release is called. While
// any hold is out the idle timer does not run; releasing the last one starts
// it. Release is idempotent.
func (b *Backend) Hold() (release func()) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.holdLocked()
}

func (b *Backend) holdLocked() func() {
	b.holds++
	b.holdsA.Store(int64(b.holds))
	b.usedAt.Store(time.Now().UnixNano())
	b.disarmLocked()
	var once sync.Once
	return func() {
		once.Do(func() {
			b.mu.Lock()
			defer b.mu.Unlock()
			b.holds--
			b.holdsA.Store(int64(b.holds))
			b.usedAt.Store(time.Now().UnixNano())
			if b.holds == 0 && b.state == StateRunning {
				b.armLocked()
			}
		})
	}
}

// startRun is one Start in progress, shared by every caller that needs it.
// err is set before done closes.
type startRun struct {
	done   chan struct{}
	cancel context.CancelFunc // ends the Start's ctx; Stop calls it
	err    error
}

// ensureLocked is the only launcher. b.mu is held on entry and on return, and
// released while waiting for a stopping process or a Start to finish.
func (b *Backend) ensureLocked(ctx context.Context) error {
	for {
		if b.closed {
			return errClosed
		}
		switch b.state {
		case StateRunning:
			return nil
		case StateStopping, StateStarting:
			var done <-chan struct{}
			var run *startRun
			if b.state == StateStopping {
				done = b.stopped
			} else {
				run, done = b.starting, b.starting.done
			}
			b.mu.Unlock()
			var err error
			select {
			case <-done:
			case <-ctx.Done():
				err = ctx.Err()
			}
			b.mu.Lock()
			if err != nil {
				return err
			}
			if run != nil && run.err != nil {
				return run.err // share the Start's failure rather than retry it
			}
		default: // stopped
			if err := b.gateErrLocked(); err != nil {
				return err
			}
			ctx, cancel := context.WithTimeout(context.Background(), b.opts.Server.StartTimeout)
			run := &startRun{done: make(chan struct{}), cancel: cancel}
			b.starting = run
			b.setStateLocked(StateStarting)
			go b.runStart(ctx, run)
		}
	}
}

// gateErrLocked is the -32010 for a request that arrives while the backoff
// gate is open: the last failure's reason, no process.
func (b *Backend) gateErrLocked() error {
	at := b.retryAt.Load()
	if at == 0 || !time.Now().Before(time.Unix(0, at)) {
		return nil
	}
	wait := time.Until(time.Unix(0, at)).Round(time.Millisecond)
	return &StartError{
		Code: CodeStartFailed, Server: b.opts.Server.Name,
		Reason: fmt.Sprintf("%s (backing off, next attempt in %s)", b.lastReason, wait),
	}
}

// runStart is the one Start, run off every caller's goroutine and context:
// launch, handshake and OnStart share one start timeout, not the request that
// asked for it. Stop cancels ctx, and a Start it cut short is errClosed, not
// a failed Start.
func (b *Backend) runStart(ctx context.Context, run *startRun) {
	defer run.cancel()
	p, result, err := b.start(ctx)
	b.mu.Lock()
	if b.closed {
		if err == nil {
			p.kill()
		}
		err = errClosed
	}
	if err != nil {
		b.starting = nil
		run.err = err
		b.setStateLocked(StateStopped)
		var warn func()
		var se *StartError
		if errors.As(err, &se) {
			warn = b.openGateLocked(se.Reason)
		}
		close(run.done)
		b.mu.Unlock()
		if warn != nil {
			warn()
		}
		return
	}
	b.startedAt = time.Now()
	b.run = p
	b.pidA.Store(int64(p.pid()))
	go b.readLoop(p)
	// The state stays starting while OnStart runs without the lock, so it can
	// send through the Backend (replay) while every caller still waits. The
	// gate is not reset yet: a process that dies in OnStart is a failed Start.
	var release func()
	var onStartErr error
	if b.opts.OnStart != nil {
		release = b.holdLocked()
	}
	b.mu.Unlock()
	if b.opts.OnStart != nil {
		if onStartErr = b.opts.OnStart(ctx, result, release); onStartErr != nil {
			release()
		}
	}
	b.mu.Lock()
	b.starting = nil
	var warn func() // the failed-Start warning, logged once the lock is released
	switch {
	case b.run != p:
		// The process died during OnStart. readLoop saw b.starting set, so it
		// owns the cleanup and opens the gate; the state is already stopping
		// and becomes stopped only once the gate is open. Waiters take run.err
		// and never reach the launch in ensureLocked.
		run.err = &StartError{Code: CodeStartFailed, Server: b.opts.Server.Name, Reason: "backend exited during start"}
	case b.closed:
		run.err = errClosed
		b.beginStopLocked()
		b.mu.Unlock()
		// A failed OnStart was cut short by Stop: kill, don't wait out StopWait.
		b.finishStop(p, onStartErr == nil) // Stop waits on run.done, so it sees the end
		b.mu.Lock()
	case onStartErr != nil:
		reason := fmt.Sprintf("start: %v", onStartErr)
		code := CodeStartFailed
		if errors.Is(ctx.Err(), context.DeadlineExceeded) {
			code = CodeStartTimeout
			reason = fmt.Sprintf("start did not finish within %s", b.opts.Server.StartTimeout)
		}
		b.beginStopLocked()
		b.mu.Unlock()
		p.kill()
		b.mu.Lock()
		// The gate opens in the same critical section that makes the Backend
		// stopped: finishStop would let a caller launch in between.
		run.err = &StartError{Code: code, Server: b.opts.Server.Name, Reason: reason}
		warn = b.openGateLocked(reason)
		b.setStateLocked(StateStopped)
		close(b.stopped)
	default:
		if !b.opts.Server.Resident() {
			// A lazy Backend that Starts has earned a fresh gate. A Resident
			// earns it only by staying up (see readLoop), or a Server that
			// starts cleanly and dies at once would restart on the base gate
			// forever.
			b.fails = 0
		}
		b.lastReason = ""
		b.retryAt.Store(0)
		b.lastErr.Store(nil)
		b.setStateLocked(StateRunning)
		if b.holds == 0 {
			b.armLocked() // a Start nobody holds work for still gets the timer
		}
	}
	close(run.done)
	b.mu.Unlock()
	if warn != nil {
		warn()
	}
}

// openGateLocked records a failed Start: the next attempt waits base, 2x
// base, 4x base ... up to max, and a success resets it. It returns the warning
// to log, which the caller runs after releasing b.mu so a slow log sink cannot
// block admission or reaping.
func (b *Backend) openGateLocked(reason string) func() {
	delay := b.opts.BackoffMax
	if b.fails < 32 { // shifting further would overflow
		if d := b.opts.BackoffBase << b.fails; d > 0 && d < delay {
			delay = d
		}
	}
	b.fails++
	b.lastReason = reason
	b.lastErr.Store(&reason)
	b.retryAt.Store(time.Now().Add(delay).UnixNano())
	return func() { b.log.Warn("backend start failed", "reason", reason, "retry_in", delay) }
}

// armLocked starts the idle timer; disarmLocked cancels it. A timer that has
// already fired but not yet taken the lock is cancelled by the generation.
func (b *Backend) armLocked() {
	b.disarmLocked()
	if b.opts.Server.Resident() || b.opts.Server.Idle <= 0 {
		return
	}
	gen := b.idleGen
	b.idleTimer = time.AfterFunc(b.opts.Server.Idle, func() { b.reap(gen) })
}

func (b *Backend) disarmLocked() {
	b.idleGen++
	if b.idleTimer != nil {
		b.idleTimer.Stop()
		b.idleTimer = nil
	}
}

// reap is the idle timer firing: stop the process if nothing is In flight.
func (b *Backend) reap(gen uint64) {
	b.mu.Lock()
	if gen != b.idleGen || b.state != StateRunning || b.holds > 0 {
		b.mu.Unlock()
		return
	}
	p := b.beginStopLocked()
	b.mu.Unlock()
	b.log.Info("backend reaped", "idle", b.opts.Server.Idle)
	b.finishStop(p, true)
}

// beginStopLocked moves a running Backend to stopping and returns its process.
func (b *Backend) beginStopLocked() process {
	p := b.run
	b.run = nil
	b.pidA.Store(0)
	b.setStateLocked(StateStopping)
	b.stopped = make(chan struct{})
	b.disarmLocked()
	return p
}

// finishStop ends the process, then lets waiting requests through.
func (b *Backend) finishStop(p process, graceful bool) {
	if graceful {
		p.stop(b.opts.StopWait)
	} else {
		p.kill()
	}
	b.mu.Lock()
	b.setStateLocked(StateStopped)
	close(b.stopped)
	b.mu.Unlock()
}

// Run puts the Backend to work. A lazy Server's Backend waits for a request,
// so Run does nothing for it. A Resident Server's Backend Starts now, and after
// a crash or failed Start waits for the backoff gate to close and Starts again
// (ADR 0004). Run returns at once; the loop ends when Stop is called, which
// waits for it. Calling it again does nothing.
func (b *Backend) Run() {
	if !b.opts.Server.Resident() {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed || b.residentDone != nil {
		return
	}
	b.residentDone = make(chan struct{})
	b.crashed = make(chan struct{}, 1)
	go b.residentLoop(b.residentDone)
}

func (b *Backend) residentLoop(done chan struct{}) {
	defer close(done)
	for {
		if err := b.ensure(context.Background()); err != nil {
			if errors.Is(err, errClosed) {
				return
			}
			b.waitGate()
			continue
		}
		select {
		case <-b.crashed:
		case <-b.quit:
			return
		}
	}
}

// waitGate sleeps until the backoff gate closes, or until Stop.
func (b *Backend) waitGate() {
	wait := time.Until(b.Status().RetryAt) // zero RetryAt gives a negative wait
	if wait <= 0 {
		return
	}
	t := time.NewTimer(wait)
	defer t.Stop()
	select {
	case <-t.C:
	case <-b.quit:
	}
}

// Send writes a message to the running Backend.
func (b *Backend) Send(ctx context.Context, msg jsonrpc.Message) error {
	b.mu.Lock()
	p := b.run
	b.mu.Unlock()
	if p == nil {
		return errNotRunning
	}
	return p.Write(ctx, msg)
}

// Stop stops the Backend for good (proxy shutdown): it ends a running
// process the same way a Reap does, waits for a stop already in progress, and
// refuses later Starts.
func (b *Backend) Stop() {
	b.mu.Lock()
	if !b.closed {
		close(b.quit)
	}
	b.closed = true
	b.disarmLocked()
	defer b.waitResident() // runs after the switch below has ended the process
	switch b.state {
	case StateRunning:
		p := b.beginStopLocked()
		b.mu.Unlock()
		b.finishStop(p, true)
	case StateStopping:
		done := b.stopped
		b.mu.Unlock()
		<-done
	case StateStarting:
		// Cancelling ends the Start; runStart sees closed and kills the process.
		b.starting.cancel()
		done := b.starting.done
		b.mu.Unlock()
		<-done
	default:
		b.mu.Unlock()
	}
}

// waitResident waits for the Resident loop, if one runs, to return.
func (b *Backend) waitResident() {
	b.mu.Lock()
	done := b.residentDone
	b.mu.Unlock()
	if done != nil {
		<-done
	}
}

func (b *Backend) readLoop(p process) {
	var err error
	for {
		var msg jsonrpc.Message
		msg, err = p.Read(context.Background())
		if err != nil {
			break
		}
		if b.opts.OnMessage != nil {
			b.opts.OnMessage(msg)
		}
	}
	b.mu.Lock()
	if b.run != p { // a Reap or Stop ended it; they own the cleanup
		b.mu.Unlock()
		return
	}
	// A crash. The Backend stays stopping, so no request can Start a new one,
	// until OnExit has cleared what belonged to this process: otherwise the
	// cleanup would error the new process's calls.
	uptime := time.Since(b.startedAt)
	duringStart := b.starting != nil // OnStart was still running: a failed Start
	b.beginStopLocked()
	b.mu.Unlock()
	p.kill() // what is left of the group, before a new Start can happen
	b.log.Warn("backend exited", "err", err)
	if b.opts.OnExit != nil {
		b.opts.OnExit(err)
	}
	b.mu.Lock()
	var warn func()
	if resident := b.opts.Server.Resident(); resident || duringStart {
		// A Resident that dies waits out the gate like a failed Start, so a
		// Server that crashes on arrival cannot restart in a tight loop. The
		// gate grows with each crash and starts over only once the process had
		// stayed up for as long as the longest gate (ADR 0004). A crash during
		// a Start counts toward the gate for a lazy Backend too.
		if resident && uptime >= b.opts.BackoffMax {
			b.fails = 0
		}
		warn = b.openGateLocked(fmt.Sprintf("backend exited: %v", err))
	}
	b.setStateLocked(StateStopped)
	close(b.stopped)
	if b.opts.Server.Resident() {
		select {
		case b.crashed <- struct{}{}:
		default:
		}
	}
	b.mu.Unlock()
	if warn != nil {
		warn()
	}
}

// cmdProcess is a process launched with exec over the go-sdk CommandTransport.
type cmdProcess struct {
	mcp.Connection
	cmd    *exec.Cmd
	stderr *os.File // read end of the stderr pipe
	once   sync.Once
	exited chan struct{} // closed once the process is reaped; frees the launching thread
}

func (p *cmdProcess) pid() int { return p.cmd.Process.Pid }

// groupGoneWithin bounds the wait for the group to vanish after SIGKILL.
const groupGoneWithin = 2 * time.Second

func (p *cmdProcess) stop(wait time.Duration) {
	p.once.Do(func() {
		defer close(p.exited)
		pgid := p.pid()
		closed := make(chan struct{})
		go func() {
			_ = p.Connection.Close() // closes stdin, then reaps the leader
			close(closed)
		}()
		_ = syscall.Kill(-pgid, syscall.SIGTERM)
		t := time.NewTimer(wait)
		select {
		case <-closed:
			t.Stop()
		case <-t.C:
		}
		// Always signal the group, even when the leader already exited:
		// grandchildren outlive it.
		_ = syscall.Kill(-pgid, syscall.SIGKILL)
		<-closed
		_ = p.stderr.Close()
		waitGroupGone(pgid)
	})
}

func (p *cmdProcess) kill() {
	p.once.Do(func() {
		defer close(p.exited)
		pgid := p.pid()
		_ = syscall.Kill(-pgid, syscall.SIGKILL)
		_ = p.Connection.Close() // the leader is dead, so this only reaps it
		_ = syscall.Kill(-pgid, syscall.SIGKILL)
		_ = p.stderr.Close()
		waitGroupGone(pgid)
	})
}

// waitGroupGone polls until no process is left in the group.
func waitGroupGone(pgid int) {
	deadline := time.Now().Add(groupGoneWithin)
	for time.Now().Before(deadline) {
		if err := syscall.Kill(-pgid, 0); err == syscall.ESRCH {
			return
		}
		time.Sleep(2 * time.Millisecond)
	}
}

// start launches the process and runs initialize + initialized. ctx is the
// Start's deadline, which OnStart's replay shares (ADR 0004).
func (b *Backend) start(ctx context.Context) (process, json.RawMessage, error) {
	name := b.opts.Server.Name
	fail := func(code int, format string, a ...any) (process, json.RawMessage, error) {
		return nil, nil, &StartError{Code: code, Server: name, Reason: fmt.Sprintf(format, a...)}
	}

	// The launch is part of the Start, so it runs under the same deadline. One
	// that finishes after it is killed.
	type launched struct {
		p   process
		err error
	}
	launching := make(chan launched, 1)
	go func() {
		p, err := b.launchFn()
		launching <- launched{p, err}
	}()
	var p process
	select {
	case l := <-launching:
		if l.err != nil {
			return fail(CodeStartFailed, "launch: %v", l.err)
		}
		p = l.p
	case <-ctx.Done():
		go func() {
			if l := <-launching; l.p != nil {
				l.p.kill()
			}
		}()
		return fail(CodeStartTimeout, "no initialize response within %s", b.opts.Server.StartTimeout)
	}
	type outcome struct {
		result json.RawMessage
		err    error
	}
	done := make(chan outcome, 1)
	go func() {
		result, err := b.handshake(p)
		done <- outcome{result, err}
	}()
	select {
	case o := <-done:
		if o.err != nil {
			p.kill()
			return fail(CodeStartFailed, "%v", o.err)
		}
		b.log.Info("backend started", "pid", p.pid())
		return p, o.result, nil
	case <-ctx.Done():
		p.kill()
		return fail(CodeStartTimeout, "no initialize response within %s", b.opts.Server.StartTimeout)
	}
}

// launch starts the process: own process group, safe env plus the configured
// env, the proxy's working directory, stderr piped to the log.
func (b *Backend) launch() (process, error) {
	srv := b.opts.Server
	cmd := exec.Command(srv.Command, srv.Args.Reveal()...)
	cmd.Env = srv.BackendEnv(b.opts.ParentEnv)
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	setPdeathsig(cmd.SysProcAttr)

	r, w, err := os.Pipe()
	if err != nil {
		return nil, err
	}
	cmd.Stderr = w
	// The transport's own SIGTERM timer is pushed out of reach: stop() runs
	// the ADR 0004 sequence, which signals the whole group.
	// Pdeathsig fires when the thread that forked the child exits, so that
	// thread is pinned until the process is reaped. A locked goroutine that
	// returns takes its thread with it, hence the unlock first.
	type connected struct {
		conn mcp.Connection
		err  error
	}
	exited := make(chan struct{})
	started := make(chan connected, 1)
	go func() {
		runtime.LockOSThread()
		defer runtime.UnlockOSThread()
		conn, err := (&mcp.CommandTransport{Command: cmd, TerminateDuration: time.Hour}).Connect(context.Background())
		started <- connected{conn, err}
		if err == nil {
			<-exited
		}
	}()
	c := <-started
	_ = w.Close() // the child holds its own copy
	if c.err != nil {
		_ = r.Close()
		return nil, c.err
	}
	go b.logStderr(r)
	return &cmdProcess{Connection: c.conn, cmd: cmd, stderr: r, exited: exited}, nil
}

// logStderr logs each Backend stderr line at INFO, capped at 64 KiB a line.
func (b *Backend) logStderr(r io.Reader) {
	br := bufio.NewReaderSize(r, stderrLineCap)
	for {
		line, isPrefix, err := br.ReadLine()
		if len(line) > 0 || isPrefix {
			b.log.Info("stderr", "line", string(line))
		}
		for isPrefix && err == nil { // drop the rest of an over-long line
			_, isPrefix, err = br.ReadLine()
		}
		if err != nil {
			return
		}
	}
}

// handshake sends initialize, waits for its result, then sends initialized.
func (b *Backend) handshake(p process) (json.RawMessage, error) {
	params, err := json.Marshal(map[string]any{
		"protocolVersion": ProtocolVersion,
		"capabilities":    map[string]any{"roots": map[string]any{}, "elicitation": map[string]any{}},
		"clientInfo":      map[string]any{"name": "lazy-mcp-proxy", "version": b.opts.Version},
	})
	if err != nil {
		return nil, err
	}
	ctx := context.Background()
	id := b.NextID()
	if err := p.Write(ctx, &jsonrpc.Request{ID: id, Method: "initialize", Params: params}); err != nil {
		return nil, fmt.Errorf("write initialize: %w", err)
	}
	var result json.RawMessage
	for result == nil {
		msg, err := p.Read(ctx)
		if err != nil {
			return nil, fmt.Errorf("backend exited before initialize completed: %w", err)
		}
		resp, ok := msg.(*jsonrpc.Response)
		if !ok || resp.ID != id {
			continue // nothing else is expected before initialize completes
		}
		if resp.Error != nil {
			return nil, fmt.Errorf("initialize failed: %w", resp.Error)
		}
		result = resp.Result
	}
	var got struct {
		ProtocolVersion string `json:"protocolVersion"`
	}
	if err := json.Unmarshal(result, &got); err != nil || got.ProtocolVersion == "" {
		return nil, errors.New("initialize result has no protocolVersion")
	}
	if err := p.Write(ctx, &jsonrpc.Request{Method: "notifications/initialized"}); err != nil {
		return nil, fmt.Errorf("write initialized: %w", err)
	}
	return result, nil
}

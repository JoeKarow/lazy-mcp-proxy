// Package backend owns the process behind one Server: launching it over the
// go-sdk CommandTransport, Start (launch + initialize + initialized, bounded
// by the start timeout), Reap when idle, stderr logging and the id counter the
// router remaps onto (ADR 0001, ADR 0004, ADR 0006).
//
// The backoff gate and shared Starts arrive in later slices. The seam for them
// is ensureLocked: every caller that needs a running Backend goes through it,
// and it is the only place that launches one.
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

// DefaultStopWait is how long a stopping Backend gets to exit after SIGTERM
// before its process group is SIGKILLed.
const DefaultStopWait = 5 * time.Second

// stderrLineCap bounds one logged stderr line; the rest of a longer line is dropped.
const stderrLineCap = 64 * 1024

// ErrNotRunning is returned by Send when no Backend process is running.
var ErrNotRunning = errors.New("backend not running")

// ErrClosed is returned once Stop has been called: the proxy is shutting down.
var ErrClosed = errors.New("backend stopped for shutdown")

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
	Logger  *slog.Logger
	Version string // proxy version, sent as clientInfo.version

	// StartTimeout overrides Server.StartTimeout when non-zero.
	StartTimeout time.Duration
	// StopWait overrides DefaultStopWait when non-zero.
	StopWait time.Duration
	// ParentEnv is the environment the Backend's safe set is taken from.
	// Default os.Environ().
	ParentEnv []string

	// OnMessage receives every message the Backend sends after Start:
	// responses, notifications and server-to-client requests. It runs on the
	// Backend's read loop, so it must not block.
	OnMessage func(jsonrpc.Message)
	// OnStart is called under the Backend's lock right after every successful
	// Start, with the raw initialize result and a hold on the Backend that
	// the callee must release. It must not block or call back into the
	// Backend: the router's Refresh runs from it, in its own goroutine.
	OnStart func(initResult json.RawMessage, release func())
	// OnExit is called once when a running Backend's process ends without
	// a Reap or Stop having been asked for it (a crash).
	OnExit func(error)
}

// State is where a Backend is in its lifecycle (ADR 0004). The backoff state
// arrives with the backoff gate.
type State int

const (
	StateStopped State = iota
	StateStarting
	StateRunning
	StateStopping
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
// One mutex covers admission (Ensure, Acquire, Hold) and Reap, so a request
// either gets the running process before a Reap begins or waits for the old
// process group to be gone and triggers a fresh Start. A Server never has two
// Backends.
type Backend struct {
	opts   Options
	log    *slog.Logger
	nextID atomic.Int64

	// launchFn starts the process; tests replace it.
	launchFn func() (process, error)

	mu         sync.Mutex // guards everything below; held across a Start
	state      State
	run        process // set while running
	initResult json.RawMessage
	holds      int         // In flight items
	idleTimer  *time.Timer // armed while running with no holds
	idleGen    uint64      // invalidates a timer that already fired
	stopped    chan struct{}
	closed     bool
}

// New returns a stopped Backend.
func New(opts Options) *Backend {
	b := &Backend{opts: opts, log: opts.Logger}
	b.launchFn = b.launch
	if b.log == nil {
		b.log = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	if b.opts.ParentEnv == nil {
		b.opts.ParentEnv = os.Environ()
	}
	if b.opts.StartTimeout == 0 {
		b.opts.StartTimeout = opts.Server.StartTimeout
	}
	if b.opts.StopWait == 0 {
		b.opts.StopWait = DefaultStopWait
	}
	return b
}

// NextID returns the next id in the Backend's own id space. The router sends
// every client request to the Backend under one of these.
func (b *Backend) NextID() jsonrpc.ID {
	id, _ := jsonrpc.MakeID(float64(b.nextID.Add(1)))
	return id
}

// InitializeResult is the Backend's raw initialize result from the most
// recent Start (nil before the first). It outlives the process.
func (b *Backend) InitializeResult() json.RawMessage {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.initResult
}

// State reports the lifecycle state. It waits for a Start in progress.
func (b *Backend) State() State {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.state
}

// Ensure returns once a Backend process is running, starting one if needed.
// A failed Start is a *StartError. It takes no hold: use Acquire when work is
// about to be sent.
func (b *Backend) Ensure(ctx context.Context) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.ensureLocked(ctx)
}

// Acquire is Ensure plus a hold taken under the same lock, so a Reap cannot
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
	b.disarmLocked()
	var once sync.Once
	return func() {
		once.Do(func() {
			b.mu.Lock()
			defer b.mu.Unlock()
			b.holds--
			if b.holds == 0 && b.state == StateRunning {
				b.armLocked()
			}
		})
	}
}

// ensureLocked is the only launcher. b.mu is held on entry and on return, and
// released while waiting for a stopping process to finish.
func (b *Backend) ensureLocked(ctx context.Context) error {
	for {
		if b.closed {
			return ErrClosed
		}
		switch b.state {
		case StateRunning:
			return nil
		case StateStopping:
			done := b.stopped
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
		default: // stopped
			b.state = StateStarting
			// The Start outlives the request that asked for it; it is bounded
			// by the start timeout, not by that request.
			p, result, err := b.start(context.WithoutCancel(ctx))
			if err != nil {
				b.state = StateStopped
				return err
			}
			b.run, b.initResult, b.state = p, result, StateRunning
			go b.readLoop(p)
			if b.opts.OnStart != nil {
				b.opts.OnStart(result, b.holdLocked())
			}
			if b.holds == 0 {
				b.armLocked() // a Start nobody holds work for still gets the timer
			}
			return nil
		}
	}
}

// armLocked starts the idle timer; disarmLocked cancels it. A timer that has
// already fired but not yet taken the lock is cancelled by the generation.
func (b *Backend) armLocked() {
	b.disarmLocked()
	if b.opts.Server.Idle <= 0 {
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
	b.log.Info("backend reaped", "server", b.opts.Server.Name, "idle", b.opts.Server.Idle)
	b.finishStop(p, true)
}

// beginStopLocked moves a running Backend to stopping and returns its process.
func (b *Backend) beginStopLocked() process {
	p := b.run
	b.run = nil
	b.state = StateStopping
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
	b.state = StateStopped
	close(b.stopped)
	b.mu.Unlock()
}

// Send writes a message to the running Backend.
func (b *Backend) Send(ctx context.Context, msg jsonrpc.Message) error {
	b.mu.Lock()
	p := b.run
	b.mu.Unlock()
	if p == nil {
		return ErrNotRunning
	}
	return p.Write(ctx, msg)
}

// Stop stops the Backend for good (proxy shutdown): it ends a running
// process the same way a Reap does, waits for a stop already in progress, and
// refuses later Starts.
func (b *Backend) Stop() {
	b.mu.Lock()
	b.closed = true
	b.disarmLocked()
	switch b.state {
	case StateRunning:
		p := b.beginStopLocked()
		b.mu.Unlock()
		b.finishStop(p, true)
	case StateStopping:
		done := b.stopped
		b.mu.Unlock()
		<-done
	default:
		b.mu.Unlock()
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
	// A crash. Kill what is left of the group before a new Start can happen.
	b.beginStopLocked()
	b.mu.Unlock()
	b.finishStop(p, false)
	b.log.Warn("backend exited", "server", b.opts.Server.Name, "err", err)
	if b.opts.OnExit != nil {
		b.opts.OnExit(err)
	}
}

// cmdProcess is a process launched with exec over the go-sdk CommandTransport.
type cmdProcess struct {
	mcp.Connection
	cmd    *exec.Cmd
	stderr *os.File // read end of the stderr pipe
	once   sync.Once
}

func (p *cmdProcess) pid() int { return p.cmd.Process.Pid }

// groupGoneWithin bounds the wait for the group to vanish after SIGKILL.
const groupGoneWithin = 2 * time.Second

func (p *cmdProcess) stop(wait time.Duration) {
	p.once.Do(func() {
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

// start launches the process and runs initialize + initialized, all within
// the start timeout.
func (b *Backend) start(ctx context.Context) (process, json.RawMessage, error) {
	name := b.opts.Server.Name
	ctx, cancel := context.WithTimeout(ctx, b.opts.StartTimeout)
	defer cancel()
	fail := func(code int, format string, a ...any) (process, json.RawMessage, error) {
		return nil, nil, &StartError{Code: code, Server: name, Reason: fmt.Sprintf(format, a...)}
	}

	p, err := b.launchFn()
	if err != nil {
		return fail(CodeStartFailed, "launch: %v", err)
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
		b.log.Info("backend started", "server", name, "pid", p.pid())
		return p, o.result, nil
	case <-ctx.Done():
		p.kill()
		return fail(CodeStartTimeout, "no initialize response within %s", b.opts.StartTimeout)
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
	conn, err := (&mcp.CommandTransport{Command: cmd, TerminateDuration: time.Hour}).Connect(context.Background())
	_ = w.Close() // the child holds its own copy
	if err != nil {
		_ = r.Close()
		return nil, err
	}
	go b.logStderr(r)
	return &cmdProcess{Connection: conn, cmd: cmd, stderr: r}, nil
}

// logStderr logs each Backend stderr line at INFO, capped at 64 KiB a line.
func (b *Backend) logStderr(r io.Reader) {
	br := bufio.NewReaderSize(r, stderrLineCap)
	for {
		line, isPrefix, err := br.ReadLine()
		if len(line) > 0 || isPrefix {
			b.log.Info("stderr", "server", b.opts.Server.Name, "line", string(line))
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

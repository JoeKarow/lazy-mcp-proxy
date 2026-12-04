// Package backend owns the process behind one Server: launching it over the
// go-sdk CommandTransport, Start (launch + initialize + initialized, bounded
// by the start timeout), stderr logging and the id counter the router remaps
// onto (ADR 0001, ADR 0004, ADR 0006).
//
// Reap, the backoff gate and shared Starts arrive in later slices. The seam
// for them is Ensure: every caller that needs a running Backend goes through
// it, and it is the only place that launches one.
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

// stderrLineCap bounds one logged stderr line; the rest of a longer line is dropped.
const stderrLineCap = 64 * 1024

// ErrNotRunning is returned by Send when no Backend process is running.
var ErrNotRunning = errors.New("backend not running")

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
	// ParentEnv is the environment the Backend's safe set is taken from.
	// Default os.Environ().
	ParentEnv []string

	// OnMessage receives every message the Backend sends after Start:
	// responses, notifications and server-to-client requests. It runs on the
	// Backend's read loop, so it must not block.
	OnMessage func(jsonrpc.Message)
	// OnExit is called once when a running Backend's process ends without
	// Stop having been asked for it (a crash).
	OnExit func(error)
}

// Backend is the single process for a Server, started on demand.
type Backend struct {
	opts   Options
	log    *slog.Logger
	nextID atomic.Int64

	mu         sync.Mutex // guards run and initResult; held across a Start
	run        *process
	initResult json.RawMessage
}

// New returns a stopped Backend.
func New(opts Options) *Backend {
	b := &Backend{opts: opts, log: opts.Logger}
	if b.log == nil {
		b.log = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	if b.opts.ParentEnv == nil {
		b.opts.ParentEnv = os.Environ()
	}
	if b.opts.StartTimeout == 0 {
		b.opts.StartTimeout = opts.Server.StartTimeout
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

// Ensure returns once a Backend process is running, starting one if needed.
// A failed Start is a *StartError.
func (b *Backend) Ensure(ctx context.Context) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.run != nil {
		return nil
	}
	// The Start outlives the request that asked for it; it is bounded by the
	// start timeout, not by that request.
	p, result, err := b.start(context.WithoutCancel(ctx))
	if err != nil {
		return err
	}
	b.run, b.initResult = p, result
	go b.readLoop(p)
	return nil
}

// Send writes a message to the running Backend.
func (b *Backend) Send(ctx context.Context, msg jsonrpc.Message) error {
	b.mu.Lock()
	p := b.run
	b.mu.Unlock()
	if p == nil {
		return ErrNotRunning
	}
	return p.conn.Write(ctx, msg)
}

// Stop stops the running Backend, if any: it closes stdin, waits, then kills
// the whole process group.
func (b *Backend) Stop() {
	b.mu.Lock()
	p := b.run
	b.run = nil
	b.mu.Unlock()
	if p != nil {
		p.stopping.Store(true)
		p.shutdown(true)
	}
}

// process is one launched Backend.
type process struct {
	cmd      *exec.Cmd
	conn     mcp.Connection
	stderr   *os.File // read end of the stderr pipe
	stopping atomic.Bool
	once     sync.Once
}

// shutdown ends the process and its group. graceful closes stdin first and
// gives the process time to exit; otherwise it kills the group at once.
func (p *process) shutdown(graceful bool) {
	p.once.Do(func() {
		pgid := p.cmd.Process.Pid
		if !graceful {
			_ = syscall.Kill(-pgid, syscall.SIGKILL)
		}
		_ = p.conn.Close() // closes stdin and reaps the process
		_ = syscall.Kill(-pgid, syscall.SIGKILL)
		_ = p.stderr.Close()
	})
}

func (b *Backend) readLoop(p *process) {
	var err error
	for {
		var msg jsonrpc.Message
		msg, err = p.conn.Read(context.Background())
		if err != nil {
			break
		}
		if b.opts.OnMessage != nil {
			b.opts.OnMessage(msg)
		}
	}
	b.mu.Lock()
	if b.run == p {
		b.run = nil
	}
	b.mu.Unlock()
	p.shutdown(false)
	if !p.stopping.Load() {
		b.log.Warn("backend exited", "server", b.opts.Server.Name, "err", err)
		if b.opts.OnExit != nil {
			b.opts.OnExit(err)
		}
	}
}

// start launches the process and runs initialize + initialized, all within
// the start timeout.
func (b *Backend) start(ctx context.Context) (*process, json.RawMessage, error) {
	name := b.opts.Server.Name
	ctx, cancel := context.WithTimeout(ctx, b.opts.StartTimeout)
	defer cancel()
	fail := func(code int, format string, a ...any) (*process, json.RawMessage, error) {
		return nil, nil, &StartError{Code: code, Server: name, Reason: fmt.Sprintf(format, a...)}
	}

	p, err := b.launch()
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
			p.shutdown(false)
			return fail(CodeStartFailed, "%v", o.err)
		}
		b.log.Info("backend started", "server", name, "pid", p.cmd.Process.Pid)
		return p, o.result, nil
	case <-ctx.Done():
		p.shutdown(false)
		return fail(CodeStartTimeout, "no initialize response within %s", b.opts.StartTimeout)
	}
}

// launch starts the process: own process group, safe env plus the configured
// env, the proxy's working directory, stderr piped to the log.
func (b *Backend) launch() (*process, error) {
	srv := b.opts.Server
	cmd := exec.Command(srv.Command, srv.Args.Reveal()...)
	cmd.Env = srv.BackendEnv(b.opts.ParentEnv)
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}

	r, w, err := os.Pipe()
	if err != nil {
		return nil, err
	}
	cmd.Stderr = w
	conn, err := (&mcp.CommandTransport{Command: cmd}).Connect(context.Background())
	_ = w.Close() // the child holds its own copy
	if err != nil {
		_ = r.Close()
		return nil, err
	}
	go b.logStderr(r)
	return &process{cmd: cmd, conn: conn, stderr: r}, nil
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
func (b *Backend) handshake(p *process) (json.RawMessage, error) {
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
	if err := p.conn.Write(ctx, &jsonrpc.Request{ID: id, Method: "initialize", Params: params}); err != nil {
		return nil, fmt.Errorf("write initialize: %w", err)
	}
	var result json.RawMessage
	for result == nil {
		msg, err := p.conn.Read(ctx)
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
	if err := p.conn.Write(ctx, &jsonrpc.Request{Method: "notifications/initialized"}); err != nil {
		return nil, fmt.Errorf("write initialized: %w", err)
	}
	return result, nil
}

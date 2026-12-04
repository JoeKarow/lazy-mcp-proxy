// Command lazy-mcp-proxy is a drop-in replacement for sparfenyuk/mcp-proxy
// that starts each stdio MCP server only when a request needs it.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"runtime/debug"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/JoeKarow/lazy-mcp-proxy/internal/config"
	"github.com/JoeKarow/lazy-mcp-proxy/internal/proxy"
)

const shutdownTimeout = 5 * time.Second

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	os.Exit(exitCode(run(ctx, os.Args[1:], os.Stderr), os.Stderr))
}

// usageError marks a problem with the command line; the flag package has
// already printed it, so it is not printed again.
type usageError struct{ err error }

func (e *usageError) Error() string { return e.err.Error() }
func (e *usageError) Unwrap() error { return e.err }

func exitCode(err error, stderr io.Writer) int {
	var ue *usageError
	switch {
	case err == nil, errors.Is(err, flag.ErrHelp):
		return 0
	case errors.As(err, &ue):
		return 2
	default:
		fmt.Fprintf(stderr, "lazy-mcp-proxy: %v\n", err)
		return 1
	}
}

// run is main without the process: it serves until ctx is done.
func run(ctx context.Context, args []string, stderr io.Writer) error {
	fs := flag.NewFlagSet("lazy-mcp-proxy", flag.ContinueOnError)
	fs.SetOutput(stderr)
	host := fs.String("host", "127.0.0.1", "interface to listen on")
	port := fs.Int("port", 0, "port to listen on (0 picks a free port)")
	configPath := fs.String("named-server-config", "", "path to servers.json (required)")
	logLevel := fs.String("log-level", "info", "log level: debug, info, warn or error")
	if err := fs.Parse(args); err != nil {
		return &usageError{err}
	}
	if fs.NArg() > 0 {
		return usageFailure(fs, "unexpected argument %q", fs.Arg(0))
	}
	level, err := parseLevel(*logLevel)
	if err != nil {
		return usageFailure(fs, "%v", err)
	}
	if *port < 0 || *port > 65535 {
		return usageFailure(fs, "invalid --port %d: must be 0-65535", *port)
	}
	if *configPath == "" {
		return usageFailure(fs, "--named-server-config is required")
	}

	log := slog.New(slog.NewTextHandler(stderr, &slog.HandlerOptions{Level: level}))
	version := buildVersion()
	log.Info("starting", "version", version)

	cfg, err := config.Load(*configPath)
	if err != nil {
		return fmt.Errorf("servers.json: %w", err)
	}
	for _, w := range cfg.Warnings {
		log.Warn(w)
	}

	p, err := proxy.New(proxy.Options{Config: cfg, Logger: log, Version: version})
	if err != nil {
		return err
	}
	// Every return path below stops the Backends proxy.New started; the shutdown
	// path closes inside its window instead.
	closed := false
	defer func() {
		if !closed {
			p.Close()
		}
	}()

	ln, err := net.Listen("tcp", net.JoinHostPort(*host, strconv.Itoa(*port)))
	if err != nil {
		return err
	}
	srv := &http.Server{Handler: p, ReadHeaderTimeout: 10 * time.Second}
	serveErr := make(chan error, 1)
	go func() { serveErr <- srv.Serve(ln) }()
	log.Info("listening", "addr", ln.Addr().String(), "servers", len(cfg.Enabled()))

	select {
	case err := <-serveErr:
		return err
	case <-ctx.Done():
	}
	log.Info("shutting down")
	// One window (issue #8): the listeners close at once, Close errors In flight
	// work and ends the Sessions (which lets open handlers return) while it stops
	// every Backend, and Shutdown is cut short at the timeout.
	shutCtx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
	defer cancel()
	httpDone := make(chan struct{})
	go func() {
		defer close(httpDone)
		if err := srv.Shutdown(shutCtx); err != nil {
			_ = srv.Close() // also unblocks a Session write stuck on a stalled client
		}
	}()
	closed = true
	p.Close()
	<-httpDone
	return nil
}

func usageFailure(fs *flag.FlagSet, format string, a ...any) error {
	err := fmt.Errorf(format, a...)
	fmt.Fprintf(fs.Output(), "lazy-mcp-proxy: %v\n", err)
	fs.Usage()
	return &usageError{err}
}

// parseLevel accepts debug, info, warn and error in any case, and nothing
// else (mcp-proxy's WARNING and CRITICAL are not accepted).
func parseLevel(s string) (slog.Level, error) {
	switch strings.ToLower(s) {
	case "debug":
		return slog.LevelDebug, nil
	case "info":
		return slog.LevelInfo, nil
	case "warn":
		return slog.LevelWarn, nil
	case "error":
		return slog.LevelError, nil
	}
	return 0, fmt.Errorf("invalid --log-level %q: want debug, info, warn or error", s)
}

// buildVersion is the module version stamped by the Go toolchain.
func buildVersion() string {
	if bi, ok := debug.ReadBuildInfo(); ok && bi.Main.Version != "" {
		return bi.Main.Version
	}
	return "unknown"
}

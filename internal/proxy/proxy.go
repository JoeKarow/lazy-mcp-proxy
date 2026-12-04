// Package proxy is the HTTP surface of lazy-mcp-proxy: routes, the Host and
// Origin checks, healthz and /status, plus the Sessions and the router that
// carry a client request to a Server's Backend and the answer back (ADR 0001,
// ADR 0002, ADR 0006).
package proxy

import (
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/JoeKarow/lazy-mcp-proxy/internal/backend"
	"github.com/JoeKarow/lazy-mcp-proxy/internal/cache"
	"github.com/JoeKarow/lazy-mcp-proxy/internal/config"
)

// Options configures New. The timing fields exist so tests can run with
// test-sized values; a zero value takes the production default.
type Options struct {
	Config  *config.Config
	Logger  *slog.Logger // nil discards
	Version string       // build version, reported in /status

	// SessionExpiry is how long a Session may go without a request or open
	// stream before it expires. Default 1h. (Used from the tracer bullet on.)
	SessionExpiry time.Duration
	// CancelGrace is how long a cancelled request stays In flight. Default 30s.
	CancelGrace time.Duration
	// ServerRequestTimeout is how long a Backend's request to a Session may
	// go unanswered before it is errored with -32012. Default 10 min.
	ServerRequestTimeout time.Duration
	// BackoffBase and BackoffMax bound the failed-Start gate: base, 2x base,
	// 4x base ... capped at max. Defaults 1s and 60s.
	BackoffBase time.Duration
	BackoffMax  time.Duration
	// StopWait is how long a stopping Backend gets after SIGTERM before its
	// process group is SIGKILLed. Default 5s.
	StopWait time.Duration

	// CacheDir holds the Cache entries. Default os.UserCacheDir()/lazy-mcp-proxy.
	CacheDir string

	// Now is the clock. Default time.Now.
	Now func() time.Time
}

// Timing is the resolved timing configuration of a Proxy.
type Timing struct {
	SessionExpiry time.Duration
	CancelGrace   time.Duration
	// ServerRequestTimeout is how long a Backend request to a Session may go unanswered.
	ServerRequestTimeout time.Duration
	BackoffBase          time.Duration
	BackoffMax           time.Duration
	StopWait             time.Duration
}

// Proxy is the HTTP handler for every configured Server.
type Proxy struct {
	cfg     *config.Config
	log     *slog.Logger
	version string
	timing  Timing
	now     func() time.Time

	cacheStore *cache.Store // nil when the cache directory is unusable

	routes map[string]*serverRoute // by Server name, enabled Servers only

	mu           sync.Mutex
	lastActivity time.Time
	activeSSE    atomic.Int64 // open GET streams; maintained once streams exist
}

// New builds a Proxy from opts.
func New(opts Options) (*Proxy, error) {
	if opts.Config == nil {
		return nil, errors.New("proxy: Options.Config is required")
	}
	p := &Proxy{
		cfg:     opts.Config,
		log:     opts.Logger,
		version: opts.Version,
		now:     opts.Now,
		timing: Timing{
			SessionExpiry:        orDefault(opts.SessionExpiry, time.Hour),
			CancelGrace:          orDefault(opts.CancelGrace, 30*time.Second),
			ServerRequestTimeout: orDefault(opts.ServerRequestTimeout, 10*time.Minute),
			BackoffBase:          orDefault(opts.BackoffBase, time.Second),
			BackoffMax:           orDefault(opts.BackoffMax, time.Minute),
			StopWait:             orDefault(opts.StopWait, backend.DefaultStopWait),
		},
	}
	if p.log == nil {
		p.log = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	if p.now == nil {
		p.now = time.Now
	}
	p.lastActivity = p.now()
	p.openCache(opts.CacheDir)
	p.routes = map[string]*serverRoute{}
	for _, s := range p.cfg.Enabled() {
		p.log.Info("server configured", "server", s)
		p.routes[s.Name] = newServerRoute(p, s)
	}
	// Residents start in the background, so proxy startup and HTTP readiness never wait
	// on them (ADR 0004); Close ends the loop.
	for _, rt := range p.routes {
		if rt.srv.Resident() {
			rt.backend.RunResident()
		}
	}
	return p, nil
}

// openCache opens the cache directory (default os.UserCacheDir()/lazy-mcp-proxy)
// and deletes entries that match no configured Server. Without a usable
// directory the proxy still runs: it just remembers nothing across restarts.
func (p *Proxy) openCache(dir string) {
	if dir == "" {
		base, err := os.UserCacheDir()
		if err != nil {
			p.log.Warn("no user cache directory, the cache will not persist", "err", err)
			return
		}
		dir = filepath.Join(base, "lazy-mcp-proxy")
	}
	store, err := cache.Open(dir, p.log)
	if err != nil {
		p.log.Warn("cache directory unusable, the cache will not persist", "err", err)
		return
	}
	keep := map[string]bool{}
	for _, s := range p.cfg.Servers {
		keep[store.Key(s, backend.ProtocolVersion)] = true
	}
	store.Prune(keep)
	p.cacheStore = store
}

// Close ends every Session and stops every Backend, in parallel.
func (p *Proxy) Close() {
	var wg sync.WaitGroup
	for _, rt := range p.routes {
		wg.Add(1)
		go func() {
			defer wg.Done()
			rt.close()
		}()
	}
	wg.Wait()
}

func orDefault(d, def time.Duration) time.Duration {
	if d == 0 {
		return def
	}
	return d
}

// Timing returns the resolved timing configuration.
func (p *Proxy) Timing() Timing { return p.timing }

// ServeHTTP implements http.Handler.
func (p *Proxy) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	rec := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
	defer func() {
		p.log.Debug("request", "method", r.Method, "path", r.URL.Path, "status", rec.status)
	}()
	w = rec

	if !isLocalHost(r.Host) {
		http.Error(w, "misdirected request", http.StatusMisdirectedRequest)
		return
	}
	if origin := r.Header.Get("Origin"); origin != "" && !isLocalOrigin(origin) {
		http.Error(w, "forbidden origin", http.StatusForbidden)
		return
	}

	if r.URL.Path == "/status" {
		if r.Method == http.MethodGet || r.Method == http.MethodHead {
			p.serveStatus(w, r)
			return
		}
		http.NotFound(w, r)
		return
	}

	name, rest, ok := splitServerPath(r.URL.Path)
	if !ok {
		http.NotFound(w, r)
		return
	}
	rt, ok := p.routes[name]
	if !ok {
		http.NotFound(w, r)
		return
	}
	switch rest {
	case "healthz":
		if r.Method == http.MethodGet || r.Method == http.MethodHead {
			w.WriteHeader(http.StatusNoContent)
			return
		}
	case "mcp", "mcp/":
		p.touch()
		rt.serveMCP(w, r)
		return
	}
	http.NotFound(w, r)
}

// splitServerPath splits /servers/<name>/<rest> into name and rest.
func splitServerPath(path string) (name, rest string, ok bool) {
	tail, ok := strings.CutPrefix(path, "/servers/")
	if !ok {
		return "", "", false
	}
	name, rest, ok = strings.Cut(tail, "/")
	if !ok || name == "" {
		return "", "", false
	}
	return name, rest, true
}

func (p *Proxy) touch() {
	p.mu.Lock()
	p.lastActivity = p.now()
	p.mu.Unlock()
}

func (p *Proxy) serveStatus(w http.ResponseWriter, r *http.Request) {
	p.mu.Lock()
	last := p.lastActivity
	p.mu.Unlock()

	instances := map[string]string{}
	servers := map[string]any{}
	for _, s := range p.cfg.Enabled() {
		instances[s.Name] = "configured"
		servers[s.Name] = p.routes[s.Name].status(p.timeFormat)
	}
	w.Header().Set("Content-Type", "application/json")
	if r.Method == http.MethodHead {
		return
	}
	_ = json.NewEncoder(w).Encode(map[string]any{
		"api_last_activity":      p.timeFormat(last),
		"active_sse_connections": p.activeSSE.Load(),
		"server_instances":       instances,
		"servers":                servers,
		"version":                p.version,
	})
}

// timeFormat is the one format /status uses for every timestamp.
func (p *Proxy) timeFormat(t time.Time) string { return t.UTC().Format(time.RFC3339Nano) }

// isLocalHost reports whether a Host header names this machine.
func isLocalHost(hostport string) bool {
	host := hostport
	if h, _, err := net.SplitHostPort(hostport); err == nil {
		host = h
	}
	host = strings.TrimSuffix(strings.TrimPrefix(host, "["), "]")
	switch strings.ToLower(host) {
	case "localhost", "127.0.0.1", "::1":
		return true
	}
	return false
}

func isLocalOrigin(origin string) bool {
	u, err := url.Parse(origin)
	if err != nil || u.Host == "" {
		return false
	}
	return isLocalHost(u.Host)
}

type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (r *statusRecorder) WriteHeader(code int) {
	r.status = code
	r.ResponseWriter.WriteHeader(code)
}

// Unwrap lets http.ResponseController reach the real writer (flushing).
func (r *statusRecorder) Unwrap() http.ResponseWriter { return r.ResponseWriter }

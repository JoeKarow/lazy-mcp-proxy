// Package config parses and strictly validates servers.json (ADR 0005).
//
// Validation errors name the Server and the field, never the value, because
// args and env hold secrets.
package config

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"regexp"
	"slices"
	"strings"
	"time"
)

// Built-in defaults for the lazyMcpProxy options.
const (
	DefaultIdle         = 10 * time.Minute
	DefaultStartTimeout = 30 * time.Second
	DefaultCacheMaxAge  = 24 * time.Hour
)

// optionsKey is the namespaced key that holds the proxy's own options.
const optionsKey = "lazyMcpProxy"

var namePattern = regexp.MustCompile(`^[a-z0-9_-]+$`)

// Server is one validated, enabled-or-not entry of mcpServers.
type Server struct {
	Name    string
	Command string
	Args    Args
	Env     Env
	// Enabled is false for `enabled: false`; such a Server has no endpoint.
	Enabled bool
	// Lazy is false only for a Resident Server (`lazy: false`).
	Lazy         bool
	Idle         time.Duration
	StartTimeout time.Duration
	CacheMaxAge  time.Duration
}

// Resident reports whether the Server's Backend starts at proxy startup and is never reaped.
func (s *Server) Resident() bool { return !s.Lazy }

// Config is a validated servers.json.
type Config struct {
	// Servers holds every entry, disabled ones included, sorted by name.
	Servers []*Server
	// Warnings are non-fatal problems, phrased without any config value.
	Warnings []string
}

// Enabled returns the enabled Servers, sorted by name.
func (c *Config) Enabled() []*Server {
	var out []*Server
	for _, s := range c.Servers {
		if s.Enabled {
			out = append(out, s)
		}
	}
	return out
}

// Lookup finds an enabled Server by name.
func (c *Config) Lookup(name string) (*Server, bool) {
	for _, s := range c.Servers {
		if s.Enabled && s.Name == name {
			return s, true
		}
	}
	return nil, false
}

// Error is one validation problem. Server is empty for a file-level problem;
// Field is empty when the problem is not about a particular field.
type Error struct {
	Server  string
	Field   string
	Problem string
}

func (e *Error) Error() string {
	var parts []string
	if e.Server != "" {
		parts = append(parts, fmt.Sprintf("server %q", e.Server))
	}
	if e.Field != "" {
		parts = append(parts, fmt.Sprintf("field %q", e.Field))
	}
	parts = append(parts, e.Problem)
	return strings.Join(parts, ": ")
}

// Load reads and validates the servers.json at path.
func Load(path string) (*Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read servers.json: %w", err)
	}
	return Parse(data)
}

// options holds the lazyMcpProxy options as written; nil means unset.
type options struct {
	lazy         *bool
	idle         *time.Duration
	startTimeout *time.Duration
	cacheMaxAge  *time.Duration
}

// Parse validates servers.json content. Every invalid entry is reported, in
// one joined error, so a typo is loud.
func Parse(data []byte) (*Config, error) {
	var top map[string]json.RawMessage
	if err := decode(data, &top); err != nil || top == nil {
		return nil, &Error{Problem: "not a JSON object"}
	}

	var errs []error
	fail := func(server, field, problem string) {
		errs = append(errs, &Error{Server: server, Field: field, Problem: problem})
	}

	var defaults options
	if raw, ok := top[optionsKey]; ok {
		defaults = parseOptions(raw, "", false, fail)
	}

	rawServers, ok := top["mcpServers"]
	if !ok {
		fail("", "mcpServers", "missing")
		return nil, errors.Join(errs...)
	}
	var entries map[string]json.RawMessage
	if err := decode(rawServers, &entries); err != nil || entries == nil {
		fail("", "mcpServers", "must be an object")
		return nil, errors.Join(errs...)
	}

	cfg := &Config{}
	names := make([]string, 0, len(entries))
	for name := range entries {
		names = append(names, name)
	}
	slices.Sort(names)
	for _, name := range names {
		s, warns := parseServer(name, entries[name], defaults, fail)
		if s != nil {
			cfg.Servers = append(cfg.Servers, s)
		}
		cfg.Warnings = append(cfg.Warnings, warns...)
	}
	if len(errs) > 0 {
		return nil, errors.Join(errs...)
	}
	return cfg, nil
}

type failFunc func(server, field, problem string)

func parseServer(name string, raw json.RawMessage, defaults options, fail failFunc) (*Server, []string) {
	bad := false
	f := func(field, problem string) {
		bad = true
		fail(name, field, problem)
	}
	if !namePattern.MatchString(name) {
		f("name", "must match [a-z0-9_-]+")
	}

	var entry map[string]json.RawMessage
	if err := decode(raw, &entry); err != nil || entry == nil {
		f("", "must be an object")
		return nil, nil
	}

	s := &Server{Name: name, Enabled: true}

	if v, ok := entry["command"]; !ok {
		f("command", "missing")
	} else if err := decode(v, &s.Command); err != nil {
		f("command", "must be a string")
	} else if s.Command == "" {
		f("command", "must not be empty")
	}
	if v, ok := entry["args"]; ok {
		var args []string
		if err := decode(v, &args); err != nil || (args == nil && !isNull(v)) {
			f("args", "must be an array of strings")
		} else {
			s.Args = args
		}
	}
	if v, ok := entry["env"]; ok {
		var env map[string]string
		if err := decode(v, &env); err != nil || isNull(v) {
			f("env", "must be an object of strings")
		} else {
			s.Env = env
		}
	}
	if v, ok := entry["type"]; ok {
		var typ string
		if err := decode(v, &typ); err != nil || typ != "stdio" {
			f("type", `must be "stdio"`)
		}
	}
	if v, ok := entry["enabled"]; ok {
		if err := decode(v, &s.Enabled); err != nil || isNull(v) {
			f("enabled", "must be a boolean")
		}
	}

	var own options
	if v, ok := entry[optionsKey]; ok {
		own = parseOptions(v, name, true, func(server, field, problem string) {
			bad = true
			fail(server, field, problem)
		})
	}

	if bad {
		return nil, nil
	}

	s.Lazy = pick(own.lazy, nil, true)
	s.Idle = pick(own.idle, defaults.idle, DefaultIdle)
	s.StartTimeout = pick(own.startTimeout, defaults.startTimeout, DefaultStartTimeout)
	s.CacheMaxAge = pick(own.cacheMaxAge, defaults.cacheMaxAge, DefaultCacheMaxAge)

	var warns []string
	if s.Resident() && own.idle != nil {
		warns = append(warns, fmt.Sprintf("server %q: %s.idle is ignored because the Server is Resident (lazy: false)", name, optionsKey))
	}
	return s, warns
}

// pick returns the first set value of own, inherited, else the built-in.
func pick[T any](own, inherited *T, builtin T) T {
	if own != nil {
		return *own
	}
	if inherited != nil {
		return *inherited
	}
	return builtin
}

// parseOptions validates one lazyMcpProxy object. perServer is false for the
// top-level defaults object, which does not accept `lazy`.
func parseOptions(raw json.RawMessage, server string, perServer bool, fail failFunc) options {
	var out options
	var obj map[string]json.RawMessage
	if err := decode(raw, &obj); err != nil || obj == nil {
		fail(server, optionsKey, "must be an object")
		return out
	}
	keys := make([]string, 0, len(obj))
	for k := range obj {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	for _, k := range keys {
		field := optionsKey + "." + k
		v := obj[k]
		switch k {
		case "lazy":
			if !perServer {
				fail(server, field, "is not allowed in the defaults object")
				continue
			}
			var b bool
			if err := decode(v, &b); err != nil || isNull(v) {
				fail(server, field, "must be a boolean")
				continue
			}
			out.lazy = &b
		case "idle":
			out.idle = parseDuration(v, server, field, fail)
		case "startTimeout":
			out.startTimeout = parseDuration(v, server, field, fail)
		case "cacheMaxAge":
			out.cacheMaxAge = parseDuration(v, server, field, fail)
		default:
			fail(server, field, "unknown key")
		}
	}
	return out
}

func parseDuration(raw json.RawMessage, server, field string, fail failFunc) *time.Duration {
	var str string
	if err := decode(raw, &str); err != nil {
		fail(server, field, "must be a duration string such as \"10m\"")
		return nil
	}
	d, err := time.ParseDuration(str)
	if err != nil {
		fail(server, field, "must be a Go duration string such as \"10m\"")
		return nil
	}
	if d <= 0 {
		fail(server, field, "must be greater than zero")
		return nil
	}
	return &d
}

func isNull(raw json.RawMessage) bool { return bytes.Equal(bytes.TrimSpace(raw), []byte("null")) }

// decode unmarshals without ever surfacing json's own error text, which can
// quote input.
func decode(data []byte, v any) error {
	if err := json.Unmarshal(data, v); err != nil {
		return errors.New("invalid")
	}
	return nil
}

// safeEnv is the set of variables a Backend inherits from the proxy, matching
// mcp-proxy 0.15.2 without --pass-environment.
var safeEnv = []string{"HOME", "LOGNAME", "PATH", "SHELL", "TERM", "USER"}

// BackendEnv builds the Backend's environment from the proxy's environment
// (os.Environ form): the safe set, dropping values that start with "()", with
// the Server's configured env on top. ${VAR} is never expanded.
func (s *Server) BackendEnv(parent []string) []string {
	env := map[string]string{}
	for _, kv := range parent {
		k, v, ok := strings.Cut(kv, "=")
		if ok && slices.Contains(safeEnv, k) && !strings.HasPrefix(v, "()") {
			env[k] = v
		}
	}
	for k, v := range s.Env {
		env[k] = v
	}
	out := make([]string, 0, len(env))
	for k, v := range env {
		out = append(out, k+"="+v)
	}
	slices.Sort(out)
	return out
}

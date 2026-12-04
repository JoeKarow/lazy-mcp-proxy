package config_test

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/JoeKarow/lazy-mcp-proxy/internal/config"
)

// secret is planted in every value position of every invalid case. No error
// may ever contain it (ADR 0005: errors name the Server and field, never the
// value).
const secret = "SECRET-s3cr3t-value"

func TestParseInvalid(t *testing.T) {
	cases := []struct {
		name       string
		json       string
		wantServer string // "" for a file-level problem
		wantField  string
	}{
		{"name with uppercase", `{"mcpServers":{"Bad":{"command":"x","args":["` + secret + `"]}}}`, "Bad", "name"},
		{"name with space", `{"mcpServers":{"a b":{"command":"x","args":["` + secret + `"]}}}`, "a b", "name"},
		{"empty name", `{"mcpServers":{"":{"command":"x","args":["` + secret + `"]}}}`, "", "name"},
		{"name with dot", `{"mcpServers":{"a.b":{"command":"x","args":["` + secret + `"]}}}`, "a.b", "name"},
		{"missing command", `{"mcpServers":{"a":{"args":["` + secret + `"]}}}`, "a", "command"},
		{"empty command", `{"mcpServers":{"a":{"command":"","args":["` + secret + `"]}}}`, "a", "command"},
		{"command is a number", `{"mcpServers":{"a":{"command":5,"args":["` + secret + `"]}}}`, "a", "command"},
		{"command is a list", `{"mcpServers":{"a":{"command":["` + secret + `"]}}}`, "a", "command"},
		{"args is a string", `{"mcpServers":{"a":{"command":"x","args":"` + secret + `"}}}`, "a", "args"},
		{"args holds a number", `{"mcpServers":{"a":{"command":"x","args":["` + secret + `",5]}}}`, "a", "args"},
		{"env is a list", `{"mcpServers":{"a":{"command":"x","env":["` + secret + `"]}}}`, "a", "env"},
		{"env holds a number", `{"mcpServers":{"a":{"command":"x","env":{"K":"` + secret + `","N":5}}}}`, "a", "env"},
		{"idle not a duration", `{"mcpServers":{"a":{"command":"x","lazyMcpProxy":{"idle":"` + secret + `"}}}}`, "a", "lazyMcpProxy.idle"},
		{"idle is zero", `{"mcpServers":{"a":{"command":"x","env":{"K":"` + secret + `"},"lazyMcpProxy":{"idle":"0s"}}}}`, "a", "lazyMcpProxy.idle"},
		{"idle is bare zero", `{"mcpServers":{"a":{"command":"x","env":{"K":"` + secret + `"},"lazyMcpProxy":{"idle":"0"}}}}`, "a", "lazyMcpProxy.idle"},
		{"idle is negative", `{"mcpServers":{"a":{"command":"x","env":{"K":"` + secret + `"},"lazyMcpProxy":{"idle":"-5m"}}}}`, "a", "lazyMcpProxy.idle"},
		{"idle is a number", `{"mcpServers":{"a":{"command":"x","env":{"K":"` + secret + `"},"lazyMcpProxy":{"idle":600}}}}`, "a", "lazyMcpProxy.idle"},
		{"startTimeout is zero", `{"mcpServers":{"a":{"command":"x","env":{"K":"` + secret + `"},"lazyMcpProxy":{"startTimeout":"0s"}}}}`, "a", "lazyMcpProxy.startTimeout"},
		{"startTimeout not a duration", `{"mcpServers":{"a":{"command":"x","lazyMcpProxy":{"startTimeout":"` + secret + `"}}}}`, "a", "lazyMcpProxy.startTimeout"},
		{"cacheMaxAge not a duration", `{"mcpServers":{"a":{"command":"x","lazyMcpProxy":{"cacheMaxAge":"` + secret + `"}}}}`, "a", "lazyMcpProxy.cacheMaxAge"},
		{"cacheMaxAge is zero", `{"mcpServers":{"a":{"command":"x","env":{"K":"` + secret + `"},"lazyMcpProxy":{"cacheMaxAge":"0s"}}}}`, "a", "lazyMcpProxy.cacheMaxAge"},
		{"lazy is a string", `{"mcpServers":{"a":{"command":"x","env":{"K":"` + secret + `"},"lazyMcpProxy":{"lazy":"false"}}}}`, "a", "lazyMcpProxy.lazy"},
		{"lazy is null", `{"mcpServers":{"a":{"command":"x","lazyMcpProxy":{"lazy":null}}}}`, "a", "lazyMcpProxy.lazy"},
		{"env is null", `{"mcpServers":{"a":{"command":"x","env":null}}}`, "a", "env"},
		{"enabled is null", `{"mcpServers":{"a":{"command":"x","enabled":null}}}`, "a", "enabled"},
		{"unknown lazyMcpProxy key", `{"mcpServers":{"a":{"command":"x","env":{"K":"` + secret + `"},"lazyMcpProxy":{"idel":"5m"}}}}`, "a", "lazyMcpProxy.idel"},
		{"lazyMcpProxy not an object", `{"mcpServers":{"a":{"command":"x","env":{"K":"` + secret + `"},"lazyMcpProxy":"` + secret + `"}}}`, "a", "lazyMcpProxy"},
		{"type is sse", `{"mcpServers":{"a":{"command":"x","type":"sse","args":["` + secret + `"]}}}`, "a", "type"},
		{"type is a secret-looking string", `{"mcpServers":{"a":{"command":"x","type":"` + secret + `"}}}`, "a", "type"},
		{"type is a number", `{"mcpServers":{"a":{"command":"x","type":5,"args":["` + secret + `"]}}}`, "a", "type"},
		{"enabled is a string", `{"mcpServers":{"a":{"command":"x","enabled":"` + secret + `"}}}`, "a", "enabled"},
		{"disabled entries are validated too", `{"mcpServers":{"a":{"enabled":false,"args":["` + secret + `"]}}}`, "a", "command"},
		{"entry is not an object", `{"mcpServers":{"a":"` + secret + `"}}`, "a", ""},
		{"defaults: bad idle", `{"lazyMcpProxy":{"idle":"` + secret + `"},"mcpServers":{"a":{"command":"x"}}}`, "", "lazyMcpProxy.idle"},
		{"defaults: lazy is not a default", `{"lazyMcpProxy":{"lazy":false},"mcpServers":{"a":{"command":"x","env":{"K":"` + secret + `"}}}}`, "", "lazyMcpProxy.lazy"},
		{"defaults: unknown key", `{"lazyMcpProxy":{"nope":1},"mcpServers":{"a":{"command":"x","env":{"K":"` + secret + `"}}}}`, "", "lazyMcpProxy.nope"},
		{"defaults: not an object", `{"lazyMcpProxy":"` + secret + `","mcpServers":{"a":{"command":"x"}}}`, "", "lazyMcpProxy"},
		{"mcpServers missing", `{"other":"` + secret + `"}`, "", "mcpServers"},
		{"mcpServers not an object", `{"mcpServers":["` + secret + `"]}`, "", "mcpServers"},
		{"not json", `{"mcpServers": ` + secret, "", ""},
		{"not an object", `["` + secret + `"]`, "", ""},
		{"empty file", ``, "", ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg, err := config.Parse([]byte(tc.json))
			if err == nil {
				t.Fatalf("Parse succeeded, want error; cfg=%+v", cfg)
			}
			if strings.Contains(err.Error(), secret) {
				t.Fatalf("error leaks a config value: %v", err)
			}
			var ce *config.Error
			if !errors.As(err, &ce) {
				t.Fatalf("error is %T, want a *config.Error somewhere in it: %v", err, err)
			}
			if tc.wantField == "" && tc.wantServer == "" {
				return // file-level syntax problem: only the no-leak check applies
			}
			if !hasError(err, tc.wantServer, tc.wantField) {
				t.Fatalf("no error for server %q field %q in: %v", tc.wantServer, tc.wantField, err)
			}
			if tc.wantServer != "" && !strings.Contains(err.Error(), tc.wantServer) {
				t.Errorf("error does not name the Server %q: %v", tc.wantServer, err)
			}
			if tc.wantField != "" && !strings.Contains(err.Error(), tc.wantField) {
				t.Errorf("error does not name the field %q: %v", tc.wantField, err)
			}
		})
	}
}

// hasError walks a joined error for a *config.Error with this Server and Field.
func hasError(err error, server, field string) bool {
	if j, ok := err.(interface{ Unwrap() []error }); ok {
		return slices.ContainsFunc(j.Unwrap(), func(e error) bool { return hasError(e, server, field) })
	}
	var ce *config.Error
	return errors.As(err, &ce) && ce.Server == server && ce.Field == field
}

func TestParseReportsEveryInvalidEntry(t *testing.T) {
	_, err := config.Parse([]byte(`{"mcpServers":{"a":{},"b":{"command":"x","lazyMcpProxy":{"idle":"0s"}}}}`))
	if err == nil {
		t.Fatal("want error")
	}
	if !hasError(err, "a", "command") || !hasError(err, "b", "lazyMcpProxy.idle") {
		t.Fatalf("want both entries reported, got: %v", err)
	}
}

func TestParseDefaults(t *testing.T) {
	cfg, err := config.Parse([]byte(`{"mcpServers":{"b":{"command":"cmd-b"},"a":{"command":"cmd-a","args":["1","2"],"env":{"K":"V"}}}}`))
	if err != nil {
		t.Fatal(err)
	}
	if got := names(cfg.Servers); !slices.Equal(got, []string{"a", "b"}) {
		t.Fatalf("servers = %v, want sorted [a b]", got)
	}
	a, ok := cfg.Lookup("a")
	if !ok {
		t.Fatal("Lookup(a) not found")
	}
	if a.Command != "cmd-a" || !slices.Equal(a.Args.Reveal(), []string{"1", "2"}) || a.Env.Reveal()["K"] != "V" {
		t.Errorf("unexpected server: command=%q args=%v env=%v", a.Command, a.Args.Reveal(), a.Env.Reveal())
	}
	if !a.Enabled || !a.Lazy || a.Resident() {
		t.Errorf("want enabled, lazy, not resident; got enabled=%v lazy=%v", a.Enabled, a.Lazy)
	}
	if a.Idle != 10*time.Minute || a.StartTimeout != 30*time.Second || a.CacheMaxAge != 24*time.Hour {
		t.Errorf("defaults = idle %v start %v cache %v, want 10m 30s 24h", a.Idle, a.StartTimeout, a.CacheMaxAge)
	}
	if len(cfg.Warnings) != 0 {
		t.Errorf("unexpected warnings: %v", cfg.Warnings)
	}
}

func TestParseOptionPrecedence(t *testing.T) {
	cfg, err := config.Parse([]byte(`{
	  "lazyMcpProxy": {"idle": "2m", "startTimeout": "5s", "cacheMaxAge": "1h"},
	  "mcpServers": {
	    "inherits": {"command": "x"},
	    "overrides": {"command": "x", "lazyMcpProxy": {"idle": "90s", "cacheMaxAge": "2h"}},
	    "stdio":     {"command": "x", "type": "stdio"}
	  }
	}`))
	if err != nil {
		t.Fatal(err)
	}
	in, _ := cfg.Lookup("inherits")
	if in.Idle != 2*time.Minute || in.StartTimeout != 5*time.Second || in.CacheMaxAge != time.Hour {
		t.Errorf("inherits: %v %v %v", in.Idle, in.StartTimeout, in.CacheMaxAge)
	}
	ov, _ := cfg.Lookup("overrides")
	if ov.Idle != 90*time.Second || ov.StartTimeout != 5*time.Second || ov.CacheMaxAge != 2*time.Hour {
		t.Errorf("overrides: %v %v %v", ov.Idle, ov.StartTimeout, ov.CacheMaxAge)
	}
}

func TestParseResidentAndIdleWarning(t *testing.T) {
	cfg, err := config.Parse([]byte(`{
	  "lazyMcpProxy": {"idle": "2m"},
	  "mcpServers": {
	    "plain":    {"command": "x", "lazyMcpProxy": {"lazy": false}},
	    "withidle": {"command": "x", "env": {"K": "` + secret + `"}, "lazyMcpProxy": {"lazy": false, "idle": "1m"}},
	    "lazy":     {"command": "x", "lazyMcpProxy": {"lazy": true}}
	  }
	}`))
	if err != nil {
		t.Fatal(err)
	}
	for name, wantResident := range map[string]bool{"plain": true, "withidle": true, "lazy": false} {
		s, _ := cfg.Lookup(name)
		if s.Resident() != wantResident {
			t.Errorf("%s: Resident() = %v, want %v", name, s.Resident(), wantResident)
		}
	}
	// Only the Server that sets its own idle gets a warning; a top-level
	// default idle does not. Warnings name the Server, never a value.
	if len(cfg.Warnings) != 1 || !strings.Contains(cfg.Warnings[0], "withidle") || strings.Contains(cfg.Warnings[0], secret) {
		t.Errorf("warnings = %v, want exactly one naming withidle", cfg.Warnings)
	}
}

func TestParseDisabledAndUnknownKeys(t *testing.T) {
	cfg, err := config.Parse([]byte(`{
	  "futureTopLevel": 1,
	  "mcpServers": {
	    "on":  {"command": "x", "somethingElse": {"a": 1}, "transportType": "stdio"},
	    "off": {"command": "y", "enabled": false}
	  }
	}`))
	if err != nil {
		t.Fatal(err)
	}
	if got := names(cfg.Enabled()); !slices.Equal(got, []string{"on"}) {
		t.Errorf("Enabled() = %v, want [on]", got)
	}
	if _, ok := cfg.Lookup("off"); ok {
		t.Error("Lookup must not find a disabled Server")
	}
	if _, ok := cfg.Lookup("missing"); ok {
		t.Error("Lookup found a Server that does not exist")
	}
	if len(cfg.Servers) != 2 {
		t.Errorf("Servers keeps disabled entries; got %d", len(cfg.Servers))
	}
}

func TestLoad(t *testing.T) {
	dir := t.TempDir()
	good := filepath.Join(dir, "servers.json")
	if err := os.WriteFile(good, []byte(`{"mcpServers":{"a":{"command":"x"}}}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := config.Load(good); err != nil {
		t.Fatalf("Load: %v", err)
	}
	if _, err := config.Load(filepath.Join(dir, "nope.json")); err == nil {
		t.Fatal("Load of a missing file must fail")
	}
}

// Args and Env render as [redacted] through every formatting path.
func TestArgsAndEnvAreRedacted(t *testing.T) {
	cfg, err := config.Parse([]byte(`{"mcpServers":{"a":{"command":"run","args":["--token","` + secret + `"],"env":{"API_KEY":"` + secret + `"}}}}`))
	if err != nil {
		t.Fatal(err)
	}
	s, _ := cfg.Lookup("a")

	var outputs []string
	for _, v := range []any{s, *s, s.Args, s.Env, cfg, *cfg} {
		for _, verb := range []string{"%v", "%+v", "%#v", "%s", "%q", "%d"} {
			outputs = append(outputs, fmt.Sprintf(verb, v))
		}
	}
	for _, v := range []any{s, *s, s.Args, s.Env, cfg, *cfg, map[string]any{"s": s}} {
		b, err := json.Marshal(v)
		if err != nil {
			t.Fatal(err)
		}
		outputs = append(outputs, string(b))
	}
	var buf bytes.Buffer
	for _, h := range []slog.Handler{slog.NewTextHandler(&buf, nil), slog.NewJSONHandler(&buf, nil)} {
		l := slog.New(h)
		l.Info("m", "server", s, "args", s.Args, "env", s.Env, "cfg", cfg)
		l.Info("m", slog.Group("g", slog.Any("args", s.Args)))
	}
	outputs = append(outputs, buf.String())

	for _, out := range outputs {
		if strings.Contains(out, secret) || strings.Contains(out, "--token") || strings.Contains(out, "API_KEY") {
			t.Errorf("config value leaked: %s", out)
		}
	}
	if got := fmt.Sprint(s.Args); got != "[redacted]" {
		t.Errorf("Sprint(Args) = %q, want [redacted]", got)
	}
	if got := fmt.Sprint(s.Env); got != "[redacted]" {
		t.Errorf("Sprint(Env) = %q, want [redacted]", got)
	}
	if !strings.Contains(buf.String(), "[redacted]") {
		t.Errorf("log output should contain [redacted]: %s", buf.String())
	}
	// What a log line may say about a Server: argv[0] and the arg count.
	if got := buf.String(); !strings.Contains(got, "run") || !strings.Contains(got, "2") {
		t.Errorf("log output should name argv[0] and the arg count: %s", got)
	}
}

func TestBackendEnv(t *testing.T) {
	cfg, err := config.Parse([]byte(`{"mcpServers":{"a":{"command":"x","env":{"API_KEY":"k","PATH":"/override"}}}}`))
	if err != nil {
		t.Fatal(err)
	}
	s, _ := cfg.Lookup("a")
	parent := []string{
		"HOME=/home/joe", "LOGNAME=joe", "PATH=/usr/bin", "SHELL=/bin/zsh", "TERM=xterm", "USER=joe",
		"PORT=1234", "PITCHFORK_ID=abc", "SECRET_TOKEN=nope",
	}
	got := s.BackendEnv(parent)
	want := []string{"API_KEY=k", "HOME=/home/joe", "LOGNAME=joe", "PATH=/override", "SHELL=/bin/zsh", "TERM=xterm", "USER=joe"}
	slices.Sort(got)
	if !slices.Equal(got, want) {
		t.Errorf("BackendEnv = %v, want %v", got, want)
	}

	// Values starting with "()" (exported bash functions) are dropped.
	got = s.BackendEnv([]string{"HOME=/h", "SHELL=() { :; }"})
	slices.Sort(got)
	if want := []string{"API_KEY=k", "HOME=/h", "PATH=/override"}; !slices.Equal(got, want) {
		t.Errorf("BackendEnv = %v, want %v", got, want)
	}

	// ${VAR} is never expanded.
	cfg, _ = config.Parse([]byte(`{"mcpServers":{"a":{"command":"x","env":{"K":"${HOME}"}}}}`))
	s, _ = cfg.Lookup("a")
	if !slices.Contains(s.BackendEnv([]string{"HOME=/h"}), "K=${HOME}") {
		t.Error("env values must not be expanded")
	}
}

func names(ss []*config.Server) []string {
	var out []string
	for _, s := range ss {
		out = append(out, s.Name)
	}
	return out
}

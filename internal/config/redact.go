package config

import (
	"fmt"
	"log/slog"
)

// Redacted is what a Server's args and env render as in every log line,
// formatted string and JSON document. Standing rule: never log or record
// config args or env values.
const Redacted = "[redacted]"

// Args is a Server's argument list. It prints as [redacted] through slog,
// fmt and JSON; Reveal returns the real values for launching a Backend.
type Args []string

// Reveal returns the real arguments. Only the Backend launcher should call it.
func (a Args) Reveal() []string { return []string(a) }

func (Args) LogValue() slog.Value         { return slog.StringValue(Redacted) }
func (Args) String() string               { return Redacted }
func (Args) GoString() string             { return Redacted }
func (Args) Format(f fmt.State, _ rune)   { _, _ = f.Write([]byte(Redacted)) }
func (Args) MarshalText() ([]byte, error) { return []byte(Redacted), nil }
func (Args) MarshalJSON() ([]byte, error) { return []byte(`"` + Redacted + `"`), nil }

// Env is a Server's configured environment. It prints as [redacted] through
// slog, fmt and JSON; Reveal returns the real values for launching a Backend.
type Env map[string]string

// Reveal returns the real environment. Only the Backend launcher should call it.
func (e Env) Reveal() map[string]string { return map[string]string(e) }

func (Env) LogValue() slog.Value         { return slog.StringValue(Redacted) }
func (Env) String() string               { return Redacted }
func (Env) GoString() string             { return Redacted }
func (Env) Format(f fmt.State, _ rune)   { _, _ = f.Write([]byte(Redacted)) }
func (Env) MarshalText() ([]byte, error) { return []byte(Redacted), nil }
func (Env) MarshalJSON() ([]byte, error) { return []byte(`"` + Redacted + `"`), nil }

// String, GoString and Format keep a Server's args and env out of any fmt
// verb, including the bad-verb path that bypasses field formatters.
func (s *Server) String() string {
	return fmt.Sprintf("Server{name=%s command=%s arg_count=%d args=%s env=%s}", s.Name, s.Command, len(s.Args), Redacted, Redacted)
}
func (s *Server) GoString() string           { return s.String() }
func (s *Server) Format(f fmt.State, _ rune) { _, _ = f.Write([]byte(s.String())) }

// String, GoString and Format render a Config as its Server names only.
func (c *Config) String() string {
	names := make([]string, 0, len(c.Servers))
	for _, s := range c.Servers {
		names = append(names, s.Name)
	}
	return fmt.Sprintf("Config{servers=%v}", names)
}
func (c *Config) GoString() string           { return c.String() }
func (c *Config) Format(f fmt.State, _ rune) { _, _ = f.Write([]byte(c.String())) }

// LogValue is what a log line says about a Server: its name, argv[0] and the
// number of arguments, never the arguments or the environment.
func (s *Server) LogValue() slog.Value {
	return slog.GroupValue(
		slog.String("name", s.Name),
		slog.String("command", s.Command),
		slog.Int("arg_count", len(s.Args)),
		slog.Any("args", s.Args),
		slog.Any("env", s.Env),
		slog.Bool("resident", s.Resident()),
	)
}

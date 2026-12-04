package cache_test

import (
	"bytes"
	"encoding/json"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/JoeKarow/lazy-mcp-proxy/internal/cache"
	"github.com/JoeKarow/lazy-mcp-proxy/internal/config"
)

const proto = "2025-06-18"

func server(t *testing.T, name, command string, args []string, env map[string]string) *config.Server {
	t.Helper()
	entry := map[string]any{"command": command}
	if args != nil { // config rejects null
		entry["args"] = args
	}
	if env != nil {
		entry["env"] = env
	}
	raw, err := json.Marshal(map[string]any{"mcpServers": map[string]any{name: entry}})
	if err != nil {
		t.Fatal(err)
	}
	cfg, err := config.Parse(raw)
	if err != nil {
		t.Fatal(err)
	}
	return cfg.Servers[0]
}

func open(t *testing.T, dir string) (*cache.Store, *bytes.Buffer) {
	t.Helper()
	var logs bytes.Buffer
	st, err := cache.Open(dir, slog.New(slog.NewTextHandler(&logs, nil)))
	if err != nil {
		t.Fatal(err)
	}
	return st, &logs
}

func TestKeyFollowsTheExactLaunch(t *testing.T) {
	st, _ := open(t, t.TempDir())
	base := st.Key(server(t, "s", "cmd", []string{"a"}, map[string]string{"K": "v"}), proto)
	same := st.Key(server(t, "s", "cmd", []string{"a"}, map[string]string{"K": "v"}), proto)
	if base != same {
		t.Fatal("the same launch must give the same key")
	}
	for name, other := range map[string]string{
		"name":     st.Key(server(t, "t", "cmd", []string{"a"}, map[string]string{"K": "v"}), proto),
		"command":  st.Key(server(t, "s", "cmd2", []string{"a"}, map[string]string{"K": "v"}), proto),
		"arg":      st.Key(server(t, "s", "cmd", []string{"b"}, map[string]string{"K": "v"}), proto),
		"env":      st.Key(server(t, "s", "cmd", []string{"a"}, map[string]string{"K": "w"}), proto),
		"env name": st.Key(server(t, "s", "cmd", []string{"a"}, map[string]string{"L": "v"}), proto),
		"protocol": st.Key(server(t, "s", "cmd", []string{"a"}, map[string]string{"K": "v"}), "2099-01-01"),
	} {
		if other == base {
			t.Errorf("changing the %s must change the key", name)
		}
	}
	// A different install (different salt) cannot reproduce the key.
	st2, _ := open(t, t.TempDir())
	if st2.Key(server(t, "s", "cmd", []string{"a"}, map[string]string{"K": "v"}), proto) == base {
		t.Error("keys must be salted per install")
	}
}

func TestSaltPersistsAcrossOpens(t *testing.T) {
	dir := t.TempDir()
	srv := server(t, "s", "cmd", nil, nil)
	a, _ := open(t, dir)
	b, _ := open(t, dir)
	if a.Key(srv, proto) != b.Key(srv, proto) {
		t.Fatal("reopening the same dir must keep the salt")
	}
}

func TestSaveLoadKeepsUnknownFieldsAndTimestamps(t *testing.T) {
	st, _ := open(t, t.TempDir())
	key := st.Key(server(t, "s", "cmd", nil, nil), proto)
	at := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	in := &cache.Entry{
		Initialize:    json.RawMessage(`{"protocolVersion":"2025-06-18","x-unknown":{"a":[1,2]},"capabilities":{"tools":{}}}`),
		InitializedAt: at,
		Lists: map[string]cache.List{
			"tools/list":   {Result: json.RawMessage(`{"tools":[]}`), At: at.Add(time.Minute)},
			"prompts/list": {Uncacheable: true, At: at},
		},
	}
	if err := st.Save(key, in); err != nil {
		t.Fatal(err)
	}
	out := st.Load(key, "s")
	if out == nil {
		t.Fatal("entry not found after Save")
	}
	var a, b any
	_ = json.Unmarshal(in.Initialize, &a)
	_ = json.Unmarshal(out.Initialize, &b)
	if fmt.Sprint(a) != fmt.Sprint(b) || !strings.Contains(string(out.Initialize), "x-unknown") {
		t.Errorf("initialize result changed: %s", out.Initialize)
	}
	if !out.InitializedAt.Equal(at) || !out.Lists["tools/list"].At.Equal(at.Add(time.Minute)) {
		t.Errorf("timestamps changed: %+v", out)
	}
	if !out.Lists["prompts/list"].Uncacheable {
		t.Error("uncacheable marker lost")
	}
}

func TestStorageModes(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "nested", "lazy-mcp-proxy")
	st, _ := open(t, dir)
	key := st.Key(server(t, "s", "cmd", nil, nil), proto)
	if err := st.Save(key, &cache.Entry{Initialize: json.RawMessage(`{}`)}); err != nil {
		t.Fatal(err)
	}
	fi, err := os.Stat(dir)
	if err != nil {
		t.Fatalf("stat dir: %v", err)
	}
	if got := fi.Mode().Perm(); got != 0o700 {
		t.Errorf("dir mode = %v, want 0700", got)
	}
	files, _ := filepath.Glob(filepath.Join(dir, "*"))
	if len(files) == 0 {
		t.Fatal("no files written")
	}
	for _, f := range files {
		if fi, _ := os.Stat(f); fi.Mode().Perm() != 0o600 {
			t.Errorf("%s mode = %v, want 0600", f, fi.Mode().Perm())
		}
	}
}

func TestCorruptEntryCountsAsMissingAndWarnsWithoutSecrets(t *testing.T) {
	dir := t.TempDir()
	st, logs := open(t, dir)
	srv := server(t, "my-server", "cmd", []string{"--token=hunter2"}, map[string]string{"K": "hunter2"})
	key := st.Key(srv, proto)
	if err := os.WriteFile(filepath.Join(dir, key+".json"), []byte("{not json"), 0o600); err != nil {
		t.Fatal(err)
	}
	if got := st.Load(key, "my-server"); got != nil {
		t.Fatalf("corrupt entry loaded as %+v", got)
	}
	if !strings.Contains(logs.String(), "my-server") || strings.Contains(logs.String(), "hunter2") {
		t.Errorf("warning must name the Server and nothing secret: %q", logs.String())
	}
	if got := st.Load("deadbeef", "my-server"); got != nil {
		t.Error("an absent entry must load as nil")
	}
}

func TestConcurrentFirstOpensShareOneSalt(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	srv := server(t, "s", "cmd", nil, nil)
	const n = 16
	keys := make([]string, n)
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := range n {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			st, err := cache.Open(dir, slog.New(slog.DiscardHandler))
			if err != nil {
				t.Error(err)
				return
			}
			keys[i] = st.Key(srv, proto)
		}()
	}
	close(start)
	wg.Wait()
	for i, k := range keys {
		if k != keys[0] {
			t.Fatalf("open %d got a different salt than open 0", i)
		}
	}
}

func TestOpenTightensAnExistingDirectory(t *testing.T) {
	t.Parallel()
	dir := filepath.Join(t.TempDir(), "lazy-mcp-proxy")
	if err := os.Mkdir(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(dir, 0o777); err != nil { // bypass the umask
		t.Fatal(err)
	}
	open(t, dir)
	fi, err := os.Stat(dir)
	if err != nil {
		t.Fatalf("stat dir: %v", err)
	}
	if got := fi.Mode().Perm(); got != 0o700 {
		t.Errorf("dir mode = %v, want 0700", got)
	}
}

func TestOldFormatEntryCountsAsMissing(t *testing.T) {
	dir := t.TempDir()
	st, _ := open(t, dir)
	key := st.Key(server(t, "s", "cmd", nil, nil), proto)
	if err := os.WriteFile(filepath.Join(dir, key+".json"), []byte(`{"format":0,"initialize":{}}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if st.Load(key, "s") != nil {
		t.Fatal("an old-format entry must count as missing")
	}
}

func TestPruneDeletesEntriesOfNoConfiguredServer(t *testing.T) {
	dir := t.TempDir()
	st, _ := open(t, dir)
	keep := st.Key(server(t, "a", "cmd", nil, nil), proto)
	drop := st.Key(server(t, "b", "cmd", nil, nil), proto)
	for _, k := range []string{keep, drop} {
		if err := st.Save(k, &cache.Entry{Initialize: json.RawMessage(`{}`)}); err != nil {
			t.Fatal(err)
		}
	}
	st.Prune(map[string]bool{keep: true})
	if st.Load(keep, "a") == nil {
		t.Error("the configured Server's entry was deleted")
	}
	if _, err := os.Stat(filepath.Join(dir, drop+".json")); !os.IsNotExist(err) {
		t.Error("the orphan entry survived Prune")
	}
	// The salt is not an entry: Prune must leave it, or every key changes.
	again, _ := open(t, dir)
	if again.Key(server(t, "a", "cmd", nil, nil), proto) != keep {
		t.Error("Prune deleted the salt")
	}
}

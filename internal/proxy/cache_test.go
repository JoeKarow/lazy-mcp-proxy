package proxy_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// clock is a settable offset on the real clock, for expiring Cache entries.
type clock struct {
	mu  sync.Mutex
	off time.Duration
}

func (c *clock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return time.Now().Add(c.off)
}

func (c *clock) Advance(d time.Duration) {
	c.mu.Lock()
	c.off += d
	c.mu.Unlock()
}

func listTools(t *testing.T, cs *mcp.ClientSession) []string {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	var names []string
	for tool, err := range cs.Tools(ctx, nil) {
		if err != nil {
			t.Fatalf("tools/list: %v", err)
		}
		names = append(names, tool.Name)
	}
	return names
}

// hasTool reports whether a Server lists the named tool.
func hasTool(t *testing.T, cs *mcp.ClientSession, name string) bool {
	t.Helper()
	return slices.Contains(listTools(t, cs), name)
}

// rawCall sends one request with no params on an existing Session.
func (h *harness) rawCall(name, session, method string) rawResponse {
	h.t.Helper()
	body := fmt.Sprintf(`{"jsonrpc":"2.0","id":2,"method":%q}`, method)
	return h.raw(http.MethodPost, name, map[string]string{"Mcp-Session-Id": session}, body)
}

// fillAndReap connects once, lists tools, and waits for the Backend's process
// group to be gone, leaving a Cache entry and no Backend.
func fillAndReap(t *testing.T, h *harness, name string) []string {
	t.Helper()
	cs := h.Connect(name)
	tools := listTools(t, cs)
	start := waitStarts(t, h, name, 1)[0]
	_ = cs.Close()
	waitGone(t, start.Pgid, 10*time.Second)
	return tools
}

func cacheFiles(t *testing.T, dir string) []string {
	t.Helper()
	files, err := filepath.Glob(filepath.Join(dir, "*.json"))
	if err != nil {
		t.Fatal(err)
	}
	return files
}

func TestCachedInitializeAndListNeedNoBackendAfterAReap(t *testing.T) {
	t.Parallel()
	h := startProxy(t, map[string]fakeSpec{"s": {Idle: reapIdle}})
	tools := fillAndReap(t, h, "s")
	if len(tools) == 0 {
		t.Fatal("no tools listed on the fill")
	}
	cs := h.Connect("s") // initialize
	again := listTools(t, cs)
	if strings.Join(again, ",") != strings.Join(tools, ",") {
		t.Errorf("cached tools = %v, want %v", again, tools)
	}
	wantStarts(t, h, "s", 1)
}

func TestCachedInitializeAndListNeedNoBackendInAFreshProxy(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	specs := map[string]fakeSpec{"s": {Idle: reapIdle}}
	first := startProxyIn(t, dir, specs)
	tools := fillAndReap(t, first, "s")
	first.Server.Close()
	first.Proxy.Close()

	second := startProxyIn(t, dir, specs)
	cs := second.Connect("s")
	if got := listTools(t, cs); strings.Join(got, ",") != strings.Join(tools, ",") {
		t.Errorf("tools = %v, want %v", got, tools)
	}
	wantStarts(t, second, "s", 1) // the pid log is shared: still only the first Start
}

func TestPingNeverStartsABackend(t *testing.T) {
	t.Parallel()
	h := startProxy(t, map[string]fakeSpec{"s": {Idle: reapIdle}})
	fillAndReap(t, h, "s")
	cs := h.Connect("s")
	if err := cs.Ping(context.Background(), nil); err != nil {
		t.Fatalf("ping: %v", err)
	}
	wantStarts(t, h, "s", 1)
}

func TestPromptsAreCachedWhenAdvertised(t *testing.T) {
	t.Parallel()
	h := startProxy(t, map[string]fakeSpec{"s": {Args: []string{"--prompts"}, Idle: reapIdle}})
	cs := h.Connect("s")
	if _, err := cs.ListPrompts(context.Background(), nil); err != nil {
		t.Fatal(err)
	}
	start := waitStarts(t, h, "s", 1)[0]
	_ = cs.Close()
	waitGone(t, start.Pgid, 10*time.Second)

	cs = h.Connect("s")
	res, err := cs.ListPrompts(context.Background(), nil)
	if err != nil || len(res.Prompts) != 1 || res.Prompts[0].Name != "greet" {
		t.Fatalf("cached prompts = %+v, err %v", res, err)
	}
	wantStarts(t, h, "s", 1)
}

func TestUnadvertisedListIsMethodNotFoundFromTheCache(t *testing.T) {
	t.Parallel()
	h := startProxy(t, map[string]fakeSpec{"s": {Idle: reapIdle}})
	fillAndReap(t, h, "s")
	sid := h.rawInitialize("s")
	for _, method := range []string{"prompts/list", "resources/list", "resources/templates/list"} {
		if r := h.rawCall("s", sid, method); r.RPCError() != -32601 {
			t.Errorf("%s: %+v, want error -32601", method, r.Message)
		}
	}
	wantStarts(t, h, "s", 1)
}

func TestCacheAnswersAreNotActivity(t *testing.T) {
	t.Parallel()
	h := startProxy(t, map[string]fakeSpec{"s": {Idle: "400ms"}})
	cs := h.Connect("s")
	listTools(t, cs)
	start := waitStarts(t, h, "s", 1)[0]
	// Cached answers keep coming; the Backend must still be Reaped on time.
	deadline := time.Now().Add(10 * time.Second)
	for syscall.Kill(-start.Pgid, 0) != syscall.ESRCH {
		if time.Now().After(deadline) {
			t.Fatal("cached answers kept the Backend alive")
		}
		listTools(t, cs)
		_ = cs.Ping(context.Background(), nil)
		time.Sleep(40 * time.Millisecond)
	}
	wantStarts(t, h, "s", 1)
}

func TestExpiredEntryWaitsForARefresh(t *testing.T) {
	t.Parallel()
	c := &clock{}
	h := startProxy(t, map[string]fakeSpec{"s": {Idle: reapIdle}}, withClock(c))
	fillAndReap(t, h, "s")

	c.Advance(25 * time.Hour) // past the 24 h default
	cs := h.Connect("s")      // returns only after the Refresh
	listTools(t, cs)
	wantStarts(t, h, "s", 2)

	// The Refresh made the entry fresh again.
	_ = cs.Close()
	waitGone(t, h.Starts("s")[1].Pgid, 10*time.Second)
	listTools(t, h.Connect("s"))
	wantStarts(t, h, "s", 2)
}

func TestExpiredEntryIsServedStaleWhenTheStartFails(t *testing.T) {
	t.Parallel()
	c := &clock{}
	h := startProxy(t, map[string]fakeSpec{"s": {Args: []string{"--fail-start-after", "1"}, Idle: reapIdle}}, withClock(c))
	tools := fillAndReap(t, h, "s")

	c.Advance(25 * time.Hour)
	cs := h.Connect("s")
	if got := listTools(t, cs); strings.Join(got, ",") != strings.Join(tools, ",") {
		t.Errorf("stale tools = %v, want %v", got, tools)
	}
	wantStarts(t, h, "s", 1) // the second Start failed before logging
}

func TestChangedArgOrEnvValueIsANewCacheEntry(t *testing.T) {
	t.Parallel()
	// Plain marker values, not credentials: the test only checks they never reach a cache file.
	const envValue, changedEnvValue = "env-value-marker-one", "env-value-marker-two"
	for name, changed := range map[string]fakeSpec{
		"arg": {Args: []string{"--tools", "1"}, Idle: reapIdle, Env: map[string]string{"PROBE": envValue}},
		"env": {Idle: reapIdle, Env: map[string]string{"PROBE": changedEnvValue}},
	} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			first := startProxyIn(t, dir, map[string]fakeSpec{"s": {Idle: reapIdle, Env: map[string]string{"PROBE": envValue}}})
			fillAndReap(t, first, "s")
			first.Server.Close()
			first.Proxy.Close()
			before := cacheFiles(t, first.CacheDir())
			if len(before) != 1 {
				t.Fatalf("%d cache files after one fill, want 1", len(before))
			}

			second := startProxyIn(t, dir, map[string]fakeSpec{"s": changed})
			second.Connect("s") // a new key has no entry: this Starts a Backend
			wantStarts(t, second, "s", 2)
			// The old entry matches no configured Server now, so proxy startup pruned it;
			// what remains is the changed launch's own entry.
			if after := cacheFiles(t, second.CacheDir()); len(after) != 1 || after[0] == before[0] {
				t.Errorf("cache files %v, want one new entry (was %v)", after, before)
			}
			filepath.Walk(second.CacheDir(), func(path string, info os.FileInfo, _ error) error {
				if info != nil && !info.IsDir() {
					data, _ := os.ReadFile(path)
					if strings.Contains(string(data), envValue) || strings.Contains(string(data), changedEnvValue) {
						t.Errorf("%s contains an env value", filepath.Base(path))
					}
				}
				return nil
			})
		})
	}
}

func TestPaginatedListIsForwardedNotCached(t *testing.T) {
	t.Parallel()
	h := startProxy(t, map[string]fakeSpec{"s": {Args: []string{"--tools", "3", "--page-size", "4"}, Idle: reapIdle}})
	first := listTools(t, h.Connect("s"))
	const want = fakeTools + 3 // plus --tools 3
	if len(first) != want {
		t.Fatalf("%d tools over the pages, want %d", len(first), want)
	}
	start := waitStarts(t, h, "s", 1)[0]
	waitGone(t, start.Pgid, 10*time.Second)

	cs := h.Connect("s") // initialize is cached
	wantStarts(t, h, "s", 1)
	if got := listTools(t, cs); len(got) != want {
		t.Fatalf("%d tools on the second listing, want %d", len(got), want)
	}
	wantStarts(t, h, "s", 2) // the list had to go to a Backend
}

func TestCorruptEntryIsTreatedAsMissingAndRewritten(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	specs := map[string]fakeSpec{"s": {Idle: reapIdle}}
	first := startProxyIn(t, dir, specs)
	fillAndReap(t, first, "s")
	first.Server.Close()
	first.Proxy.Close()
	files := cacheFiles(t, first.CacheDir())
	if len(files) != 1 {
		t.Fatalf("%d cache files, want 1", len(files))
	}
	if err := os.WriteFile(files[0], []byte("{corrupt"), 0o600); err != nil {
		t.Fatal(err)
	}

	second := startProxyIn(t, dir, specs)
	listTools(t, second.Connect("s"))
	wantStarts(t, second, "s", 2)
	data, err := os.ReadFile(files[0])
	if err != nil || !json.Valid(data) {
		t.Fatalf("entry was not rewritten: %v %q", err, data)
	}
	if !strings.Contains(second.Logs.String(), "cache entry unusable") {
		t.Error("no warning about the corrupt entry")
	}
}

func TestProxyStartupDeletesEntriesOfNoConfiguredServer(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	first := startProxyIn(t, dir, map[string]fakeSpec{"gone": {Idle: reapIdle}})
	fillAndReap(t, first, "gone")
	first.Server.Close()
	first.Proxy.Close()
	if len(cacheFiles(t, first.CacheDir())) != 1 {
		t.Fatal("no entry to orphan")
	}

	startProxyIn(t, dir, map[string]fakeSpec{"other": {Idle: reapIdle}})
	if n := len(cacheFiles(t, first.CacheDir())); n != 0 {
		t.Errorf("%d orphan cache files survived proxy startup", n)
	}
}

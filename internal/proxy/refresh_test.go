package proxy_test

import (
	"context"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// listWatcher is a client that counts the tools/list_changed it receives.
type listWatcher struct{ n atomic.Int64 }

func (w *listWatcher) client() *mcp.Client {
	return mcp.NewClient(&mcp.Implementation{Name: "watcher", Version: "0"}, &mcp.ClientOptions{
		ToolListChangedHandler: func(context.Context, *mcp.ToolListChangedRequest) { w.n.Add(1) },
	})
}

func (w *listWatcher) waitFor(t *testing.T, n int64) {
	t.Helper()
	eventually(t, "tools/list_changed", func() bool { return w.n.Load() >= n })
}

// cacheHolds reports whether any cache file mentions s.
func cacheHolds(t *testing.T, h *harness, s string) bool {
	t.Helper()
	for _, f := range cacheFiles(t, h.CacheDir()) {
		data, err := os.ReadFile(f)
		if err == nil && strings.Contains(string(data), s) {
			return true
		}
	}
	return false
}

func hasTool(t *testing.T, cs *mcp.ClientSession, name string) bool {
	t.Helper()
	res, err := cs.ListTools(context.Background(), nil)
	if err != nil {
		t.Fatalf("tools/list: %v", err)
	}
	for _, tool := range res.Tools {
		if tool.Name == name {
			return true
		}
	}
	return false
}

func TestListChangedFansOutToEverySession(t *testing.T) {
	t.Parallel()
	h := startProxy(t, map[string]fakeSpec{"s": {}})
	var a, b listWatcher
	csA := h.ConnectWith("s", a.client(), false)
	csB := h.ConnectWith("s", b.client(), false)
	h.waitStreams(2)

	callText(t, csA, "add_tool", map[string]any{"name": "extra"})
	a.waitFor(t, 1)
	b.waitFor(t, 1)

	if !hasTool(t, csA, "extra") || !hasTool(t, csB, "extra") {
		t.Error("a re-list does not show the added tool")
	}
	if !cacheHolds(t, h, "extra") {
		t.Error("the cache file does not hold the added tool")
	}
}

func TestSpuriousListChangedSendsNothing(t *testing.T) {
	t.Parallel()
	h := startProxy(t, map[string]fakeSpec{"s": {Args: []string{"--poke"}}})
	var w listWatcher
	cs := h.ConnectWith("s", w.client(), false)
	h.waitStreams(1)
	before := len(h.Records("s", "listing")) // the Refresh after the Start

	callText(t, cs, "poke", nil)
	// The proxy refetches the list itself, finds it unchanged and swallows it.
	eventually(t, "the proxy to refetch tools/list", func() bool { return len(h.Records("s", "listing")) > before })
	time.Sleep(200 * time.Millisecond) // stray-event window
	if n := w.n.Load(); n != 0 {
		t.Errorf("%d tools/list_changed for an unchanged list, want none", n)
	}
}

func TestChangeUnderAServerWithoutListChangedUpdatesSilently(t *testing.T) {
	t.Parallel()
	h := startProxy(t, map[string]fakeSpec{"s": {Args: []string{"--no-list-changed", "--grow"}, Idle: reapIdle}})
	var w listWatcher
	h.ConnectWith("s", w.client(), false)
	h.waitStreams(1)
	waitGone(t, waitStarts(t, h, "s", 1)[0].Pgid, 10*time.Second)

	// The second Start lists one more tool (grow_1). Its Refresh finds the
	// difference; the Server never declared tools.listChanged, so nobody is told.
	csB := h.Connect("s")
	if hasTool(t, csB, "grow_1") {
		t.Fatal("the cache already has the tool before the next Start")
	}
	callText(t, csB, "echo", map[string]any{"text": "x"})
	eventually(t, "the cache to learn the tool", func() bool { return cacheHolds(t, h, "grow_1") })
	time.Sleep(200 * time.Millisecond) // stray-event window
	if n := w.n.Load(); n != 0 {
		t.Errorf("%d tools/list_changed from a Server without listChanged, want none", n)
	}
	if !hasTool(t, csB, "grow_1") {
		t.Error("new answers do not show the tool")
	}
}

func TestRefreshAfterStartFansOutAChangedList(t *testing.T) {
	t.Parallel()
	h := startProxy(t, map[string]fakeSpec{"s": {Args: []string{"--grow"}, Idle: reapIdle}})
	var w listWatcher
	h.ConnectWith("s", w.client(), false)
	h.waitStreams(1)
	waitGone(t, waitStarts(t, h, "s", 1)[0].Pgid, 10*time.Second)

	cs := h.Connect("s")
	callText(t, cs, "echo", map[string]any{"text": "x"}) // Start 2 lists grow_1
	w.waitFor(t, 1)
	if !hasTool(t, cs, "grow_1") {
		t.Error("a re-list does not show the grown tool")
	}
}

func TestSlowListDuringRefreshDoesNotDelayTheTriggeringCall(t *testing.T) {
	t.Parallel()
	h := startProxy(t, map[string]fakeSpec{"s": {Args: []string{"--slow-list", "3s", "--slow-list-after", "1"}, Idle: reapIdle}})
	fillAndReap(t, h, "s")

	cs := h.Connect("s") // cached: no Backend yet
	callText(t, cs, "echo", map[string]any{"text": "hi"})
	// The call has returned; the Refresh's tools/list is still in the Backend.
	h.waitRecords("s", "listing", 2)
	if got := len(h.Records("s", "listed")); got != 1 {
		t.Errorf("%d tools/list answered, want only the first process's", got)
	}
}

func TestListThatErrorsOnRefreshKeepsItsLastGoodValue(t *testing.T) {
	t.Parallel()
	h := startProxy(t, map[string]fakeSpec{"s": {Args: []string{"--fail-list-after", "1"}, Idle: reapIdle}})
	tools := fillAndReap(t, h, "s")

	cs := h.Connect("s")
	callText(t, cs, "echo", map[string]any{"text": "hi"}) // Start 2: its Refresh's tools/list errors
	h.waitLog("list refresh failed")
	if got := listTools(t, cs); strings.Join(got, ",") != strings.Join(tools, ",") {
		t.Errorf("tools after a failed Refresh = %v, want %v", got, tools)
	}
}

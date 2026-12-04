package proxy_test

import (
	"context"
	"os"
	"strings"
	"sync/atomic"
	"testing"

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

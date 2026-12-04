package proxy_test

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/JoeKarow/lazy-mcp-proxy/internal/proxy"
)

// serverStatus is one entry of /status's servers map. Pointers and RawMessage
// tell an absent key from a zero value.
type serverStatus struct {
	State     string          `json:"state"`
	Resident  bool            `json:"resident"`
	Pid       *int            `json:"pid"`
	Sessions  int             `json:"sessions"`
	InFlight  int             `json:"in_flight"`
	LastUsed  json.RawMessage `json:"last_used"`
	LastError *string         `json:"last_error"`
	RetryAt   *string         `json:"retry_at"`
}

type statusBody struct {
	Active  int                     `json:"active_sse_connections"`
	Servers map[string]serverStatus `json:"servers"`
}

func (h *harness) status() statusBody {
	h.t.Helper()
	resp, err := http.Get(h.Server.URL + "/status")
	if err != nil {
		h.t.Fatal(err)
	}
	defer resp.Body.Close()
	var st statusBody
	if err := json.NewDecoder(resp.Body).Decode(&st); err != nil {
		h.t.Fatal(err)
	}
	return st
}

func (h *harness) waitStatus(what string, cond func(statusBody) bool) statusBody {
	h.t.Helper()
	var st statusBody
	eventually(h.t, what, func() bool { st = h.status(); return cond(st) })
	return st
}

func TestStatusServersMapOmitsDisabledAndHidesConfig(t *testing.T) {
	t.Parallel()
	p := newProxy(t, proxy.Options{})
	rec := do(p, http.MethodGet, "/status", nil)
	var got struct {
		Servers map[string]map[string]any `json:"servers"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	if len(got.Servers) != 2 || got.Servers["alpha"] == nil || got.Servers["beta"] == nil {
		t.Fatalf("servers = %v, want alpha and beta only", got.Servers)
	}
	if strings.Contains(rec.Body.String(), secret) || strings.Contains(rec.Body.String(), "--token") {
		t.Errorf("/status leaks config: %s", rec.Body)
	}
	if got.Servers["alpha"]["state"] != "stopped" || got.Servers["alpha"]["resident"] != false {
		t.Errorf("alpha = %v, want stopped, not resident", got.Servers["alpha"])
	}
}

func TestStatusFollowsAServerThroughACallAndAReap(t *testing.T) {
	t.Parallel()
	h := startProxy(t, map[string]fakeSpec{"s": {Idle: reapIdle}})
	st := h.status().Servers["s"]
	if st.State != "stopped" || st.Pid != nil || st.Sessions != 0 || st.InFlight != 0 || string(st.LastUsed) != "null" || st.LastError != nil || st.RetryAt != nil {
		t.Fatalf("before any use: %+v", st)
	}

	cs := h.Connect("s")
	callText(t, cs, "echo", map[string]any{"text": "hi"})
	start := waitStarts(t, h, "s", 1)[0]
	st = h.status().Servers["s"]
	if st.State != "running" || st.Pid == nil || *st.Pid != start.Pid {
		t.Fatalf("after a call: %+v, want running with pid %d", st, start.Pid)
	}
	if st.Sessions != 1 {
		t.Errorf("sessions = %d, want 1", st.Sessions)
	}
	var lastUsed string
	if err := json.Unmarshal(st.LastUsed, &lastUsed); err != nil {
		t.Fatalf("last_used %s: %v", st.LastUsed, err)
	}
	if _, err := time.Parse(time.RFC3339Nano, lastUsed); err != nil {
		t.Errorf("last_used %q is not in api_last_activity's format: %v", lastUsed, err)
	}

	waitGone(t, start.Pgid, 10*time.Second)
	st = h.waitStatus("stopped after the Reap", func(b statusBody) bool { return b.Servers["s"].State == "stopped" }).Servers["s"]
	if st.Pid != nil || st.LastError != nil || st.RetryAt != nil {
		t.Errorf("after the Reap: %+v, want no pid, no error", st)
	}
	if string(st.LastUsed) == "null" || st.Sessions != 1 {
		t.Errorf("after the Reap: last_used %s, sessions %d; want it kept and the Session still open", st.LastUsed, st.Sessions)
	}
}

func TestStatusShowsBackoffWithErrorAndRetryAt(t *testing.T) {
	t.Parallel()
	h := startProxy(t, map[string]fakeSpec{"bad": {Args: []string{"--fail-start"}}}, withBackoff(time.Minute, time.Minute))
	h.raw(http.MethodPost, "bad", nil, initializeBody)
	st := h.waitStatus("backoff", func(b statusBody) bool { return b.Servers["bad"].State == "backoff" }).Servers["bad"]
	if st.LastError == nil || *st.LastError == "" {
		t.Errorf("last_error = %v, want the failed Start's reason", st.LastError)
	}
	if st.RetryAt == nil {
		t.Fatal("retry_at missing")
	}
	at, err := time.Parse(time.RFC3339Nano, *st.RetryAt)
	if left := time.Until(at); err != nil || left < 30*time.Second || left > time.Minute {
		t.Errorf("retry_at = %q (%v), want about a minute ahead", *st.RetryAt, err)
	}
	if st.Pid != nil {
		t.Errorf("pid %d in backoff", *st.Pid)
	}
}

func TestStatusCountsSessionsInFlightAndStreams(t *testing.T) {
	t.Parallel()
	h := startProxy(t, map[string]fakeSpec{"s": {}}, withCancelGrace(time.Minute))
	a, b := h.Connect("s"), h.Connect("s")
	h.waitStreams(2)
	st := h.waitStatus("two idle Sessions, nothing In flight", func(b statusBody) bool {
		return b.Servers["s"].Sessions == 2 && b.Servers["s"].InFlight == 0
	})
	if st.Active != 2 {
		t.Fatalf("active_sse_connections = %d, want 2", st.Active)
	}

	ctx, cancel := context.WithCancel(context.Background())
	call := callAsync(ctx, a, toolCall("sleep", map[string]any{"ms": 60000}))
	h.waitRecords("s", "running", 1)
	st = h.status()
	if st.Active != 2 || st.Servers["s"].InFlight != 1 || st.Servers["s"].Sessions != 2 {
		t.Fatalf("with a running sleep: active %d, %+v; want 2 streams, 1 in flight, 2 sessions", st.Active, st.Servers["s"])
	}
	cancel()
	<-call
	h.waitStatus("in flight back to 0", func(b statusBody) bool { return b.Servers["s"].InFlight == 0 })

	_ = b.Close()
	h.waitStatus("one Session and one stream left", func(b statusBody) bool {
		return b.Servers["s"].Sessions == 1 && b.Active == 1
	})
}

func TestPollingStatusAndHealthzNeverStartsABackend(t *testing.T) {
	t.Parallel()
	h := startProxy(t, map[string]fakeSpec{"s": {}, "t": {}})
	for range 20 {
		h.status()
		for _, n := range []string{"s", "t"} {
			resp, err := http.Get(h.Server.URL + "/servers/" + n + "/healthz")
			if err != nil {
				t.Fatal(err)
			}
			resp.Body.Close()
		}
	}
	time.Sleep(300 * time.Millisecond) // proving nothing starts
	for _, n := range []string{"s", "t"} {
		if got := len(h.Starts(n)); got != 0 {
			t.Errorf("%s: %d Backend starts from polling", n, got)
		}
	}
	if st := h.status().Servers["s"]; st.State != "stopped" {
		t.Errorf("state = %s, want stopped", st.State)
	}
}

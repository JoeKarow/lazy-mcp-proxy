package proxy

import (
	"encoding/json"
	"slices"
	"testing"

	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
)

func sorted(s []string) []string {
	s = slices.Clone(s)
	slices.Sort(s)
	return s
}

func TestReplaySubscribeRefcount(t *testing.T) {
	type step struct {
		op       string // subscribe, unsubscribe, resolve, remove
		sid, uri string
		fail     bool // resolve: the Backend refused
		// expected
		action subscribeAction // subscribe
		last   bool            // unsubscribe, resolve: the Backend must be unsubscribed
		lost   []string        // remove
	}
	tests := []struct {
		name  string
		steps []step
		// holders of uri "u" at the end
		holders []string
	}{
		{
			name: "first holder forwards, later ones are answered locally",
			steps: []step{
				{op: "subscribe", sid: "a", uri: "u", action: subForward},
				{op: "resolve", uri: "u"},
				{op: "subscribe", sid: "b", uri: "u", action: subHeld},
			},
			holders: []string{"a", "b"},
		},
		{
			name: "second subscriber while pending waits",
			steps: []step{
				{op: "subscribe", sid: "a", uri: "u", action: subForward},
				{op: "subscribe", sid: "b", uri: "u", action: subWait},
				{op: "resolve", uri: "u"},
			},
			holders: []string{"a", "b"},
		},
		{
			name: "a refused first subscribe leaves no holders and a later one forwards again",
			steps: []step{
				{op: "subscribe", sid: "a", uri: "u", action: subForward},
				{op: "subscribe", sid: "b", uri: "u", action: subWait},
				{op: "resolve", uri: "u", fail: true},
				{op: "subscribe", sid: "c", uri: "u", action: subForward},
			},
			holders: nil, // c is pending
		},
		{
			name: "unsubscribe reports only the last holder",
			steps: []step{
				{op: "subscribe", sid: "a", uri: "u", action: subForward},
				{op: "resolve", uri: "u"},
				{op: "subscribe", sid: "b", uri: "u", action: subHeld},
				{op: "unsubscribe", sid: "a", uri: "u", last: false},
				{op: "unsubscribe", sid: "a", uri: "u", last: false}, // not a holder any more
				{op: "unsubscribe", sid: "b", uri: "u", last: true},
			},
			holders: nil,
		},
		{
			name: "unsubscribe by a non-holder is nothing",
			steps: []step{
				{op: "subscribe", sid: "a", uri: "u", action: subForward},
				{op: "resolve", uri: "u"},
				{op: "unsubscribe", sid: "z", uri: "u", last: false},
			},
			holders: []string{"a"},
		},
		{
			name: "removeSession returns only URIs that lost their last holder",
			steps: []step{
				{op: "subscribe", sid: "a", uri: "u", action: subForward},
				{op: "resolve", uri: "u"},
				{op: "subscribe", sid: "b", uri: "u", action: subHeld},
				{op: "subscribe", sid: "a", uri: "v", action: subForward},
				{op: "resolve", uri: "v"},
				{op: "remove", sid: "a", lost: []string{"v"}},
			},
			holders: []string{"b"},
		},
		{
			name: "a Session that ends while its subscribe is pending is not added",
			steps: []step{
				{op: "subscribe", sid: "a", uri: "u", action: subForward},
				{op: "subscribe", sid: "b", uri: "u", action: subWait},
				{op: "remove", sid: "a"},
				{op: "resolve", uri: "u"},
			},
			holders: []string{"b"},
		},
		{
			name: "if every Session ended while pending the Backend is unsubscribed on resolve",
			steps: []step{
				{op: "subscribe", sid: "a", uri: "u", action: subForward},
				{op: "remove", sid: "a"},
				{op: "resolve", uri: "u", last: true},
			},
			holders: nil,
		},
		{
			name: "a failed resolve with nobody left needs no unsubscribe",
			steps: []step{
				{op: "subscribe", sid: "a", uri: "u", action: subForward},
				{op: "remove", sid: "a"},
				{op: "resolve", uri: "u", fail: true},
			},
			holders: nil,
		},
		{
			name: "unsubscribe while pending keeps the Session out",
			steps: []step{
				{op: "subscribe", sid: "a", uri: "u", action: subForward},
				{op: "subscribe", sid: "b", uri: "u", action: subWait},
				{op: "unsubscribe", sid: "b", uri: "u", last: false},
				{op: "resolve", uri: "u"},
			},
			holders: []string{"a"},
		},
		{
			name: "URIs are independent",
			steps: []step{
				{op: "subscribe", sid: "a", uri: "u", action: subForward},
				{op: "subscribe", sid: "a", uri: "v", action: subForward},
			},
			holders: nil, // both pending
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			r := newReplayState()
			var pend = map[string]*pendingSubscribe{}
			for i, st := range tc.steps {
				switch st.op {
				case "subscribe":
					got, p := r.subscribe(st.sid, st.uri)
					if got != st.action {
						t.Fatalf("step %d subscribe: action %v, want %v", i, got, st.action)
					}
					if p != nil {
						pend[st.uri] = p
					}
				case "unsubscribe":
					if got := r.unsubscribe(st.sid, st.uri); got != st.last {
						t.Fatalf("step %d unsubscribe: last %v, want %v", i, got, st.last)
					}
				case "resolve":
					var rerr error
					if st.fail {
						rerr = &jsonrpc.Error{Code: -1, Message: "no"}
					}
					if got := r.resolve(st.uri, rerr); got != st.last {
						t.Fatalf("step %d resolve: unsubscribe %v, want %v", i, got, st.last)
					}
					select {
					case <-pend[st.uri].done:
					default:
						t.Fatalf("step %d resolve: waiters not woken", i)
					}
					if (pend[st.uri].rerr != nil) != st.fail {
						t.Fatalf("step %d resolve: outcome %v, fail=%v", i, pend[st.uri].rerr, st.fail)
					}
				case "remove":
					if got := r.removeSession(st.sid); !slices.Equal(sorted(got), sorted(st.lost)) {
						t.Fatalf("step %d remove: lost %v, want %v", i, got, st.lost)
					}
				}
			}
			if got := r.holders("u"); !slices.Equal(sorted(got), sorted(tc.holders)) {
				t.Fatalf("holders of u: %v, want %v", got, tc.holders)
			}
		})
	}
}

func TestReplayResolveWithoutPendingIsNothing(t *testing.T) {
	r := newReplayState()
	if r.resolve("u", nil) {
		t.Fatal("resolve of an unknown URI asked for an unsubscribe")
	}
}

func TestReplaySnapshot(t *testing.T) {
	r := newReplayState()
	if level, uris := r.snapshot(); level != nil || len(uris) != 0 {
		t.Fatalf("empty snapshot: %s %v", level, uris)
	}
	r.setLevel(json.RawMessage(`{"level":"debug"}`))
	r.setLevel(json.RawMessage(`{"level":"info"}`)) // last writer wins
	r.subscribe("a", "held")
	r.resolve("held", nil)
	r.subscribe("a", "pending") // its request is with the Backend already
	level, uris := r.snapshot()
	if string(level) != `{"level":"info"}` {
		t.Fatalf("level %s", level)
	}
	if !slices.Equal(uris, []string{"held"}) {
		t.Fatalf("uris %v, want only the held one", uris)
	}
}

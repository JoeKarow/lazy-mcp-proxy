package proxy

import (
	"encoding/json"
	"fmt"
	"sync"

	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
)

// replayState is what a Reap or a crash makes a Backend forget and a Start
// restores (ADR 0004): the logging level and the resource subscriptions. The
// Backend is subscribed once per URI however many Sessions hold it, so the
// subscriptions are refcounted, and the state reports when the count goes from
// zero to one (the router forwards the subscribe) or back to zero (it
// unsubscribes the Backend). Holders are Session ids.
//
// The state has its own lock. It is never held while another lock is held or
// across I/O: the router acts on what the state returns.
type replayState struct {
	mu    sync.Mutex
	level json.RawMessage // the last logging/setLevel params
	subs  map[string]*subscription
}

// subscription is one URI: the Sessions that hold it, or, while the first
// subscribe is still with the Backend, the Sessions waiting on its outcome.
type subscription struct {
	holders map[string]struct{}
	pending *pendingSubscribe // non-nil until the first subscribe is answered
}

// pendingSubscribe is the first subscribe for a URI, forwarded to the Backend
// and not yet answered. Later subscribers share its outcome.
type pendingSubscribe struct {
	sessions map[string]struct{} // the first subscriber and those waiting, until they leave
	done     chan struct{}       // closed once resolved
	rerr     error               // the outcome, valid after done: nil is success
}

// subscribeAction is what a Session's resources/subscribe needs next.
type subscribeAction int

const (
	subForward subscribeAction = iota // first holder: forward to the Backend, then resolve
	subHeld                           // the URI is already held: the Session was added, answer {}
	subWait                           // the first subscribe is pending: wait for it and answer alike
)

func newReplayState() *replayState {
	return &replayState{subs: map[string]*subscription{}}
}

func (r *replayState) setLevel(params json.RawMessage) {
	r.mu.Lock()
	r.level = append(json.RawMessage(nil), params...) // the level is Backend-global: last writer wins
	r.mu.Unlock()
}

// snapshot is what a Start replays: the level (nil if never set) and the URIs
// the Backend must be subscribed to. A URI whose first subscribe is still
// pending is not in it: that request is with the Backend already.
func (r *replayState) snapshot() (level json.RawMessage, uris []string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for uri, sub := range r.subs {
		if sub.pending == nil {
			uris = append(uris, uri)
		}
	}
	return r.level, uris
}

// subscribe records sid as wanting uri. For subWait, the returned pending is
// what to wait on; it is nil otherwise.
func (r *replayState) subscribe(sid, uri string) (subscribeAction, *pendingSubscribe) {
	r.mu.Lock()
	defer r.mu.Unlock()
	sub := r.subs[uri]
	switch {
	case sub == nil:
		p := &pendingSubscribe{sessions: map[string]struct{}{sid: {}}, done: make(chan struct{})}
		r.subs[uri] = &subscription{holders: map[string]struct{}{}, pending: p}
		return subForward, p
	case sub.pending != nil:
		sub.pending.sessions[sid] = struct{}{}
		return subWait, sub.pending
	default:
		sub.holders[sid] = struct{}{}
		return subHeld, nil
	}
}

// resolve records the Backend's answer to the first subscribe of uri (rerr nil
// is success), wakes those waiting on it and reports whether the Backend is
// now subscribed with no holder left, so the router must unsubscribe it. On
// failure no one holds the URI.
func (r *replayState) resolve(uri string, rerr error) (unsubscribe bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	sub := r.subs[uri]
	if sub == nil || sub.pending == nil {
		return false
	}
	p := sub.pending
	sub.pending = nil
	p.rerr = rerr
	close(p.done)
	if rerr != nil {
		delete(r.subs, uri)
		return false
	}
	// A Session that ended while this was pending left p.sessions already.
	for sid := range p.sessions {
		sub.holders[sid] = struct{}{}
	}
	if len(sub.holders) == 0 {
		delete(r.subs, uri)
		return true
	}
	return false
}

// unsubscribe drops sid's hold on uri and reports whether it was the last
// holder, so the router must unsubscribe the Backend. A Session whose
// subscribe is still pending is simply not added when it resolves.
func (r *replayState) unsubscribe(sid, uri string) (last bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.dropLocked(sid, uri)
}

// removeSession drops sid from every URI and returns the URIs that lost their
// last holder.
func (r *replayState) removeSession(sid string) (lost []string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	var uris []string
	for uri := range r.subs {
		uris = append(uris, uri)
	}
	for _, uri := range uris {
		if r.dropLocked(sid, uri) {
			lost = append(lost, uri)
		}
	}
	return lost
}

func (r *replayState) dropLocked(sid, uri string) (last bool) {
	sub := r.subs[uri]
	if sub == nil {
		return false
	}
	if sub.pending != nil {
		delete(sub.pending.sessions, sid) // resolve decides what is left
		return false
	}
	if _, ok := sub.holders[sid]; !ok {
		return false
	}
	delete(sub.holders, sid)
	if len(sub.holders) > 0 {
		return false
	}
	delete(r.subs, uri)
	return true
}

// holders are the Sessions subscribed to uri.
func (r *replayState) holders(uri string) []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	sub := r.subs[uri]
	if sub == nil {
		return nil
	}
	out := make([]string, 0, len(sub.holders))
	for sid := range sub.holders {
		out = append(out, sid)
	}
	return out
}

// errSubscribeLost is the outcome for a Session waiting on a first subscribe
// that never got an answer (its request was cancelled or abandoned).
func errSubscribeLost(server string) error {
	return &jsonrpc.Error{Code: jsonrpc.CodeInternalError,
		Message: fmt.Sprintf("server %q: the subscribe this one waited for did not complete", server)}
}

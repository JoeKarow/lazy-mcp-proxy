package proxy

import (
	"context"
	"encoding/json"
	"sync"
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
// Both count the subscribe requests behind each Session, so a client that
// cancels one of two withdraws only that one (withdraw); an unsubscribe or the
// Session ending drops them all.
type subscription struct {
	holders map[string]int
	pending *pendingSubscribe // non-nil until the first subscribe is answered
}

// pendingSubscribe is the first subscribe for a URI, forwarded to the Backend
// and not yet answered. Later subscribers share its outcome.
type pendingSubscribe struct {
	sessions map[string]int // the first subscriber and those waiting, until they leave
	done     chan struct{}  // closed once resolved
	rerr     error          // the outcome, valid after done: nil is success
}

// await waits for the pending subscribe to resolve and reports whether the
// waiter is still to be answered: false once ctx has ended, even if the
// outcome came at the same moment.
func (p *pendingSubscribe) await(ctx context.Context) bool {
	select {
	case <-p.done:
		return ctx.Err() == nil
	case <-ctx.Done():
		return false
	}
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
		p := &pendingSubscribe{sessions: map[string]int{sid: 1}, done: make(chan struct{})}
		r.subs[uri] = &subscription{holders: map[string]int{}, pending: p}
		return subForward, p
	case sub.pending != nil:
		sub.pending.sessions[sid]++
		return subWait, sub.pending
	default:
		sub.holders[sid]++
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
	for sid, n := range p.sessions {
		sub.holders[sid] += n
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
	return r.dropLocked(sid, uri, false)
}

// withdraw takes back one subscribe request of sid's that its client
// cancelled: its share of the pending demand, or of the hold once resolved.
// It reports whether that left uri with no holder.
func (r *replayState) withdraw(sid, uri string) (last bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.dropLocked(sid, uri, true)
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
		if r.dropLocked(sid, uri, false) {
			lost = append(lost, uri)
		}
	}
	return lost
}

// dropLocked takes sid's demand for uri away: one request's worth when one,
// else all of it.
func (r *replayState) dropLocked(sid, uri string, one bool) (last bool) {
	sub := r.subs[uri]
	if sub == nil {
		return false
	}
	if sub.pending != nil {
		decrement(sub.pending.sessions, sid, one) // resolve decides what is left
		return false
	}
	if _, ok := sub.holders[sid]; !ok {
		return false
	}
	decrement(sub.holders, sid, one)
	if len(sub.holders) > 0 {
		return false
	}
	delete(r.subs, uri)
	return true
}

// decrement takes one from m[sid] when one, else all, deleting it at zero.
func decrement(m map[string]int, sid string, one bool) {
	if m[sid] > 1 && one {
		m[sid]--
		return
	}
	delete(m, sid)
}

// wanted reports whether any Session holds uri or waits on its first
// subscribe.
func (r *replayState) wanted(uri string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.subs[uri] != nil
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

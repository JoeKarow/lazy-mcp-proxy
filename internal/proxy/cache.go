package proxy

import (
	"context"
	"encoding/json"
	"strings"
	"sync"
	"time"

	"github.com/JoeKarow/lazy-mcp-proxy/internal/backend"
	"github.com/JoeKarow/lazy-mcp-proxy/internal/cache"
	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
)

// The router's use of the Cache entry (Disk cache design, issue #7, amended by
// #12): initialize and the lists are answered from it with no Backend, an
// expired or missing part waits for a Refresh, and every Backend Start
// Refreshes. Cache answers take no Backend hold and are not activity.

const methodInitialize = "initialize"

// cachedLists are the list methods the cache answers, with the capability
// that advertises each.
var cachedLists = []struct{ method, capability string }{
	{"tools/list", "tools"},
	{"prompts/list", "prompts"},
	{"resources/list", "resources"},
	{"resources/templates/list", "resources"},
}

func isCachedList(method string) bool { return capabilityOf(method) != "" }

// routeCache is a Server's Cache entry in memory, mirrored to disk by Refresh.
type routeCache struct {
	store *cache.Store // nil: no disk, memory only
	key   string

	// writeMu serialises whoever replaces the entry (a Refresh, or the refetch
	// of one list after a Backend list_changed), so none loses the other's update.
	writeMu sync.Mutex

	mu         sync.Mutex
	entry      *cache.Entry  // replaced whole, never changed in place
	refreshing chan struct{} // closed when the running Refresh ends; nil if none
	// relisting and relistAgain coalesce Backend list_changed bursts, by list method.
	relisting   map[string]bool
	relistAgain map[string]bool
}

func (c *routeCache) current() *cache.Entry {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.entry
}

// end finishes the Refresh that owns ch.
func (c *routeCache) end(ch chan struct{}) {
	c.mu.Lock()
	if c.refreshing == ch {
		c.refreshing = nil
	}
	c.mu.Unlock()
	close(ch)
}

// initCache loads the Server's entry from disk, if there is one.
func (rt *serverRoute) initCache() {
	rt.cache.relisting, rt.cache.relistAgain = map[string]bool{}, map[string]bool{}
	rt.cache.store = rt.p.cacheStore
	if rt.cache.store == nil {
		return
	}
	rt.cache.key = rt.cache.store.Key(rt.srv, backend.ProtocolVersion)
	rt.cache.entry = rt.cache.store.Load(rt.cache.key, rt.srv.Name)
}

func (rt *serverRoute) expired(at time.Time) bool {
	return rt.p.now().Sub(at) > rt.srv.CacheMaxAge
}

func (rt *serverRoute) initializeStale(e *cache.Entry) bool {
	return e == nil || rt.expired(e.InitializedAt)
}

func (rt *serverRoute) listStale(method string) func(*cache.Entry) bool {
	return func(e *cache.Entry) bool {
		if rt.initializeStale(e) {
			return true
		}
		l, ok := e.Lists[method]
		return !ok || (!l.Uncacheable && rt.expired(l.At))
	}
}

// capabilities are the capabilities of an initialize result, by name.
type capabilities map[string]json.RawMessage

// parseCapabilities reads an initialize result's capabilities; an unreadable
// result has none.
func parseCapabilities(initResult json.RawMessage) capabilities {
	var got struct {
		Capabilities capabilities `json:"capabilities"`
	}
	if json.Unmarshal(initResult, &got) != nil {
		return nil
	}
	return got.Capabilities
}

// advertised reports whether the capabilities include name.
func (c capabilities) advertised(name string) bool {
	_, ok := c[name]
	return ok
}

// listChanged reports whether the capability name declares listChanged.
func (c capabilities) listChanged(name string) bool {
	var got struct {
		ListChanged bool `json:"listChanged"`
	}
	return json.Unmarshal(c[name], &got) == nil && got.ListChanged
}

// cachedAnswer answers method ("initialize" or a list) for a client. A part
// that is missing or older than cacheMaxAge waits for a Refresh first (a
// shared Start + Refresh, or just a Refresh when the Backend runs); the stale
// value is served only if that Start fails. forward is true when the request
// must go to the Backend instead: a paginated list, or a list the Refresh
// could not fill.
func (rt *serverRoute) cachedAnswer(ctx context.Context, method string) (result json.RawMessage, rerr *jsonrpc.Error, forward bool) {
	var startErr error
	e := rt.cache.current()
	if rt.initializeStale(e) {
		startErr = rt.refreshWait(ctx, rt.initializeStale)
		if e = rt.cache.current(); e == nil {
			return nil, rt.rpcError(startErr), false // cold fill failed: nothing to serve
		}
	}
	if method == methodInitialize {
		return e.Initialize, nil, false
	}
	if !parseCapabilities(e.Initialize).advertised(capabilityOf(method)) {
		return nil, rt.rpcErr(jsonrpc.CodeMethodNotFound, "method not found: "+method), false
	}
	l, ok := e.Lists[method]
	if l.Uncacheable {
		return nil, nil, true
	}
	if !ok || rt.expired(l.At) {
		if startErr == nil {
			startErr = rt.refreshWait(ctx, rt.listStale(method))
		}
		l, ok = rt.cache.current().Lists[method]
		switch {
		case ok && l.Uncacheable:
			return nil, nil, true
		case !ok && startErr != nil:
			return nil, rt.rpcError(startErr), false
		case !ok:
			return nil, nil, true // the Backend errored on the list: let it say so
		}
	}
	return l.Result, nil, false
}

// refreshWait gets the Backend running (a Start Refreshes by itself) and
// returns once a Refresh has had its say on whatever stale says is stale.
// The error is a failed Start; the caller then falls back to stale values.
func (rt *serverRoute) refreshWait(ctx context.Context, stale func(*cache.Entry) bool) error {
	release, err := rt.acquire(ctx)
	if err != nil {
		rt.log.Warn("cache refresh could not start the backend", "err", err)
		return err
	}
	defer release() // the hold keeps the Backend up for the wait
	c := &rt.cache
	c.mu.Lock()
	if ch := c.refreshing; ch != nil {
		c.mu.Unlock()
		select {
		case <-ch:
		case <-ctx.Done():
			return ctx.Err()
		}
		return nil
	}
	if !stale(c.entry) { // the Start's own Refresh finished while we were acquiring
		c.mu.Unlock()
		return nil
	}
	ch := make(chan struct{})
	c.refreshing = ch
	c.mu.Unlock()
	defer c.end(ch)
	rt.refresh(ctx, rt.backend.InitializeResult())
	return nil
}

// backendStarted runs a Refresh after every Backend Start. It registers the
// Refresh before the Start returns, so callers who share the Start wait for it.
func (rt *serverRoute) backendStarted(initResult json.RawMessage, release func()) {
	c := &rt.cache
	ch := make(chan struct{})
	c.mu.Lock()
	c.refreshing = ch
	c.mu.Unlock()
	// Replay is part of the Start (ADR 0004): the state the last process lost
	// reaches the Backend before any caller can send it a request.
	ctx, cancel := context.WithTimeout(rt.ctx, rt.srv.StartTimeout)
	rt.replayAfterStart(ctx)
	rt.refreshes.Add(1) // close waits, so no write lands after shutdown
	go func() {
		defer rt.refreshes.Done()
		defer release()
		defer c.end(ch)
		defer cancel()
		rt.refresh(ctx, initResult)
	}()
}

// refresh asks the running Backend for each list its capabilities advertise
// and updates the Cache entry, in memory and on disk. A list that errors
// keeps its last good value and timestamp; a list with a nextCursor is marked
// uncacheable. A list whose canonical JSON really changed is announced to the
// Sessions (see commit). Resource templates and the initialize result update
// silently.
func (rt *serverRoute) refresh(ctx context.Context, initResult json.RawMessage) {
	rt.cache.writeMu.Lock()
	defer rt.cache.writeMu.Unlock()
	now := rt.p.now()
	prev := rt.cache.current()
	next := &cache.Entry{Initialize: initResult, InitializedAt: now, Lists: map[string]cache.List{}}
	if prev != nil {
		next = prev.Clone()
		next.Initialize, next.InitializedAt = initResult, now
	}
	caps := parseCapabilities(initResult)
	for _, l := range cachedLists {
		if !caps.advertised(l.capability) {
			delete(next.Lists, l.method)
			continue
		}
		list, err := rt.fetchList(ctx, l.method, now)
		if err != nil {
			rt.log.Warn("list refresh failed, keeping the last good value", "method", l.method, "err", err)
			continue
		}
		next.Lists[l.method] = list
	}
	rt.commit(prev, next)
}

// commit makes next the Server's entry, in memory and on disk, and then tells
// every Session about each list that really changed from prev, if the
// Server's capabilities declare listChanged for it. The caller holds writeMu.
func (rt *serverRoute) commit(prev, next *cache.Entry) {
	rt.cache.mu.Lock()
	rt.cache.entry = next
	rt.cache.mu.Unlock()
	if rt.cache.store != nil {
		if err := rt.cache.store.Save(rt.cache.key, next); err != nil {
			rt.log.Warn("cache entry not written", "err", err)
		}
	}
	if prev == nil {
		return // a cold fill: no Session has seen anything yet
	}
	caps := parseCapabilities(next.Initialize)
	for _, l := range cachedLists {
		notification, ok := listChangedNotification(l.method)
		if ok && listsDiffer(prev.Lists[l.method], next.Lists[l.method]) && caps.listChanged(l.capability) {
			rt.broadcast(notification, nil)
		}
	}
}

// listChangedNotification is the notification that announces a change to the
// list method (tools/list, prompts/list, resources/list). Resource templates
// have none.
func listChangedNotification(method string) (string, bool) {
	if method == "resources/templates/list" {
		return "", false
	}
	prefix, ok := strings.CutSuffix(method, "/list")
	return "notifications/" + prefix + "/list_changed", ok
}

// listMethodOf is the inverse: the list a Backend's list_changed is about.
func listMethodOf(notification string) (string, bool) {
	for _, l := range cachedLists {
		if n, ok := listChangedNotification(l.method); ok && n == notification {
			return l.method, true
		}
	}
	return "", false
}

// listsDiffer reports whether two cached lists are a real change: both hold a
// complete first page (a paginated list is never compared) and their
// canonical JSON differs. A list with no previous value is not a change.
func listsDiffer(prev, next cache.List) bool {
	if prev.Uncacheable || next.Uncacheable || prev.Result == nil || next.Result == nil {
		return false
	}
	return canonicalJSON(prev.Result) != canonicalJSON(next.Result)
}

// canonicalJSON re-encodes raw with object keys sorted and no insignificant
// whitespace, so equal documents compare equal.
func canonicalJSON(raw json.RawMessage) string {
	var v any
	if json.Unmarshal(raw, &v) != nil {
		return string(raw)
	}
	out, err := json.Marshal(v)
	if err != nil {
		return string(raw)
	}
	return string(out)
}

// backendListChanged handles a Backend's own list_changed: the proxy refetches
// that list itself. A burst coalesces: while one refetch runs, further
// notifications only mark it to run once more.
func (rt *serverRoute) backendListChanged(method string) {
	c := &rt.cache
	c.mu.Lock()
	if c.relisting[method] {
		c.relistAgain[method] = true
		c.mu.Unlock()
		return
	}
	if rt.ctx.Err() != nil {
		c.mu.Unlock()
		return
	}
	c.relisting[method] = true
	c.mu.Unlock()
	rt.refreshes.Add(1)
	go func() {
		defer rt.refreshes.Done()
		for {
			rt.relist(method)
			c.mu.Lock()
			if !c.relistAgain[method] {
				delete(c.relisting, method)
				c.mu.Unlock()
				return
			}
			delete(c.relistAgain, method)
			c.mu.Unlock()
		}
	}()
}

// relist refetches one list after the Backend said it changed.
func (rt *serverRoute) relist(method string) {
	c := &rt.cache
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	prev := c.current()
	if prev == nil || !parseCapabilities(prev.Initialize).advertised(capabilityOf(method)) {
		return // nothing cached yet: the Start's Refresh fills it
	}
	ctx, cancel := context.WithTimeout(rt.ctx, rt.srv.StartTimeout)
	defer cancel()
	list, err := rt.fetchList(ctx, method, rt.p.now())
	if err != nil {
		rt.log.Warn("list refresh failed, keeping the last good value", "method", method, "err", err)
		return
	}
	next := prev.Clone()
	next.Lists[method] = list
	rt.commit(prev, next)
}

func capabilityOf(method string) string {
	for _, l := range cachedLists {
		if l.method == method {
			return l.capability
		}
	}
	return ""
}

// fetchList requests the first page of a list from the Backend.
func (rt *serverRoute) fetchList(ctx context.Context, method string, now time.Time) (cache.List, error) {
	resp, err := rt.request(ctx, method, nil)
	if err != nil {
		return cache.List{}, err
	}
	if resp.Error != nil {
		return cache.List{}, resp.Error
	}
	var page struct {
		NextCursor string `json:"nextCursor"`
	}
	_ = json.Unmarshal(resp.Result, &page)
	if page.NextCursor != "" {
		return cache.List{Uncacheable: true, At: now}, nil
	}
	return cache.List{Result: resp.Result, At: now}, nil
}

// request is a request of the proxy's own to the running Backend, answered
// through the same id remap as a Session's. It takes no hold.
func (rt *serverRoute) request(ctx context.Context, method string, params json.RawMessage) (*jsonrpc.Response, error) {
	id := rt.backend.NextID()
	key := id.Raw().(int64)
	ch := make(chan *jsonrpc.Response, 1)
	rt.mu.Lock()
	rt.inFlight[key] = &inFlightCall{key: key, internal: ch}
	rt.mu.Unlock()
	forget := func() {
		rt.mu.Lock()
		delete(rt.inFlight, key)
		rt.mu.Unlock()
	}
	if err := rt.sendBackend(ctx, "", &jsonrpc.Request{ID: id, Method: method, Params: params}); err != nil {
		forget()
		return nil, err
	}
	select {
	case resp := <-ch:
		return resp, nil
	case <-ctx.Done():
		forget()
		return nil, ctx.Err()
	}
}

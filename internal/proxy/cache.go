package proxy

import (
	"context"
	"encoding/json"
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

func isCachedList(method string) bool {
	for _, l := range cachedLists {
		if l.method == method {
			return true
		}
	}
	return false
}

// routeCache is a Server's Cache entry in memory, mirrored to disk by Refresh.
type routeCache struct {
	store *cache.Store // nil: no disk, memory only
	key   string

	mu       sync.Mutex
	entry    *cache.Entry  // replaced whole, never changed in place
	inflight chan struct{} // closed when the running Refresh ends; nil if none
}

func (c *routeCache) snapshot() *cache.Entry {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.entry
}

// end finishes the Refresh that owns ch.
func (c *routeCache) end(ch chan struct{}) {
	c.mu.Lock()
	if c.inflight == ch {
		c.inflight = nil
	}
	c.mu.Unlock()
	close(ch)
}

// initCache loads the Server's entry from disk, if there is one.
func (rt *serverRoute) initCache() {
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

// advertised reports whether the initialize result's capabilities include name.
func advertised(initResult json.RawMessage, name string) bool {
	var got struct {
		Capabilities map[string]json.RawMessage `json:"capabilities"`
	}
	if json.Unmarshal(initResult, &got) != nil {
		return false
	}
	_, ok := got.Capabilities[name]
	return ok
}

// cachedAnswer answers method ("initialize" or a list) for a client. A part
// that is missing or older than cacheMaxAge waits for a Refresh first (a
// shared Start + Refresh, or just a Refresh when the Backend runs); the stale
// value is served only if that Start fails. forward is true when the request
// must go to the Backend instead: a paginated list, or a list the Refresh
// could not fill.
func (rt *serverRoute) cachedAnswer(ctx context.Context, method string) (result json.RawMessage, rerr *jsonrpc.Error, forward bool) {
	var startErr error
	e := rt.cache.snapshot()
	if rt.initializeStale(e) {
		startErr = rt.refreshWait(ctx, rt.initializeStale)
		if e = rt.cache.snapshot(); e == nil {
			return nil, rpcError(startErr), false // cold fill failed: nothing to serve
		}
	}
	if method == methodInitialize {
		return e.Initialize, nil, false
	}
	capability := ""
	for _, l := range cachedLists {
		if l.method == method {
			capability = l.capability
		}
	}
	if !advertised(e.Initialize, capability) {
		return nil, &jsonrpc.Error{Code: jsonrpc.CodeMethodNotFound, Message: "method not found: " + method}, false
	}
	l, ok := e.Lists[method]
	if l.Uncacheable {
		return nil, nil, true
	}
	if !ok || rt.expired(l.At) {
		if startErr == nil {
			startErr = rt.refreshWait(ctx, rt.listStale(method))
		}
		l, ok = rt.cache.snapshot().Lists[method]
		switch {
		case ok && l.Uncacheable:
			return nil, nil, true
		case !ok && startErr != nil:
			return nil, rpcError(startErr), false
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
	if ch := c.inflight; ch != nil {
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
	c.inflight = ch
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
	c.inflight = ch
	c.mu.Unlock()
	rt.refreshes.Add(1) // close waits, so no write lands after shutdown
	go func() {
		defer rt.refreshes.Done()
		defer release()
		defer c.end(ch)
		ctx, cancel := context.WithTimeout(rt.ctx, rt.srv.StartTimeout)
		defer cancel()
		rt.replay(ctx) // the state the last process lost, before anyone waits on the lists
		rt.refresh(ctx, initResult)
	}()
}

// refresh asks the running Backend for each list its capabilities advertise
// and updates the Cache entry, in memory and on disk. A list that errors
// keeps its last good value and timestamp; a list with a nextCursor is marked
// uncacheable. It is the one place the entry changes after a Start: comparing
// prev with next to tell Sessions what really changed belongs here (slice #24).
func (rt *serverRoute) refresh(ctx context.Context, initResult json.RawMessage) {
	now := rt.p.now()
	prev := rt.cache.snapshot()
	next := &cache.Entry{Initialize: initResult, InitializedAt: now, Lists: map[string]cache.List{}}
	if prev != nil {
		next = prev.Clone()
		next.Initialize, next.InitializedAt = initResult, now
	}
	for _, l := range cachedLists {
		if !advertised(initResult, l.capability) {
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
	rt.cache.mu.Lock()
	rt.cache.entry = next
	rt.cache.mu.Unlock()
	if rt.cache.store != nil {
		if err := rt.cache.store.Save(rt.cache.key, next); err != nil {
			rt.log.Warn("cache entry not written", "err", err)
		}
	}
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
	rt.pending[key] = &pendingCall{key: key, internal: ch}
	rt.mu.Unlock()
	forget := func() {
		rt.mu.Lock()
		delete(rt.pending, key)
		rt.mu.Unlock()
	}
	if err := rt.backend.Send(ctx, &jsonrpc.Request{ID: id, Method: method, Params: params}); err != nil {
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

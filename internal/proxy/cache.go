package proxy

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"strings"
	"sync"
	"time"

	"github.com/JoeKarow/lazy-mcp-proxy/internal/cache"
	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
)

// The cacheKeeper owns a Server's Cache entry (Disk cache design, issue #7,
// amended by #12): initialize and the lists are answered from it with no
// Backend, an expired or missing part waits for a Refresh, and every Backend
// Start Refreshes. Cache answers take no Backend hold and are not activity.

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

// cacheBackend is what the keeper needs of a Backend.
type cacheBackend interface {
	// Acquire starts the Backend if need be (concurrent callers share one
	// Start, ADR 0004, 0006) and takes a hold on it. A Start has called
	// Started by the time Acquire returns.
	Acquire(ctx context.Context) (release func(), err error)
	// Hold takes a hold on the Backend as it stands, starting nothing: a Reap
	// that has not begun waits for its release.
	Hold() (release func())
	// Request sends a request to the running Backend and waits for its answer.
	Request(ctx context.Context, method string, params json.RawMessage) (*jsonrpc.Response, error)
}

type cacheKeeperConfig struct {
	be           cacheBackend
	announce     func(method string) // tells every Session a list changed
	now          func() time.Time
	store        *cache.Store // nil: no disk, memory only
	key          string
	server       string // for errors
	maxAge       time.Duration
	startTimeout time.Duration
	log          *slog.Logger
	ctx          context.Context // parent of the keeper's own; the keeper stops with it or with Close
}

// cacheKeeper is a Server's Cache entry in memory, mirrored to disk by
// Refresh. It decides when the entry answers, when it Refreshes and which
// changes the Sessions hear about.
type cacheKeeper struct {
	cacheKeeperConfig
	cancel context.CancelFunc
	wg     sync.WaitGroup // Refreshes and relists still running

	// writeMu serialises whoever replaces the entry (a Refresh, or the refetch
	// of one list after a Backend list_changed), so none loses the other's update.
	writeMu sync.Mutex

	mu         sync.Mutex
	entry      *cache.Entry    // replaced whole, never changed in place
	initResult json.RawMessage // the last Start's initialize result
	refreshing chan struct{}   // closed when the running Refresh ends; nil if none
	// relisting and relistAgain coalesce Backend list_changed bursts, by list method.
	relisting   map[string]bool
	relistAgain map[string]bool
}

// newCacheKeeper makes the keeper and loads the Server's entry from disk, if
// there is one.
func newCacheKeeper(cfg cacheKeeperConfig) *cacheKeeper {
	k := &cacheKeeper{cacheKeeperConfig: cfg, relisting: map[string]bool{}, relistAgain: map[string]bool{}}
	k.ctx, k.cancel = context.WithCancel(cfg.ctx)
	if k.store != nil {
		k.entry = k.store.Load(k.key, k.server)
	}
	return k
}

// Close stops the keeper and waits for the Refreshes and relists still
// running, so no write lands after it returns.
func (k *cacheKeeper) Close() {
	k.mu.Lock() // a Refresh registers before this, or sees the keeper closed
	k.cancel()
	k.mu.Unlock()
	k.wg.Wait()
}

func (k *cacheKeeper) current() *cache.Entry {
	k.mu.Lock()
	defer k.mu.Unlock()
	return k.entry
}

// end finishes the Refresh that owns ch.
func (k *cacheKeeper) end(ch chan struct{}) {
	k.mu.Lock()
	if k.refreshing == ch {
		k.refreshing = nil
	}
	k.mu.Unlock()
	close(ch)
}

func (k *cacheKeeper) expired(at time.Time) bool {
	return k.now().Sub(at) > k.maxAge
}

func (k *cacheKeeper) initializeStale(e *cache.Entry) bool {
	return e == nil || k.expired(e.InitializedAt)
}

func (k *cacheKeeper) listStale(method string) func(*cache.Entry) bool {
	return func(e *cache.Entry) bool {
		if k.initializeStale(e) {
			return true
		}
		l, ok := e.Lists[method]
		return !ok || (!l.Uncacheable && k.expired(l.At))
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

// Answer answers method ("initialize" or a list) for a client. A part that is
// missing or older than maxAge waits for a Refresh first (a shared Start +
// Refresh, or just a Refresh when the Backend runs); the stale value is served
// only if that Start fails. forward is true when the request must go to the
// Backend instead: a paginated list, or a list the Refresh could not fill.
func (k *cacheKeeper) Answer(ctx context.Context, method string) (result json.RawMessage, rerr *jsonrpc.Error, forward bool) {
	var startErr error
	e := k.current()
	if k.initializeStale(e) {
		startErr = k.refreshWait(ctx, k.initializeStale)
		if e = k.current(); e == nil {
			return nil, backendRPCError(k.server, startErr), false // cold fill failed: nothing to serve
		}
	}
	if method == methodInitialize {
		return e.Initialize, nil, false
	}
	if !parseCapabilities(e.Initialize).advertised(capabilityOf(method)) {
		return nil, rpcErrorFor(k.server, jsonrpc.CodeMethodNotFound, "method not found: "+method), false
	}
	l, ok := e.Lists[method]
	if l.Uncacheable {
		return nil, nil, true
	}
	if !ok || k.expired(l.At) {
		if startErr == nil {
			startErr = k.refreshWait(ctx, k.listStale(method))
		}
		l, ok = k.current().Lists[method]
		switch {
		case ok && l.Uncacheable:
			return nil, nil, true
		case !ok && startErr != nil:
			return nil, backendRPCError(k.server, startErr), false
		case !ok:
			return nil, nil, true // the Backend errored on the list: let it say so
		}
	}
	return l.Result, nil, false
}

// refreshWait gets the Backend running (a Start Refreshes by itself) and
// returns once a Refresh has had its say on whatever stale says is stale. When
// the Backend is up and no Refresh runs, it starts one the way Started does
// (under the keeper's context, tracked for Close, holding the Backend), so the
// caller only waits and cancelling its own ctx never cuts a Refresh short for
// the others. The error is a failed Start or a closed keeper; the caller then
// falls back to stale values.
func (k *cacheKeeper) refreshWait(ctx context.Context, stale func(*cache.Entry) bool) error {
	release, err := k.be.Acquire(ctx)
	if err != nil {
		k.log.Warn("cache refresh could not start the backend", "err", err)
		return err
	}
	k.mu.Lock()
	ch := k.refreshing
	switch {
	case ch != nil:
		release() // the running Refresh holds the Backend
	case !stale(k.entry): // the Start's own Refresh finished while we were acquiring
		k.mu.Unlock()
		release()
		return nil
	case k.ctx.Err() != nil:
		k.mu.Unlock()
		release()
		return k.ctx.Err()
	default:
		ch = k.startRefreshLocked(k.initResult, release) // the Refresh owns the hold now
	}
	k.mu.Unlock()
	select {
	case <-ch:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// startRefreshLocked registers a Refresh with initResult and runs it in the
// background under the keeper's context (each list request has its own start
// timeout, see fetchList), then releases hold. k.mu is held and the keeper is open.
func (k *cacheKeeper) startRefreshLocked(initResult json.RawMessage, hold func()) chan struct{} {
	ch := make(chan struct{})
	k.refreshing = ch
	k.wg.Add(1) // Close waits, so no write lands after shutdown
	go func() {
		defer k.wg.Done()
		defer hold()
		defer k.end(ch)
		k.refresh(k.ctx, initResult)
	}()
	return ch
}

// Started runs a Refresh after every Backend Start, with that Start's
// initialize result, and releases the Start's hold when it is done. It
// registers the Refresh before it returns, so callers who share the Start wait
// for it.
func (k *cacheKeeper) Started(initResult json.RawMessage, release func()) {
	k.mu.Lock()
	defer k.mu.Unlock()
	if k.ctx.Err() != nil {
		release()
		return
	}
	k.initResult = initResult
	k.startRefreshLocked(initResult, release)
}

// refresh asks the running Backend for each list its capabilities advertise
// and updates the Cache entry, in memory and on disk. A list that errors
// keeps its last good value and timestamp; a list with a nextCursor is marked
// uncacheable. A list whose canonical JSON really changed is announced to the
// Sessions (see commit). Resource templates and the initialize result update
// silently.
func (k *cacheKeeper) refresh(ctx context.Context, initResult json.RawMessage) {
	k.writeMu.Lock()
	defer k.writeMu.Unlock()
	now := k.now()
	prev := k.current()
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
		list, err := k.fetchList(ctx, l.method, now)
		if err != nil {
			k.log.Warn("list refresh failed, keeping the last good value", "method", l.method, "err", err)
			continue
		}
		next.Lists[l.method] = list
	}
	k.commit(prev, next, "")
}

// commit makes next the Server's entry, in memory and on disk, and then tells
// every Session about each list that really changed from prev, if the
// Server's capabilities declare listChanged for it. relisted is the list the
// Backend said changed, if any: when its values cannot be compared (a
// paginated list), the Backend's word is passed on. The caller holds writeMu.
func (k *cacheKeeper) commit(prev, next *cache.Entry, relisted string) {
	k.mu.Lock()
	k.entry = next
	k.mu.Unlock()
	if k.store != nil {
		if err := k.store.Save(k.key, next); err != nil {
			k.log.Warn("cache entry not written", "err", err)
		}
	}
	if prev == nil {
		return // a cold fill: no Session has seen anything yet
	}
	caps := parseCapabilities(next.Initialize)
	for _, l := range cachedLists {
		notification, ok := listChangedNotification(l.method)
		p, n := prev.Lists[l.method], next.Lists[l.method]
		changed := listsDiffer(p, n) || (l.method == relisted && !listsComparable(p, n))
		if ok && changed && caps.listChanged(l.capability) {
			k.announce(notification)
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
	return listsComparable(prev, next) && canonicalJSON(prev.Result) != canonicalJSON(next.Result)
}

// listsComparable reports whether both lists hold a complete first page.
func listsComparable(prev, next cache.List) bool {
	return !prev.Uncacheable && !next.Uncacheable && prev.Result != nil && next.Result != nil
}

// canonicalJSON re-encodes raw with object keys sorted and no insignificant
// whitespace, so equal documents compare equal. Numbers keep their literal
// text, so integers above 2^53 that differ still compare unequal.
func canonicalJSON(raw json.RawMessage) string {
	var v any
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	if dec.Decode(&v) != nil || dec.More() {
		return string(raw)
	}
	out, err := json.Marshal(v)
	if err != nil {
		return string(raw)
	}
	return string(out)
}

// ListChanged handles a Backend's own list_changed for the list method: the
// proxy refetches that list itself. A burst coalesces: while one refetch runs,
// further notifications only mark it to run once more. It is called on the
// Backend's read loop, so the hold it takes on a running Backend keeps the
// idle reaper off until the refetch is done.
func (k *cacheKeeper) ListChanged(method string) {
	k.mu.Lock()
	if k.relisting[method] {
		k.relistAgain[method] = true
		k.mu.Unlock()
		return
	}
	if k.ctx.Err() != nil {
		k.mu.Unlock()
		return
	}
	k.relisting[method] = true
	k.wg.Add(1)
	k.mu.Unlock()
	release := k.be.Hold()
	go func() {
		defer k.wg.Done()
		defer release()
		for {
			k.relist(method)
			k.mu.Lock()
			if !k.relistAgain[method] {
				delete(k.relisting, method)
				k.mu.Unlock()
				return
			}
			delete(k.relistAgain, method)
			k.mu.Unlock()
		}
	}()
}

// relist refetches one list after the Backend said it changed.
func (k *cacheKeeper) relist(method string) {
	k.writeMu.Lock()
	defer k.writeMu.Unlock()
	prev := k.current()
	if prev == nil || !parseCapabilities(prev.Initialize).advertised(capabilityOf(method)) {
		return // nothing cached yet: the Start's Refresh fills it
	}
	list, err := k.fetchList(k.ctx, method, k.now())
	if err != nil {
		k.log.Warn("list refresh failed, keeping the last good value", "method", method, "err", err)
		return
	}
	next := prev.Clone()
	next.Lists[method] = list
	k.commit(prev, next, method)
}

func capabilityOf(method string) string {
	for _, l := range cachedLists {
		if l.method == method {
			return l.capability
		}
	}
	return ""
}

// fetchList requests the first page of a list from the Backend, giving that
// one request the start timeout (issue #8), so a slow list starves no other.
func (k *cacheKeeper) fetchList(ctx context.Context, method string, now time.Time) (cache.List, error) {
	ctx, cancel := context.WithTimeout(ctx, k.startTimeout)
	defer cancel()
	resp, err := k.be.Request(ctx, method, nil)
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

package proxy

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/JoeKarow/lazy-mcp-proxy/internal/cache"
	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
)

// These tests drive the Cache entry keeper through its interface only: a fake
// Backend port that runs Started the way a Start does, a manual clock, and
// either no store or a cache.Store on a temp dir. No HTTP, no process.

const (
	keeperMaxAge  = time.Hour
	keeperStart   = 30 * time.Second
	toolsList     = "tools/list"
	promptsList   = "prompts/list"
	templatesList = "resources/templates/list"
	toolsChanged  = "notifications/tools/list_changed"
)

const (
	initAll       = `{"capabilities":{"tools":{"listChanged":true},"prompts":{"listChanged":true},"resources":{"listChanged":true}}}`
	initToolsOnly = `{"capabilities":{"tools":{"listChanged":true}}}`
	initQuiet     = `{"capabilities":{"tools":{}}}`
)

// --- fakes -----------------------------------------------------------------------

// keeperClock is a settable clock.
type keeperClock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *keeperClock) now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *keeperClock) advance(d time.Duration) {
	c.mu.Lock()
	c.t = c.t.Add(d)
	c.mu.Unlock()
}

// keeperBackend is the keeper's cacheBackend. Acquire Starts it when it is not
// running, handing the keeper a Start hold the way Backend's OnStart does.
type keeperBackend struct {
	mu       sync.Mutex
	k        *cacheKeeper
	running  bool
	started  chan struct{} // closed once the current Start has called Started
	startErr error
	init     json.RawMessage
	lists    map[string]string // first-page result by method
	listErr  map[string]error
	rpcErr   map[string]*jsonrpc.Error // the Backend answered the list with an error
	starts   int
	acquires int
	requests map[string]int
	holds    int

	// block, when set for a method, holds that method's Requests: each one
	// sends on entered, then waits for release (and, unless ignoreCtx, its ctx).
	block     map[string]bool
	entered   chan string
	release   chan struct{}
	ignoreCtx bool

	// delay answers a method's Requests only after that long, or fails them
	// with the ctx's error if it ends first.
	delay map[string]time.Duration
	// failOnDoneCtx fails a Request sent on an already finished ctx, as a real
	// Backend would; off, the fake answers it (tests that Close at once need that).
	failOnDoneCtx bool
	// failStopped fails a Request while the fake is not running, as the real
	// Backend's Send does.
	failStopped bool
}

func newKeeperBackend(init string) *keeperBackend {
	return &keeperBackend{
		init:     json.RawMessage(init),
		lists:    map[string]string{toolsList: `{"tools":[{"name":"a"}]}`, promptsList: `{"prompts":[]}`, "resources/list": `{"resources":[]}`, templatesList: `{"resourceTemplates":[]}`},
		listErr:  map[string]error{},
		rpcErr:   map[string]*jsonrpc.Error{},
		requests: map[string]int{},
		block:    map[string]bool{},
		delay:    map[string]time.Duration{},
		entered:  make(chan string, 16),
		release:  make(chan struct{}),
	}
}

func (b *keeperBackend) take() func() {
	b.mu.Lock()
	b.holds++
	b.mu.Unlock()
	var once sync.Once
	return func() {
		once.Do(func() {
			b.mu.Lock()
			b.holds--
			b.mu.Unlock()
		})
	}
}

func (b *keeperBackend) Acquire(ctx context.Context) (func(), error) {
	b.mu.Lock()
	b.acquires++
	if b.startErr != nil {
		err := b.startErr
		b.mu.Unlock()
		return nil, err
	}
	start := !b.running
	if start {
		b.running = true
		b.starts++
		b.started = make(chan struct{})
	}
	init, started := b.init, b.started
	b.mu.Unlock()
	if start {
		b.k.Started(init, b.take())
		close(started)
	} else {
		<-started // callers share the one Start, as the real Backend's do
	}
	return b.take(), nil
}

func (b *keeperBackend) Request(ctx context.Context, method string, _ json.RawMessage) (*jsonrpc.Response, error) {
	b.mu.Lock()
	doneFails := b.failOnDoneCtx
	b.mu.Unlock()
	if err := ctx.Err(); doneFails && err != nil {
		return nil, err
	}
	b.mu.Lock()
	if b.failStopped && !b.running {
		b.mu.Unlock()
		return nil, errors.New("not running")
	}
	b.requests[method]++
	blocked := b.block[method]
	result, err, rpcErr := b.lists[method], b.listErr[method], b.rpcErr[method]
	delay := b.delay[method]
	b.mu.Unlock()
	if delay > 0 {
		timer := time.NewTimer(delay)
		defer timer.Stop()
		select {
		case <-timer.C:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	if blocked {
		b.entered <- method
		if b.ignoreCtx {
			<-b.release
		} else {
			select {
			case <-b.release:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
	}
	if err != nil {
		return nil, err
	}
	if rpcErr != nil {
		return &jsonrpc.Response{Error: rpcErr}, nil
	}
	return &jsonrpc.Response{Result: json.RawMessage(result)}, nil
}

func (b *keeperBackend) Hold() func() { return b.take() }

// idleReap stops the fake Backend the way the idle reaper does: only with no
// hold out. It reports whether it did.
func (b *keeperBackend) idleReap() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.holds > 0 {
		return false
	}
	b.running = false
	return true
}

// reap stops the fake Backend: the next Acquire Starts it again.
func (b *keeperBackend) reap() {
	b.mu.Lock()
	b.running = false
	b.mu.Unlock()
}

func (b *keeperBackend) set(f func()) {
	b.mu.Lock()
	f()
	b.mu.Unlock()
}

func (b *keeperBackend) count(method string) int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.requests[method]
}

func (b *keeperBackend) acquired() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.acquires
}

func (b *keeperBackend) startCount() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.starts
}

func (b *keeperBackend) heldNow() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.holds
}

type keeperEnv struct {
	t         *testing.T
	be        *keeperBackend
	clk       *keeperClock
	k         *cacheKeeper
	mu        sync.Mutex
	announced []string
}

func (e *keeperEnv) announces() []string {
	e.mu.Lock()
	defer e.mu.Unlock()
	return slices.Clone(e.announced)
}

// newKeeperEnv builds a keeper on a fake Backend. A non-nil store is shared
// with whatever else uses it, and loaded from.
func newKeeperEnv(t *testing.T, init string, store *cache.Store) *keeperEnv {
	t.Helper()
	e := &keeperEnv{t: t, be: newKeeperBackend(init), clk: &keeperClock{t: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}}
	e.k = newCacheKeeper(cacheKeeperConfig{
		be:           e.be,
		announce:     func(m string) { e.mu.Lock(); e.announced = append(e.announced, m); e.mu.Unlock() },
		now:          e.clk.now,
		store:        store,
		key:          "k",
		server:       "s",
		maxAge:       keeperMaxAge,
		startTimeout: keeperStart,
		log:          slog.New(slog.NewTextHandler(io.Discard, nil)),
		ctx:          context.Background(),
	})
	e.be.k = e.k
	t.Cleanup(e.k.Close)
	return e
}

func (e *keeperEnv) answer(method string) (string, *jsonrpc.Error, bool) {
	e.t.Helper()
	res, rerr, fwd := e.k.Answer(context.Background(), method)
	return string(res), rerr, fwd
}

// wantAnswer checks a plain answer: a result, no error, no forward.
func (e *keeperEnv) wantAnswer(method, want string) {
	e.t.Helper()
	got, rerr, fwd := e.answer(method)
	if rerr != nil || fwd || got != want {
		e.t.Errorf("Answer(%s) = %q, %v, forward %v; want %q", method, got, rerr, fwd, want)
	}
}

// fill makes a cold fill and waits for its Refresh to release its hold.
func (e *keeperEnv) fill() {
	e.t.Helper()
	e.wantAnswer(methodInitialize, e.be.init2s())
	waitFor(e.t, "the Start's hold to be released", func() bool { return e.be.heldNow() == 0 })
}

func (b *keeperBackend) init2s() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return string(b.init)
}

// seed writes an entry to a new store and returns the store.
func seedStore(t *testing.T, entry *cache.Entry) *cache.Store {
	t.Helper()
	store, err := cache.Open(t.TempDir(), slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	if entry != nil {
		if err := store.Save("k", entry); err != nil {
			t.Fatal(err)
		}
	}
	return store
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(2 * time.Millisecond)
	}
}

// --- tests -----------------------------------------------------------------------

func TestKeeperColdFillIsServedWithNoBackend(t *testing.T) {
	t.Parallel()
	e := newKeeperEnv(t, initAll, nil)
	e.fill()
	if e.be.startCount() != 1 {
		t.Fatalf("%d Starts for the cold fill, want 1", e.be.startCount())
	}
	e.be.reap()
	e.be.set(func() { e.be.startErr = errors.New("must not be asked") })
	e.wantAnswer(methodInitialize, initAll)
	e.wantAnswer(toolsList, `{"tools":[{"name":"a"}]}`)
	e.wantAnswer(promptsList, `{"prompts":[]}`)
	if e.be.acquired() != 1 {
		t.Errorf("%d Backend acquisitions, want only the cold fill's", e.be.acquired())
	}
	if got := e.announces(); len(got) != 0 {
		t.Errorf("a cold fill announced %v", got)
	}
}

func TestKeeperEntrySurvivesOnDisk(t *testing.T) {
	t.Parallel()
	store := seedStore(t, nil)
	first := newKeeperEnv(t, initAll, store)
	first.fill()

	second := newKeeperEnv(t, initAll, store) // a restart: same store, a Backend that must stay unused
	second.be.set(func() { second.be.startErr = errors.New("must not be asked") })
	second.wantAnswer(methodInitialize, initAll)
	second.wantAnswer(toolsList, `{"tools":[{"name":"a"}]}`)
	if second.be.acquired() != 0 {
		t.Errorf("%d acquisitions on a loaded entry, want none", second.be.acquired())
	}
}

func TestKeeperStaleVersusExpiredInitialize(t *testing.T) {
	t.Parallel()
	e := newKeeperEnv(t, initAll, nil)
	e.fill()
	e.be.reap()

	e.clk.advance(keeperMaxAge) // exactly max age is still fresh
	e.wantAnswer(methodInitialize, initAll)
	if e.be.startCount() != 1 {
		t.Fatalf("%d Starts for a fresh entry, want none more", e.be.startCount())
	}

	e.clk.advance(time.Second)
	e.be.set(func() { e.be.init = json.RawMessage(initToolsOnly) })
	e.wantAnswer(methodInitialize, initToolsOnly) // waited for the Refresh
	if e.be.startCount() != 2 {
		t.Errorf("%d Starts after expiry, want 2", e.be.startCount())
	}
}

func TestKeeperStaleVersusExpiredList(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	store := seedStore(t, &cache.Entry{
		Initialize:    json.RawMessage(initToolsOnly),
		InitializedAt: now,
		Lists:         map[string]cache.List{toolsList: {Result: json.RawMessage(`{"tools":[{"name":"old"}]}`), At: now.Add(-keeperMaxAge)}},
	})
	e := newKeeperEnv(t, initToolsOnly, store)
	e.clk.t = now
	e.wantAnswer(toolsList, `{"tools":[{"name":"old"}]}`) // as old as max age is fresh
	if e.be.acquired() != 0 {
		t.Fatal("a fresh list asked the Backend")
	}

	e.clk.advance(time.Second) // the initialize result is fresh, the list now expired
	e.wantAnswer(toolsList, `{"tools":[{"name":"a"}]}`)
	if e.be.count(toolsList) != 1 {
		t.Errorf("%d tools/list requests, want 1", e.be.count(toolsList))
	}
}

func TestKeeperStaleValueServedOnlyWhenTheStartFails(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	old := now.Add(-2 * keeperMaxAge)
	entry := &cache.Entry{
		Initialize:    json.RawMessage(initToolsOnly),
		InitializedAt: old,
		Lists:         map[string]cache.List{toolsList: {Result: json.RawMessage(`{"tools":[{"name":"old"}]}`), At: old}},
	}
	e := newKeeperEnv(t, initToolsOnly, seedStore(t, entry))
	e.clk.t = now
	e.be.set(func() { e.be.startErr = errors.New("boom") })
	e.wantAnswer(methodInitialize, initToolsOnly)
	e.wantAnswer(toolsList, `{"tools":[{"name":"old"}]}`)

	// The same entry with a working Backend is not served stale.
	e.be.set(func() { e.be.startErr = nil })
	e.wantAnswer(toolsList, `{"tools":[{"name":"a"}]}`)
}

func TestKeeperStaleListServedWhenOnlyTheListRefreshCannotStart(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	store := seedStore(t, &cache.Entry{
		Initialize:    json.RawMessage(initToolsOnly),
		InitializedAt: now,
		Lists:         map[string]cache.List{toolsList: {Result: json.RawMessage(`{"tools":[{"name":"old"}]}`), At: now.Add(-2 * keeperMaxAge)}},
	})
	e := newKeeperEnv(t, initToolsOnly, store)
	e.clk.t = now
	e.be.set(func() { e.be.startErr = errors.New("boom") })
	e.wantAnswer(toolsList, `{"tools":[{"name":"old"}]}`)
}

func TestKeeperNothingCachedAndTheStartFailsIsAnError(t *testing.T) {
	t.Parallel()
	e := newKeeperEnv(t, initAll, nil)
	e.be.set(func() { e.be.startErr = errors.New("boom") })
	for _, method := range []string{methodInitialize, toolsList} {
		_, rerr, fwd := e.answer(method)
		if rerr == nil || rerr.Code != jsonrpc.CodeInternalError || fwd {
			t.Errorf("Answer(%s) = %v, forward %v; want an internal error naming the Server", method, rerr, fwd)
		}
	}
}

func TestKeeperPaginatedListIsForwarded(t *testing.T) {
	t.Parallel()
	e := newKeeperEnv(t, initAll, nil)
	e.be.set(func() { e.be.lists[toolsList] = `{"tools":[],"nextCursor":"c"}` })
	for range 2 {
		if _, rerr, fwd := e.answer(toolsList); rerr != nil || !fwd {
			t.Fatalf("Answer = %v, forward %v; want forward", rerr, fwd)
		}
	}
	if n := e.be.count(toolsList); n != 1 {
		t.Errorf("%d tools/list requests, want 1: a paginated list is marked, not refetched", n)
	}
}

func TestKeeperListErrorWithNothingCachedIsForwarded(t *testing.T) {
	t.Parallel()
	for name, set := range map[string]func(b *keeperBackend){
		"transport": func(b *keeperBackend) { b.listErr[toolsList] = errors.New("pipe closed") },
		"rpc error": func(b *keeperBackend) { b.rpcErr[toolsList] = &jsonrpc.Error{Code: -32603, Message: "no"} },
	} {
		t.Run(name, func(t *testing.T) {
			e := newKeeperEnv(t, initAll, nil)
			e.be.set(func() { set(e.be) })
			if _, rerr, fwd := e.answer(toolsList); rerr != nil || !fwd {
				t.Errorf("Answer = %v, forward %v; want forward so the Backend says it", rerr, fwd)
			}
		})
	}
}

func TestKeeperUnadvertisedCapabilityIsMethodNotFound(t *testing.T) {
	t.Parallel()
	e := newKeeperEnv(t, initToolsOnly, nil)
	for _, method := range []string{promptsList, "resources/list", templatesList} {
		if _, rerr, fwd := e.answer(method); rerr == nil || rerr.Code != jsonrpc.CodeMethodNotFound || fwd {
			t.Errorf("Answer(%s) = %v, forward %v; want -32601", method, rerr, fwd)
		}
	}
	if n := e.be.count(promptsList); n != 0 {
		t.Errorf("%d prompts/list requests for a capability the Server lacks", n)
	}
}

func TestKeeperFailedListKeepsItsLastGoodValueAndTimestamp(t *testing.T) {
	t.Parallel()
	e := newKeeperEnv(t, initAll, nil)
	e.fill()
	filled := e.clk.now()
	e.be.reap()
	e.clk.advance(2 * keeperMaxAge)
	e.be.set(func() {
		e.be.listErr[toolsList] = errors.New("boom")
		e.be.lists[promptsList] = `{"prompts":[{"name":"p"}]}`
	})
	e.wantAnswer(methodInitialize, initAll) // Starts and Refreshes: tools/list fails, prompts/list succeeds

	e.wantAnswer(toolsList, `{"tools":[{"name":"a"}]}`)
	if got := e.k.current().Lists[toolsList].At; !got.Equal(filled) {
		t.Errorf("the failed list's timestamp moved to %v, want %v", got, filled)
	}
	if got := e.k.current().Lists[promptsList].At; !got.Equal(e.clk.now()) {
		t.Errorf("the good list's timestamp = %v, want %v", got, e.clk.now())
	}
}

// A Refresh bounds each list request by the start timeout, not the whole Refresh.
const keeperListTimeout = 200 * time.Millisecond

func TestKeeperEachListRequestGetsItsOwnTimeout(t *testing.T) {
	t.Parallel()
	e := newKeeperEnv(t, initAll, nil)
	e.k.startTimeout = keeperListTimeout // before any Start
	e.be.set(func() { e.be.failOnDoneCtx = true })
	slow := keeperListTimeout*3/5 + time.Millisecond
	fresh := map[string]string{
		toolsList:        `{"tools":[{"name":"t"}]}`,
		promptsList:      `{"prompts":[{"name":"p"}]}`,
		"resources/list": `{"resources":[{"uri":"r"}]}`,
		templatesList:    `{"resourceTemplates":[{"uriTemplate":"u"}]}`,
	}
	e.be.set(func() {
		for m, v := range fresh {
			e.be.lists[m] = v
			e.be.delay[m] = slow // four lists take more than twice the timeout in all
		}
	})
	e.fill()
	for m, v := range fresh {
		if got := string(e.k.current().Lists[m].Result); got != v {
			t.Errorf("Cache entry %s = %q, want %q", m, got, v)
		}
	}
}

func TestKeeperHungListTimesOutAloneAndKeepsItsLastGoodValue(t *testing.T) {
	t.Parallel()
	e := newKeeperEnv(t, initAll, nil)
	e.fill()
	filled := e.clk.now()
	e.be.reap()
	e.clk.advance(2 * keeperMaxAge)
	e.k.startTimeout = keeperListTimeout // the first Refresh is over
	e.be.set(func() {
		e.be.failOnDoneCtx = true
		e.be.block[toolsList] = true // never released: only its ctx ends it
		e.be.lists[promptsList] = `{"prompts":[{"name":"p"}]}`
	})
	e.wantAnswer(methodInitialize, initAll)

	e.wantAnswer(toolsList, `{"tools":[{"name":"a"}]}`)
	if got := e.k.current().Lists[toolsList].At; !got.Equal(filled) {
		t.Errorf("the hung list's timestamp moved to %v, want %v", got, filled)
	}
	e.wantAnswer(promptsList, `{"prompts":[{"name":"p"}]}`)
	if got := e.k.current().Lists[promptsList].At; !got.Equal(e.clk.now()) {
		t.Errorf("the other list's timestamp = %v, want %v", got, e.clk.now())
	}
}

// changeThenRefresh fills with the Backend's current lists, then changes them
// through set and Refreshes by a new Start.
func changeThenRefresh(e *keeperEnv, set func(b *keeperBackend)) {
	e.fill()
	e.be.reap()
	e.clk.advance(2 * keeperMaxAge)
	e.be.set(func() { set(e.be) })
	e.wantAnswer(methodInitialize, e.be.init2s())
}

func TestKeeperAnnouncesOnlyARealChangeOfADeclaredList(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		init string
		set  func(b *keeperBackend)
		want []string
	}{
		{"changed and declared", initAll,
			func(b *keeperBackend) { b.lists[toolsList] = `{"tools":[{"name":"b"}]}` },
			[]string{toolsChanged}},
		{"same list, other key order and spacing", initAll,
			func(b *keeperBackend) { b.lists[toolsList] = `{ "tools" : [ {"name":"a"} ] }` },
			nil},
		{"changed but listChanged not declared", initQuiet,
			func(b *keeperBackend) { b.lists[toolsList] = `{"tools":[{"name":"b"}]}` },
			nil},
		{"resource templates are never announced", initAll,
			func(b *keeperBackend) { b.lists[templatesList] = `{"resourceTemplates":[{"name":"t"}]}` },
			nil},
		{"two lists changed", initAll,
			func(b *keeperBackend) {
				b.lists[toolsList] = `{"tools":[]}`
				b.lists[promptsList] = `{"prompts":[{"name":"p"}]}`
			},
			[]string{toolsChanged, "notifications/prompts/list_changed"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			e := newKeeperEnv(t, tt.init, nil)
			changeThenRefresh(e, tt.set)
			if got := e.announces(); !slices.Equal(got, tt.want) {
				t.Errorf("announced %v, want %v", got, tt.want)
			}
		})
	}
}

// Integers above 2^53 that differ are a change, though a float64 would round
// them alike.
func TestKeeperAnnouncesAChangeOfALargeInteger(t *testing.T) {
	t.Parallel()
	e := newKeeperEnv(t, initAll, nil)
	e.be.set(func() { e.be.lists[toolsList] = `{"tools":[{"name":"a","n":9007199254740992}]}` })
	changeThenRefresh(e, func(b *keeperBackend) { b.lists[toolsList] = `{"tools":[{"name":"a","n":9007199254740993}]}` })
	if got := e.announces(); !slices.Equal(got, []string{toolsChanged}) {
		t.Errorf("announced %v, want one tools/list_changed", got)
	}
}

func TestKeeperListChangedRelistsAndAnnouncesARealChange(t *testing.T) {
	t.Parallel()
	e := newKeeperEnv(t, initAll, nil)
	e.fill()
	e.be.set(func() { e.be.lists[toolsList] = `{"tools":[{"name":"b"}]}` })
	e.k.ListChanged(toolsList)
	waitFor(t, "the announcement", func() bool { return len(e.announces()) == 1 })
	e.wantAnswer(toolsList, `{"tools":[{"name":"b"}]}`)
	if got := e.announces(); !slices.Equal(got, []string{toolsChanged}) {
		t.Errorf("announced %v, want one tools/list_changed", got)
	}
}

// A paginated list cannot be compared, so the Backend's own list_changed for
// it is passed on rather than suppressed. A Refresh at Start still announces
// nothing for it: no Backend said it changed.
func TestKeeperListChangedOfAPaginatedListIsAnnounced(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct{ name, before, after string }{
		{"stays paginated", `{"tools":[],"nextCursor":"c"}`, `{"tools":[],"nextCursor":"d"}`},
		{"becomes paginated", `{"tools":[]}`, `{"tools":[],"nextCursor":"c"}`},
		{"stops being paginated", `{"tools":[],"nextCursor":"c"}`, `{"tools":[]}`},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			e := newKeeperEnv(t, initAll, nil)
			e.be.set(func() { e.be.lists[toolsList] = tt.before })
			e.fill()
			e.be.set(func() { e.be.lists[toolsList] = tt.after })
			e.k.ListChanged(toolsList)
			e.k.Close() // waits for the relist
			if got := e.announces(); !slices.Equal(got, []string{toolsChanged}) {
				t.Errorf("announced %v, want one tools/list_changed", got)
			}
		})
	}
	t.Run("not on a Refresh", func(t *testing.T) {
		t.Parallel()
		e := newKeeperEnv(t, initAll, nil)
		e.be.set(func() { e.be.lists[toolsList] = `{"tools":[],"nextCursor":"c"}` })
		changeThenRefresh(e, func(b *keeperBackend) { b.lists[toolsList] = `{"tools":[],"nextCursor":"d"}` })
		e.k.Close()
		if got := e.announces(); len(got) != 0 {
			t.Errorf("a Refresh announced %v for a paginated list", got)
		}
	})
}

// The Backend's list_changed holds it from the moment it arrives, so the idle
// reaper cannot stop it before the relist is sent and strand the change.
func TestKeeperListChangedHoldsTheBackendAgainstAReap(t *testing.T) {
	t.Parallel()
	e := newKeeperEnv(t, initAll, nil)
	e.fill()
	e.be.set(func() {
		e.be.failStopped = true
		e.be.lists[toolsList] = `{"tools":[{"name":"b"}]}`
	})
	e.k.ListChanged(toolsList)
	if e.be.idleReap() {
		t.Fatal("the idle reaper stopped the Backend while a relist was due")
	}
	e.k.Close()
	if got := e.announces(); !slices.Equal(got, []string{toolsChanged}) {
		t.Errorf("announced %v, want one tools/list_changed", got)
	}
	if n := e.be.heldNow(); n != 0 {
		t.Errorf("%d holds left after the relist", n)
	}
}

func TestKeeperSpuriousListChangedSendsNothing(t *testing.T) {
	t.Parallel()
	e := newKeeperEnv(t, initAll, nil)
	e.fill()
	e.k.ListChanged(toolsList)
	e.k.Close() // waits for the relist
	if n := e.be.count(toolsList); n != 2 {
		t.Errorf("%d tools/list requests, want the fill's and one relist", n)
	}
	if got := e.announces(); len(got) != 0 {
		t.Errorf("an unchanged list announced %v", got)
	}
}

func TestKeeperListChangedBeforeAnyEntryFetchesNothing(t *testing.T) {
	t.Parallel()
	e := newKeeperEnv(t, initAll, nil)
	e.k.ListChanged(toolsList)
	e.k.Close()
	if n := e.be.count(toolsList); n != 0 {
		t.Errorf("%d tools/list requests with nothing cached, want none: the Start's Refresh fills it", n)
	}
}

func TestKeeperListChangedBurstRunsOneRelistAndOneRerun(t *testing.T) {
	t.Parallel()
	e := newKeeperEnv(t, initAll, nil)
	e.fill()
	e.be.set(func() { e.be.block[toolsList] = true })

	e.k.ListChanged(toolsList)
	<-e.be.entered // the relist is in the Backend
	for range 10 {
		e.k.ListChanged(toolsList)
	}
	if n := e.be.count(toolsList); n != 2 {
		t.Fatalf("%d tools/list requests while one is out, want the fill's and that one", n)
	}
	close(e.be.release)
	e.k.Close()
	if n := e.be.count(toolsList); n != 3 {
		t.Errorf("%d tools/list requests after the burst, want 3 (fill, relist, one rerun)", n)
	}
}

func TestKeeperConcurrentAnswersShareOneRefresh(t *testing.T) {
	t.Parallel()
	const callers = 6
	e := newKeeperEnv(t, initAll, nil)
	e.be.set(func() { e.be.block[toolsList] = true })

	var wg sync.WaitGroup
	results := make([]string, callers)
	for i := range callers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			res, _, _ := e.k.Answer(context.Background(), toolsList)
			results[i] = string(res)
		}()
	}
	<-e.be.entered // the one Refresh is in the Backend
	waitFor(t, "every caller to reach the Backend", func() bool { return e.be.acquired() == callers })
	close(e.be.release)
	wg.Wait()

	for i, got := range results {
		if got != `{"tools":[{"name":"a"}]}` {
			t.Errorf("caller %d got %q", i, got)
		}
	}
	if e.be.startCount() != 1 || e.be.count(toolsList) != 1 {
		t.Errorf("%d Starts, %d tools/list requests; want 1 and 1", e.be.startCount(), e.be.count(toolsList))
	}
}

func TestKeeperCloseWaitsForARunningRefresh(t *testing.T) {
	t.Parallel()
	e := newKeeperEnv(t, initAll, nil)
	e.be.set(func() { e.be.block[toolsList] = true; e.be.ignoreCtx = true })
	release, err := e.be.Acquire(context.Background()) // a Start: its Refresh is now running
	if err != nil {
		t.Fatal(err)
	}
	release()
	<-e.be.entered

	closed := make(chan struct{})
	go func() { e.k.Close(); close(closed) }()
	select {
	case <-closed:
		t.Fatal("Close returned while a Refresh was still running")
	case <-time.After(50 * time.Millisecond):
	}
	close(e.be.release)
	<-closed
	if e.be.heldNow() != 0 {
		t.Errorf("%d holds left after Close, want 0", e.be.heldNow())
	}
	if e.k.current() == nil {
		t.Error("the running Refresh did not finish its write before Close returned")
	}
}

// expiredRefreshEnv is a filled keeper whose Backend runs and whose entry has
// expired, with tools/list blocked in the Backend, so the next Answer starts a
// Refresh from the caller's side.
func expiredRefreshEnv(t *testing.T) *keeperEnv {
	t.Helper()
	e := newKeeperEnv(t, initAll, nil)
	e.fill()
	e.clk.advance(2 * keeperMaxAge)
	e.be.set(func() {
		e.be.block[toolsList] = true
		e.be.lists[toolsList] = `{"tools":[{"name":"b"}]}`
	})
	return e
}

func TestKeeperCloseWaitsForARefreshACallerTriggered(t *testing.T) {
	t.Parallel()
	e := expiredRefreshEnv(t)
	e.be.set(func() { e.be.ignoreCtx = true })
	answered := make(chan struct{})
	go func() { e.k.Answer(context.Background(), toolsList); close(answered) }()
	<-e.be.entered

	closed := make(chan struct{})
	go func() { e.k.Close(); close(closed) }()
	select {
	case <-closed:
		t.Fatal("Close returned while the caller's Refresh was still running")
	case <-time.After(50 * time.Millisecond):
	}
	close(e.be.release)
	<-closed
	if got := string(e.k.current().Lists[toolsList].Result); got != `{"tools":[{"name":"b"}]}` {
		t.Errorf("entry holds %q after Close, want the Refresh's write", got)
	}
	<-answered
	if e.be.heldNow() != 0 {
		t.Errorf("%d holds left, want 0", e.be.heldNow())
	}
}

func TestKeeperCallerCancellingDoesNotCutShortAnotherCallersRefresh(t *testing.T) {
	t.Parallel()
	e := expiredRefreshEnv(t)
	first, cancel := context.WithCancel(context.Background())
	firstDone := make(chan struct{})
	go func() { e.k.Answer(first, toolsList); close(firstDone) }() // starts the Refresh
	<-e.be.entered
	got := make(chan string, 1)
	go func() {
		res, _, _ := e.k.Answer(context.Background(), toolsList)
		got <- string(res)
	}()
	waitFor(t, "the second caller to wait on the Refresh", func() bool { return e.be.acquired() == 3 })

	cancel()
	<-firstDone
	close(e.be.release)
	if res := <-got; res != `{"tools":[{"name":"b"}]}` {
		t.Errorf("the second caller got %q, want the Refresh's fresh list", res)
	}
	if n := e.be.count(toolsList); n != 2 { // the fill, then one Refresh
		t.Errorf("%d tools/list requests, want 2: the cancelled caller's Refresh must not repeat", n)
	}
	waitFor(t, "the Refresh to release its hold", func() bool { return e.be.heldNow() == 0 })
}

func TestKeeperCallerRefreshAfterCloseDoesNotStart(t *testing.T) {
	t.Parallel()
	e := expiredRefreshEnv(t)
	e.k.Close()
	if err := e.k.refreshWait(context.Background(), e.k.initializeStale); err == nil {
		t.Error("refreshWait after Close started a Refresh")
	}
	if n := e.be.count(toolsList); n != 1 { // only the fill
		t.Errorf("%d tools/list requests, want 1", n)
	}
	if e.be.heldNow() != 0 {
		t.Errorf("%d holds left, want 0", e.be.heldNow())
	}
}

func TestKeeperStartedAfterCloseOnlyReleasesTheHold(t *testing.T) {
	t.Parallel()
	e := newKeeperEnv(t, initAll, nil)
	e.k.Close()
	released := false
	e.k.Started(json.RawMessage(initAll), func() { released = true })
	if !released {
		t.Error("the Start's hold was not released")
	}
	if n := e.be.count(toolsList); n != 0 {
		t.Errorf("%d requests after Close, want none", n)
	}
}

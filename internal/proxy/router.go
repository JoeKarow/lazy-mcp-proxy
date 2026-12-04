package proxy

import (
	"context"
	"errors"
	"log/slog"
	"sync"

	"github.com/JoeKarow/lazy-mcp-proxy/internal/backend"
	"github.com/JoeKarow/lazy-mcp-proxy/internal/config"
	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
)

// serverRoute is the router for one Server: its Sessions, its Backend and
// the map from Backend ids back to the Session request that owns them
// (ADR 0003, id remap). Session ids and client request ids never reach the
// Backend; every request goes out under the Backend's own integer counter.
type serverRoute struct {
	p       *Proxy
	srv     *config.Server
	backend *backend.Backend
	log     *slog.Logger
	ctx     context.Context // ends when the route closes
	cancel  context.CancelFunc
	cache   routeCache // the Server's Cache entry (cache.go)

	refreshes sync.WaitGroup // Refreshes started by a Backend Start

	mu       sync.Mutex
	sessions map[string]*session
	pending  map[int64]pendingCall // Backend request id -> originator
}

// pendingCall is a request sent to the Backend and not yet answered.
type pendingCall struct {
	sess     *session
	clientID jsonrpc.ID
	release  func() // the In flight hold, released when the call is answered
	// internal, when set, is where the answer goes instead of a Session: the
	// proxy's own requests (Refresh).
	internal chan<- *jsonrpc.Response
}

// answer delivers the Backend's response (or its loss) to whoever waits.
func (c pendingCall) answer(resp *jsonrpc.Response) {
	if c.internal != nil {
		c.internal <- resp // buffered: never blocks
		return
	}
	c.release()
	c.sess.reply(&jsonrpc.Response{ID: c.clientID, Result: resp.Result, Error: resp.Error})
}

func newServerRoute(p *Proxy, srv *config.Server) *serverRoute {
	rt := &serverRoute{
		p:        p,
		srv:      srv,
		log:      p.log.With("server", srv.Name),
		sessions: map[string]*session{},
		pending:  map[int64]pendingCall{},
	}
	rt.ctx, rt.cancel = context.WithCancel(context.Background())
	rt.initCache()
	rt.backend = backend.New(backend.Options{
		Server:    srv,
		Logger:    p.log,
		Version:   p.version,
		OnMessage: rt.fromBackend,
		OnStart:   rt.backendStarted,
		OnExit:    rt.backendExited,
		StopWait:  p.timing.StopWait,
	})
	return rt
}

// acquire is the one place the router obtains a Backend for a request,
// starting it if need be. The hold it returns keeps the item In flight (ADR
// 0006): the caller releases it when the Backend has answered. Start sharing
// extends it in a later slice.
func (rt *serverRoute) acquire(ctx context.Context) (release func(), err error) {
	return rt.backend.Acquire(ctx)
}

// forward sends a Session's request to the Backend under a fresh id and
// arranges for the answer to find its way back. It runs off the Session's
// read loop because it may wait for a Start.
func (rt *serverRoute) forward(s *session, req *jsonrpc.Request) {
	release, err := rt.acquire(s.ctx)
	if err != nil {
		s.reply(&jsonrpc.Response{ID: req.ID, Error: rpcError(err)})
		return
	}
	id := rt.backend.NextID()
	key := id.Raw().(int64)
	rt.mu.Lock()
	rt.pending[key] = pendingCall{sess: s, clientID: req.ID, release: release}
	rt.mu.Unlock()
	err = rt.backend.Send(s.ctx, &jsonrpc.Request{ID: id, Method: req.Method, Params: req.Params})
	if err != nil {
		rt.mu.Lock()
		delete(rt.pending, key)
		rt.mu.Unlock()
		release()
		s.reply(&jsonrpc.Response{ID: req.ID, Error: rpcError(err)})
	}
}

// fromBackend routes one message the Backend sent.
func (rt *serverRoute) fromBackend(msg jsonrpc.Message) {
	switch m := msg.(type) {
	case *jsonrpc.Response:
		key, ok := m.ID.Raw().(int64)
		if !ok {
			return
		}
		rt.mu.Lock()
		call, ok := rt.pending[key]
		delete(rt.pending, key)
		rt.mu.Unlock()
		if !ok {
			rt.log.Debug("response for an unknown request id", "id", key)
			return
		}
		call.answer(m)
	case *jsonrpc.Request:
		if !m.IsCall() {
			return // notifications from the Backend are routed in later slices
		}
		// Server-to-client requests are routed in a later slice (ADR 0003);
		// until then answer at once so the Backend never waits on us.
		err := rt.backend.Send(context.Background(), &jsonrpc.Response{
			ID:    m.ID,
			Error: &jsonrpc.Error{Code: jsonrpc.CodeMethodNotFound, Message: "server to client requests are not supported yet"},
		})
		if err != nil {
			rt.log.Debug("answering a backend request failed", "err", err)
		}
	}
}

// backendExited errors every request that was waiting on the dead Backend.
func (rt *serverRoute) backendExited(error) {
	rt.mu.Lock()
	calls := rt.pending
	rt.pending = map[int64]pendingCall{}
	rt.mu.Unlock()
	for _, call := range calls {
		call.answer(&jsonrpc.Response{
			Error: &jsonrpc.Error{Code: jsonrpc.CodeInternalError, Message: "backend exited"},
		})
	}
}

// rpcError maps an error from the Backend layer to a JSON-RPC error.
func rpcError(err error) *jsonrpc.Error {
	var se *backend.StartError
	if errors.As(err, &se) {
		return &jsonrpc.Error{Code: int64(se.Code), Message: se.Error()}
	}
	return &jsonrpc.Error{Code: jsonrpc.CodeInternalError, Message: err.Error()}
}

func (rt *serverRoute) session(id string) *session {
	rt.mu.Lock()
	defer rt.mu.Unlock()
	return rt.sessions[id]
}

// close ends every Session and stops the Backend.
func (rt *serverRoute) close() {
	rt.cancel()
	rt.mu.Lock()
	all := make([]*session, 0, len(rt.sessions))
	for _, s := range rt.sessions {
		all = append(all, s)
	}
	rt.mu.Unlock()
	for _, s := range all {
		s.close()
	}
	rt.backend.Stop()
	rt.refreshes.Wait()
}

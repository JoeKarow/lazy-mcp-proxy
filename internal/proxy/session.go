package proxy

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

const (
	sessionHeader         = "Mcp-Session-Id"
	protocolVersionHeader = "Mcp-Protocol-Version"
	maxRequestBody        = 4 << 20

	// JSON-RPC code for an unknown Session (ADR 0002).
	codeUnknownSession = -32001
)

// session is one client's connection to one Server, from its initialize
// until it ends (ADR 0002). Its HTTP framing is a raw go-sdk
// StreamableServerTransport used as a Connection, with no mcp.Server on top
// (ADR 0001). A Session never keeps a Backend running.
type session struct {
	id        string
	route     *serverRoute
	transport *mcp.StreamableServerTransport
	conn      mcp.Connection
	version   string // the Backend's protocol version, which the client is told
	ctx       context.Context
	cancel    context.CancelFunc

	// Client capabilities a Backend request may need, from its initialize.
	roots, elicitation atomic.Bool

	mu           sync.Mutex
	openRequests int // HTTP requests in progress, GET streams included
	timer        *time.Timer
	closed       bool
}

// serveMCP handles every request to /servers/<name>/mcp.
func (rt *serverRoute) serveMCP(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodPost:
		rt.servePOST(w, r)
	case http.MethodGet:
		rt.serveGET(w, r)
	case http.MethodDelete:
		rt.serveDELETE(w, r)
	default:
		w.Header().Set("Allow", "GET, POST, DELETE")
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
	}
}

func (rt *serverRoute) servePOST(w http.ResponseWriter, r *http.Request) {
	if mediaType(r.Header.Get("Content-Type")) != "application/json" {
		http.Error(w, "Content-Type must be 'application/json'", http.StatusUnsupportedMediaType)
		return
	}
	if jsonOK, streamOK := accepts(r.Header.Values("Accept")); !jsonOK || !streamOK {
		http.Error(w, "Accept must contain both 'application/json' and 'text/event-stream'", http.StatusBadRequest)
		return
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxRequestBody))
	if err != nil {
		http.Error(w, "failed to read body", http.StatusBadRequest)
		return
	}
	if r.Header.Get(sessionHeader) == "" {
		rt.postWithoutSession(w, r, body)
		return
	}
	s := rt.lookup(w, r)
	if s == nil {
		return
	}
	s.serve(w, r, body)
}

// postWithoutSession admits only a legacy initialize. Anything else with no
// Session (Claude Code's server/discover probe, a stray call) is a modern
// request and gets 400 + -32600, which makes the client fall back (ADR 0002).
func (rt *serverRoute) postWithoutSession(w http.ResponseWriter, r *http.Request, body []byte) {
	msg, err := jsonrpc.DecodeMessage(body)
	if err != nil {
		rt.writeRPCError(w, http.StatusBadRequest, nil, jsonrpc.CodeParseError, "parse error")
		return
	}
	req, ok := msg.(*jsonrpc.Request)
	if !ok || !req.IsCall() || req.Method != "initialize" {
		var id any
		if ok && req.IsCall() {
			id = req.ID.Raw()
		}
		rt.writeRPCError(w, http.StatusBadRequest, id, jsonrpc.CodeInvalidRequest,
			"a Session must start with initialize; this server speaks the legacy protocol only")
		return
	}
	// initialize is answered from the Cache entry; only a cold or expired one
	// starts a Backend, and a failed cold Start is the client's initialize error.
	result, rerr, _ := rt.cache.Answer(r.Context(), methodInitialize)
	if rerr != nil {
		writeSSEError(w, req.ID.Raw(), rerr)
		return
	}
	s, err := rt.newSession(result)
	if errors.Is(err, errShutdown) {
		rt.writeRPCError(w, http.StatusServiceUnavailable, req.ID.Raw(), jsonrpc.CodeInternalError, err.Error())
		return
	}
	if err != nil {
		rt.writeRPCError(w, http.StatusInternalServerError, req.ID.Raw(), jsonrpc.CodeInternalError, err.Error())
		return
	}
	s.serve(w, r, body)
}

func (rt *serverRoute) serveGET(w http.ResponseWriter, r *http.Request) {
	if _, streamOK := accepts(r.Header.Values("Accept")); !streamOK {
		http.Error(w, "Accept must contain 'text/event-stream' for GET requests", http.StatusBadRequest)
		return
	}
	if r.Header.Get(sessionHeader) == "" {
		http.Error(w, "GET requires an Mcp-Session-Id header", http.StatusBadRequest)
		return
	}
	s := rt.lookup(w, r)
	if s == nil {
		return
	}
	rt.p.activeSSE.Add(1)
	defer rt.p.activeSSE.Add(-1)
	s.serve(w, r, nil)
}

func (rt *serverRoute) serveDELETE(w http.ResponseWriter, r *http.Request) {
	if r.Header.Get(sessionHeader) == "" {
		http.Error(w, "DELETE requires an Mcp-Session-Id header", http.StatusBadRequest)
		return
	}
	s := rt.lookup(w, r)
	if s == nil {
		return
	}
	s.close()
	w.WriteHeader(http.StatusNoContent)
}

// lookup finds the request's Session, or writes the answer for why not: an
// unknown id is HTTP 404 + -32001 (the 404 is what makes a client
// re-initialise), a protocol version other than the Backend's is 400.
func (rt *serverRoute) lookup(w http.ResponseWriter, r *http.Request) *session {
	s := rt.session(r.Header.Get(sessionHeader))
	if s == nil {
		rt.writeRPCError(w, http.StatusNotFound, nil, codeUnknownSession, "session not found")
		return nil
	}
	if v := r.Header.Get(protocolVersionHeader); v != "" && v != s.version {
		http.Error(w, "Bad Request: unsupported protocol version "+v, http.StatusBadRequest)
		return nil
	}
	return s
}

// newSession mints a Session on this Server and starts reading its messages.
func (rt *serverRoute) newSession(initResult json.RawMessage) (*session, error) {
	version, err := protocolVersionOf(initResult)
	if err != nil {
		return nil, err
	}
	s := &session{
		id:        rand.Text(), // ASCII, within 0x21-0x7E
		route:     rt,
		version:   version,
		transport: &mcp.StreamableServerTransport{},
	}
	s.transport.SessionID = s.id
	s.ctx, s.cancel = context.WithCancel(context.Background())
	if s.conn, err = s.transport.Connect(s.ctx); err != nil {
		return nil, err
	}
	rt.mu.Lock()
	if rt.ctx.Err() != nil { // close began: its sweep of the Sessions may have passed
		rt.mu.Unlock()
		_ = s.conn.Close()
		s.cancel()
		return nil, errShutdown
	}
	rt.sessions[s.id] = s
	rt.mu.Unlock()
	s.mu.Lock()
	s.timer = time.AfterFunc(rt.p.timing.SessionExpiry, s.expire)
	s.mu.Unlock()
	rt.log.Info("session opened", "session", s.id)
	go s.readLoop()
	return s, nil
}

func protocolVersionOf(result json.RawMessage) (string, error) {
	var got struct {
		ProtocolVersion string `json:"protocolVersion"`
	}
	err := json.Unmarshal(result, &got)
	return got.ProtocolVersion, err
}

// serve hands one HTTP request to the transport, counting it as activity for
// as long as it lasts (a GET stream lasts until it closes).
func (s *session) serve(w http.ResponseWriter, r *http.Request, body []byte) {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		s.route.writeRPCError(w, http.StatusNotFound, nil, codeUnknownSession, "session not found")
		return
	}
	s.openRequests++
	s.mu.Unlock()
	defer s.end()
	if body != nil {
		r.Body = io.NopCloser(bytes.NewReader(body))
	}
	s.transport.ServeHTTP(w, r)
}

// end notes the end of an HTTP request: Session expiry counts from here.
func (s *session) end() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.openRequests--
	if s.timer != nil && !s.closed {
		s.timer.Reset(s.route.p.timing.SessionExpiry)
	}
}

// expire ends the Session if it has gone the expiry with no request and no
// open stream. A request in progress postpones it to that request's end.
func (s *session) expire() {
	s.mu.Lock()
	idle := s.openRequests == 0
	s.mu.Unlock()
	if idle {
		s.route.log.Info("session expired", "session", s.id)
		s.close()
	}
}

// close ends the Session. What it still has In flight is cancelled the way a
// client cancel is, and its subscriptions go (multiplex.go).
func (s *session) close() {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return
	}
	s.closed = true
	if s.timer != nil {
		s.timer.Stop()
	}
	s.mu.Unlock()
	s.cancel()
	_ = s.conn.Close()
	s.route.mu.Lock()
	delete(s.route.sessions, s.id)
	s.route.mu.Unlock()
	s.route.sessionEnded(s)
	s.route.log.Info("session closed", "session", s.id)
}

// ID makes a Session a ledgerSession.
func (s *session) ID() string { return s.id }

// can reports whether the client advertised a capability in its initialize.
func (s *session) can(capability string) bool {
	switch capability {
	case "roots":
		return s.roots.Load()
	case "elicitation":
		return s.elicitation.Load()
	}
	return false
}

// notify sends a notification to the client over its GET stream. A Session
// without one (or already ended) misses it.
func (s *session) notify(method string, params json.RawMessage) {
	if err := s.write(&jsonrpc.Request{Method: method, Params: params}); err != nil {
		s.route.log.Debug("notification not delivered", "session", s.id, "method", method, "err", err)
	}
}

// recordCapabilities notes which Backend requests the client can answer.
func (s *session) recordCapabilities(initParams json.RawMessage) {
	var p struct {
		Capabilities map[string]json.RawMessage `json:"capabilities"`
	}
	if json.Unmarshal(initParams, &p) != nil {
		return
	}
	_, roots := p.Capabilities["roots"]
	_, elicitation := p.Capabilities["elicitation"]
	s.roots.Store(roots)
	s.elicitation.Store(elicitation)
}

// readLoop dispatches what the client sends on this Session.
func (s *session) readLoop() {
	defer s.close()
	for {
		msg, err := s.conn.Read(s.ctx)
		if err != nil {
			return
		}
		s.route.logWire("client->proxy", s.id, msg)
		if resp, ok := msg.(*jsonrpc.Response); ok { // an answer to a Backend request
			s.route.ledger.ClientResponse(s, resp)
			continue
		}
		req, ok := msg.(*jsonrpc.Request)
		if !ok {
			continue
		}
		switch {
		case !req.IsCall():
			s.route.clientNotification(s, req)
		case req.Method == methodInitialize:
			// The entry was settled when the Session was minted; answer it
			// as it stands, with no wait and no Backend.
			s.recordCapabilities(req.Params)
			s.reply(&jsonrpc.Response{ID: req.ID, Result: s.route.cache.current().Initialize})
		case req.Method == "ping":
			s.reply(&jsonrpc.Response{ID: req.ID, Result: json.RawMessage(`{}`)})
		case isCachedList(req.Method) && !hasCursor(req.Params):
			go s.route.answerList(s, req)
		case req.Method == methodSubscribe:
			go s.route.subscribe(s, req)
		case req.Method == methodUnsubscribe:
			go s.route.unsubscribe(s, req)
		default:
			go s.route.forwardRecording(s, req)
		}
	}
}

// hasCursor reports whether list params carry a cursor; such a request always
// goes to the Backend.
func hasCursor(params json.RawMessage) bool {
	var p struct {
		Cursor string `json:"cursor"`
	}
	return json.Unmarshal(params, &p) == nil && p.Cursor != ""
}

// answerList answers a first-page list request from the Cache entry, or hands
// it to the Backend when the entry cannot.
func (rt *serverRoute) answerList(s *session, req *jsonrpc.Request) {
	result, rerr, forward := rt.cache.Answer(s.ctx, req.Method)
	switch {
	case forward:
		rt.ledger.Forward(s.ctx, s, req, nil)
	case rerr != nil:
		s.reply(&jsonrpc.Response{ID: req.ID, Error: rerr})
	default:
		s.reply(&jsonrpc.Response{ID: req.ID, Result: result})
	}
}

// reply writes a response to the client. A closed Session or stream just
// drops it.
func (s *session) reply(resp *jsonrpc.Response) {
	if err := s.write(resp); err != nil {
		s.route.log.Debug("response not delivered", "session", s.id, "err", err)
	}
}

// write sends a message to the client, logging it first (issue #10).
func (s *session) write(msg jsonrpc.Message) error {
	s.route.logWire("proxy->client", s.id, msg)
	return s.conn.Write(s.ctx, msg)
}

// writeRPCError writes a plain JSON-RPC error body naming the Server (id null
// when unknown).
func (rt *serverRoute) writeRPCError(w http.ResponseWriter, status int, id any, code int64, message string) {
	body, _ := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": id, "error": rpcErrorFor(rt.srv.Name, code, message)})
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = w.Write(body)
}

// writeSSEError answers a POST that has a Session-less JSON-RPC error to give
// (a failed cold initialize) the way every POST response goes: HTTP 200 and
// one SSE message (issue #5).
func writeSSEError(w http.ResponseWriter, id any, e *jsonrpc.Error) {
	body, _ := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": id, "error": e})
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache, no-transform")
	w.WriteHeader(http.StatusOK)
	_, _ = fmt.Fprintf(w, "event: message\ndata: %s\n\n", body)
}

// mediaType returns the lower-cased media type of a Content-Type value.
func mediaType(v string) string {
	t, _, _ := strings.Cut(v, ";")
	return strings.ToLower(strings.TrimSpace(t))
}

// accepts reports whether Accept headers allow application/json and
// text/event-stream (a wildcard allows both).
func accepts(values []string) (jsonOK, streamOK bool) {
	for _, v := range values {
		for _, tok := range strings.Split(v, ",") {
			switch mediaType(tok) {
			case "application/json":
				jsonOK = true
			case "text/event-stream":
				streamOK = true
			case "*/*":
				jsonOK, streamOK = true, true
			}
		}
	}
	return jsonOK, streamOK
}

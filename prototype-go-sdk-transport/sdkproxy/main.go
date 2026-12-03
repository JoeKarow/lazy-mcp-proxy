// PROTOTYPE — throwaway. Raw go-sdk transport proxy for the spike.
//
// Client side: one mcp.StreamableServerTransport per session, used only as a
// Connection (no mcp.Server). Backend side: mcp.CommandTransport over our own
// exec.Cmd (Setpgid, stderr piped). Ids are remapped both ways.
//
// Usage: sdkproxy -port 8931 -n 5 -- <backend argv...>
// -n configures N servers (fake0..fakeN-1); only started with -eager.
package main

import (
	"bufio"
	"context"
	"crypto/rand"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/exec"
	"strings"
	"sync"
	"syscall"

	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

type route struct {
	sess   *session
	origID jsonrpc.ID
	method string
}

type session struct {
	id   string
	t    *mcp.StreamableServerTransport
	conn mcp.Connection
}

type backend struct {
	name     string
	argv     []string
	mu       sync.Mutex
	conn     mcp.Connection
	cmd      *exec.Cmd
	next     int64
	inflight map[int64]route        // proxy id -> client route
	srvReq   map[string]jsonrpc.ID  // proxy id ("p-N") -> backend's own id
	srvOwner map[string]*session    // proxy id -> session it was routed to
	initRes  json.RawMessage        // backend's initialize result
	initWait map[int64]chan *jsonrpc.Response
	sessions map[string]*session
}

func (b *backend) start() error {
	cmd := exec.Command(b.argv[0], b.argv[1:]...)
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	stderr, err := cmd.StderrPipe()
	if err != nil {
		return err
	}
	conn, err := (&mcp.CommandTransport{Command: cmd}).Connect(context.Background())
	if err != nil {
		return err
	}
	go func() {
		sc := bufio.NewScanner(stderr)
		for sc.Scan() {
			log.Printf("[%s] %s", b.name, sc.Text())
		}
	}()
	b.conn, b.cmd = conn, cmd
	log.Printf("[%s] backend pid=%d", b.name, cmd.Process.Pid)
	go b.readLoop()

	// Proxy-owned initialize + initialized (what a lazy start would replay).
	res, err := b.call("initialize", json.RawMessage(`{"protocolVersion":"2025-06-18","capabilities":{"roots":{}},"clientInfo":{"name":"lazy-mcp-proxy-spike","version":"0"}}`))
	if err != nil {
		return err
	}
	b.initRes = res.Result
	return b.conn.Write(context.Background(), &jsonrpc.Request{Method: "notifications/initialized"})
}

func (b *backend) call(method string, params json.RawMessage) (*jsonrpc.Response, error) {
	b.mu.Lock()
	b.next++
	pid := b.next
	ch := make(chan *jsonrpc.Response, 1)
	b.initWait[pid] = ch
	b.mu.Unlock()
	id, _ := jsonrpc.MakeID(float64(pid))
	if err := b.conn.Write(context.Background(), &jsonrpc.Request{ID: id, Method: method, Params: params}); err != nil {
		return nil, err
	}
	return <-ch, nil
}

func (b *backend) readLoop() {
	ctx := context.Background()
	for {
		m, err := b.conn.Read(ctx)
		if err != nil {
			log.Printf("[%s] backend read: %v", b.name, err)
			return
		}
		switch m := m.(type) {
		case *jsonrpc.Response:
			pid := idInt(m.ID)
			b.mu.Lock()
			r, ok := b.inflight[pid]
			delete(b.inflight, pid)
			w := b.initWait[pid]
			delete(b.initWait, pid)
			b.mu.Unlock()
			if w != nil {
				w <- m
				continue
			}
			if !ok {
				log.Printf("[%s] response for unknown id %v", b.name, m.ID.Raw())
				continue
			}
			err := r.sess.conn.Write(ctx, &jsonrpc.Response{ID: r.origID, Result: m.Result, Error: m.Error})
			log.Printf("[%s] -> sess %s response id=%v err=%v", b.name, short(r.sess.id), r.origID.Raw(), err)
		case *jsonrpc.Request:
			// Server→client request or notification. Spike heuristic: route to the
			// session that owns the most recent in-flight tools/call.
			target := b.originator()
			if target == nil {
				log.Printf("[%s] no originating session for %s; dropped", b.name, m.Method)
				continue
			}
			out := &jsonrpc.Request{Method: m.Method, Params: m.Params}
			if m.IsCall() {
				b.mu.Lock()
				b.next++
				pidS := fmt.Sprintf("p-%d", b.next)
				b.srvReq[pidS] = m.ID
				b.srvOwner[pidS] = target
				b.mu.Unlock()
				out.ID, _ = jsonrpc.MakeID(pidS)
			}
			// NOTE: ctx carries no related-request id (the key is unexported), so
			// the SDK routes this to the session's standalone GET stream.
			err := target.conn.Write(ctx, out)
			log.Printf("[%s] -> sess %s %s id=%v err=%v", b.name, short(target.id), m.Method, out.ID.Raw(), err)
		}
	}
}

func (b *backend) originator() *session {
	b.mu.Lock()
	defer b.mu.Unlock()
	var best int64
	var s *session
	for pid, r := range b.inflight {
		if r.method == "tools/call" && pid > best {
			best, s = pid, r.sess
		}
	}
	return s
}

func (b *backend) pump(s *session) {
	ctx := context.Background()
	for {
		m, err := s.conn.Read(ctx)
		if err != nil {
			log.Printf("[%s] sess %s closed: %v", b.name, short(s.id), err)
			b.mu.Lock()
			delete(b.sessions, s.id)
			b.mu.Unlock()
			return
		}
		switch m := m.(type) {
		case *jsonrpc.Request:
			switch {
			case m.Method == "initialize":
				var p struct {
					ProtocolVersion string `json:"protocolVersion"`
				}
				_ = json.Unmarshal(m.Params, &p)
				var res map[string]any
				_ = json.Unmarshal(b.initRes, &res)
				res["protocolVersion"] = p.ProtocolVersion // spike: echo; real proxy negotiates
				raw, _ := json.Marshal(res)
				err := s.conn.Write(ctx, &jsonrpc.Response{ID: m.ID, Result: raw})
				log.Printf("[%s] sess %s initialize answered locally err=%v", b.name, short(s.id), err)
			case m.Method == "notifications/initialized":
				// swallowed: the backend was initialized by the proxy
			case !m.IsCall():
				_ = b.conn.Write(ctx, m) // spike: notifications forwarded verbatim (cancel remap not done)
			default:
				b.mu.Lock()
				b.next++
				pid := b.next
				b.inflight[pid] = route{sess: s, origID: m.ID, method: m.Method}
				b.mu.Unlock()
				id, _ := jsonrpc.MakeID(float64(pid))
				err := b.conn.Write(ctx, &jsonrpc.Request{ID: id, Method: m.Method, Params: m.Params})
				log.Printf("[%s] sess %s %s id=%v -> backend id=%d err=%v", b.name, short(s.id), m.Method, m.ID.Raw(), pid, err)
			}
		case *jsonrpc.Response:
			// Client's answer to a server→client request.
			key, _ := m.ID.Raw().(string)
			b.mu.Lock()
			orig, ok := b.srvReq[key]
			owner := b.srvOwner[key]
			delete(b.srvReq, key)
			delete(b.srvOwner, key)
			b.mu.Unlock()
			if !ok || owner != s {
				log.Printf("[%s] sess %s unexpected response id=%v (owner match=%v)", b.name, short(s.id), m.ID.Raw(), owner == s)
				continue
			}
			err := b.conn.Write(ctx, &jsonrpc.Response{ID: orig, Result: m.Result, Error: m.Error})
			log.Printf("[%s] sess %s answered %s -> backend id=%v err=%v", b.name, short(s.id), key, orig.Raw(), err)
		}
	}
}

func (b *backend) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	sid := r.Header.Get("Mcp-Session-Id")
	b.mu.Lock()
	s := b.sessions[sid]
	b.mu.Unlock()
	if sid == "" && r.Method == http.MethodPost {
		if b.conn == nil {
			if err := b.start(); err != nil {
				http.Error(w, err.Error(), 502)
				return
			}
		}
		t := &mcp.StreamableServerTransport{SessionID: rand.Text()}
		conn, err := t.Connect(context.Background())
		if err != nil {
			http.Error(w, err.Error(), 500)
			return
		}
		s = &session{id: t.SessionID, t: t, conn: conn}
		b.mu.Lock()
		b.sessions[s.id] = s
		b.mu.Unlock()
		log.Printf("[%s] new session %s", b.name, short(s.id))
		go b.pump(s)
	}
	if s == nil {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusNotFound)
		fmt.Fprint(w, `{"jsonrpc":"2.0","id":null,"error":{"code":-32001,"message":"Session not found"}}`)
		return
	}
	if r.Method == http.MethodDelete {
		_ = s.conn.Close()
		w.WriteHeader(http.StatusNoContent)
		return
	}
	s.t.ServeHTTP(w, r)
}

func idInt(id jsonrpc.ID) int64 {
	switch v := id.Raw().(type) {
	case int64:
		return v
	case float64:
		return int64(v)
	}
	return -1
}

func short(s string) string {
	if len(s) > 6 {
		return s[:6]
	}
	return s
}

func main() {
	port := flag.Int("port", 8931, "")
	n := flag.Int("n", 1, "number of configured servers")
	eager := flag.Bool("eager", false, "start backend at boot")
	flag.Parse()
	argv := flag.Args()
	mux := http.NewServeMux()
	for i := range *n {
		b := &backend{name: fmt.Sprintf("fake%d", i), argv: argv,
			inflight: map[int64]route{}, srvReq: map[string]jsonrpc.ID{}, srvOwner: map[string]*session{},
			initWait: map[int64]chan *jsonrpc.Response{}, sessions: map[string]*session{}}
		if *eager {
			if err := b.start(); err != nil {
				log.Fatal(err)
			}
		}
		mux.Handle("/servers/"+b.name+"/mcp", b)
	}
	mux.HandleFunc("/status", func(w http.ResponseWriter, r *http.Request) { fmt.Fprint(w, `{}`) })
	log.Printf("sdkproxy pid=%d listening :%d (%d servers) backend=%s", os.Getpid(), *port, *n, strings.Join(argv, " "))
	log.Fatal(http.ListenAndServe(fmt.Sprintf("127.0.0.1:%d", *port), mux))
}

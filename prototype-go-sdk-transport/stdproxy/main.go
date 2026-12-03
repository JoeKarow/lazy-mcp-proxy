// PROTOTYPE — throwaway. Stdlib-only equivalent of sdkproxy, for the RSS and
// line-count comparison. Hand-rolls streamable HTTP in JSON-response mode
// (like mcp-proxy's json_response=True) plus a GET SSE stream per session.
//
// Usage: stdproxy -port 8932 -n 5 -- <backend argv...>
package main

import (
	"bufio"
	"crypto/rand"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"os/exec"
	"strings"
	"sync"
	"syscall"
)

type msg struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id,omitempty"`
	Method  string          `json:"method,omitempty"`
	Params  json.RawMessage `json:"params,omitempty"`
	Result  json.RawMessage `json:"result,omitempty"`
	Error   json.RawMessage `json:"error,omitempty"`
}

type session struct {
	id  string
	mu  sync.Mutex
	get chan []byte // nil when no GET stream is attached
}

type route struct {
	sess   *session
	origID json.RawMessage
	method string
	reply  chan msg
}

type backend struct {
	name     string
	argv     []string
	mu       sync.Mutex
	stdin    io.WriteCloser
	wmu      sync.Mutex
	next     int64
	inflight map[string]route
	srvReq   map[string]json.RawMessage
	srvOwner map[string]*session
	initRes  json.RawMessage
	sessions map[string]*session
}

func (b *backend) write(m msg) error {
	m.JSONRPC = "2.0"
	data, _ := json.Marshal(m)
	b.wmu.Lock()
	defer b.wmu.Unlock()
	_, err := b.stdin.Write(append(data, '\n'))
	return err
}

func (b *backend) start() error {
	cmd := exec.Command(b.argv[0], b.argv[1:]...)
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	stdin, _ := cmd.StdinPipe()
	stdout, _ := cmd.StdoutPipe()
	stderr, _ := cmd.StderrPipe()
	if err := cmd.Start(); err != nil {
		return err
	}
	b.stdin = stdin
	log.Printf("[%s] backend pid=%d", b.name, cmd.Process.Pid)
	go func() {
		sc := bufio.NewScanner(stderr)
		for sc.Scan() {
			log.Printf("[%s] %s", b.name, sc.Text())
		}
	}()
	go b.readLoop(stdout)
	r := b.forward(nil, msg{Method: "initialize", Params: json.RawMessage(`{"protocolVersion":"2025-06-18","capabilities":{"roots":{}},"clientInfo":{"name":"lazy-mcp-proxy-spike","version":"0"}}`)})
	b.initRes = r.Result
	return b.write(msg{Method: "notifications/initialized"})
}

// forward sends a call to the backend with a fresh id and waits for its reply.
func (b *backend) forward(s *session, m msg) msg {
	b.mu.Lock()
	b.next++
	pid := fmt.Sprint(b.next)
	ch := make(chan msg, 1)
	b.inflight[pid] = route{sess: s, origID: m.ID, method: m.Method, reply: ch}
	b.mu.Unlock()
	_ = b.write(msg{ID: json.RawMessage(pid), Method: m.Method, Params: m.Params})
	r := <-ch
	r.ID = m.ID
	return r
}

func (b *backend) readLoop(stdout io.Reader) {
	sc := bufio.NewScanner(stdout)
	sc.Buffer(make([]byte, 1<<20), 16<<20)
	for sc.Scan() {
		var m msg
		if json.Unmarshal(sc.Bytes(), &m) != nil {
			continue
		}
		if m.Method == "" {
			b.mu.Lock()
			r, ok := b.inflight[string(m.ID)]
			delete(b.inflight, string(m.ID))
			b.mu.Unlock()
			if ok {
				r.reply <- m
			}
			continue
		}
		target := b.originator()
		if target == nil {
			log.Printf("[%s] no originating session for %s; dropped", b.name, m.Method)
			continue
		}
		out := m
		if len(m.ID) > 0 {
			b.mu.Lock()
			b.next++
			pidS := fmt.Sprintf(`"p-%d"`, b.next)
			b.srvReq[pidS] = m.ID
			b.srvOwner[pidS] = target
			b.mu.Unlock()
			out.ID = json.RawMessage(pidS)
		}
		data, _ := json.Marshal(out)
		target.mu.Lock()
		get := target.get
		target.mu.Unlock()
		if get == nil {
			log.Printf("[%s] sess %s has no GET stream; %s rejected", b.name, short(target.id), m.Method)
			continue
		}
		get <- data
		log.Printf("[%s] -> sess %s %s id=%s", b.name, short(target.id), m.Method, out.ID)
	}
}

func (b *backend) originator() *session {
	b.mu.Lock()
	defer b.mu.Unlock()
	var best int64 = -1
	var s *session
	for pid, r := range b.inflight {
		var n int64
		fmt.Sscan(pid, &n)
		if r.method == "tools/call" && n > best {
			best, s = n, r.sess
		}
	}
	return s
}

func (b *backend) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	sid := r.Header.Get("Mcp-Session-Id")
	b.mu.Lock()
	s := b.sessions[sid]
	b.mu.Unlock()
	if sid == "" && r.Method == http.MethodPost {
		if b.stdin == nil {
			if err := b.start(); err != nil {
				http.Error(w, err.Error(), 502)
				return
			}
		}
		s = &session{id: rand.Text()}
		b.mu.Lock()
		b.sessions[s.id] = s
		b.mu.Unlock()
	}
	if s == nil {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusNotFound)
		fmt.Fprint(w, `{"jsonrpc":"2.0","id":null,"error":{"code":-32001,"message":"Session not found"}}`)
		return
	}
	w.Header().Set("Mcp-Session-Id", s.id)
	switch r.Method {
	case http.MethodGet:
		ch := make(chan []byte, 16)
		s.mu.Lock()
		s.get = ch
		s.mu.Unlock()
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(200)
		w.(http.Flusher).Flush()
		for {
			select {
			case d := <-ch:
				fmt.Fprintf(w, "event: message\ndata: %s\n\n", d)
				w.(http.Flusher).Flush()
			case <-r.Context().Done():
				s.mu.Lock()
				s.get = nil
				s.mu.Unlock()
				return
			}
		}
	case http.MethodDelete:
		b.mu.Lock()
		delete(b.sessions, s.id)
		b.mu.Unlock()
		w.WriteHeader(http.StatusNoContent)
	case http.MethodPost:
		var m msg
		if err := json.NewDecoder(r.Body).Decode(&m); err != nil {
			http.Error(w, "bad json", 400)
			return
		}
		switch {
		case m.Method == "initialize":
			var p struct {
				ProtocolVersion string `json:"protocolVersion"`
			}
			_ = json.Unmarshal(m.Params, &p)
			var res map[string]any
			_ = json.Unmarshal(b.initRes, &res)
			res["protocolVersion"] = p.ProtocolVersion
			raw, _ := json.Marshal(res)
			writeJSON(w, msg{JSONRPC: "2.0", ID: m.ID, Result: raw})
		case m.Method == "notifications/initialized":
			w.WriteHeader(202)
		case m.Method == "" && len(m.ID) > 0: // client's answer to a server→client request
			b.mu.Lock()
			orig, ok := b.srvReq[string(m.ID)]
			owner := b.srvOwner[string(m.ID)]
			delete(b.srvReq, string(m.ID))
			delete(b.srvOwner, string(m.ID))
			b.mu.Unlock()
			if ok && owner == s {
				_ = b.write(msg{ID: orig, Result: m.Result, Error: m.Error})
			}
			w.WriteHeader(202)
		case len(m.ID) == 0:
			_ = b.write(m)
			w.WriteHeader(202)
		default:
			writeJSON(w, b.forward(s, m))
		}
	}
}

func writeJSON(w http.ResponseWriter, m msg) {
	m.JSONRPC = "2.0"
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(m)
}

func short(s string) string { return s[:min(6, len(s))] }

func main() {
	port := flag.Int("port", 8932, "")
	n := flag.Int("n", 1, "number of configured servers")
	flag.Parse()
	argv := flag.Args()
	mux := http.NewServeMux()
	for i := range *n {
		b := &backend{name: fmt.Sprintf("fake%d", i), argv: argv, inflight: map[string]route{},
			srvReq: map[string]json.RawMessage{}, srvOwner: map[string]*session{}, sessions: map[string]*session{}}
		mux.Handle("/servers/"+b.name+"/mcp", b)
	}
	mux.HandleFunc("/status", func(w http.ResponseWriter, r *http.Request) { fmt.Fprint(w, `{}`) })
	log.Printf("stdproxy pid=%d listening :%d (%d servers) backend=%s", os.Getpid(), *port, *n, strings.Join(argv, " "))
	log.Fatal(http.ListenAndServe(fmt.Sprintf("127.0.0.1:%d", *port), mux))
}

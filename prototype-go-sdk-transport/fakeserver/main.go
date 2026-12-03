// PROTOTYPE — throwaway. Fake stdio MCP server for the go-sdk transport spike.
//
// Tools:
//   - echo: returns its args immediately.
//   - ask_roots: sends a progress notification, then a server→client
//     roots/list request, waits for the answer and returns it as text.
package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"os"
	"sync"
	"syscall"
)

func mustPgid() int { return syscall.Getpgrp() }

type msg struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id,omitempty"`
	Method  string          `json:"method,omitempty"`
	Params  json.RawMessage `json:"params,omitempty"`
	Result  json.RawMessage `json:"result,omitempty"`
	Error   json.RawMessage `json:"error,omitempty"`
}

var (
	outMu   sync.Mutex
	enc     = json.NewEncoder(os.Stdout)
	pendMu  sync.Mutex
	pending = map[string]chan msg{}
	nextSrv int
)

func send(m msg) {
	m.JSONRPC = "2.0"
	outMu.Lock()
	defer outMu.Unlock()
	_ = enc.Encode(m)
}

func reply(id json.RawMessage, result any) {
	b, _ := json.Marshal(result)
	send(msg{ID: id, Result: b})
}

func text(s string) map[string]any {
	return map[string]any{"content": []any{map[string]any{"type": "text", "text": s}}}
}

func main() {
	fmt.Fprintf(os.Stderr, "fake: started pid=%d pgid-leader=%v\n", os.Getpid(), os.Getpid() == mustPgid())
	sc := bufio.NewScanner(os.Stdin)
	sc.Buffer(make([]byte, 1<<20), 1<<20)
	for sc.Scan() {
		var m msg
		if err := json.Unmarshal(sc.Bytes(), &m); err != nil {
			fmt.Fprintf(os.Stderr, "fake: bad json: %v\n", err)
			continue
		}
		fmt.Fprintf(os.Stderr, "fake: <- %s\n", sc.Bytes())
		if m.Method == "" { // response to one of our requests
			pendMu.Lock()
			ch := pending[string(m.ID)]
			delete(pending, string(m.ID))
			pendMu.Unlock()
			if ch != nil {
				ch <- m
			}
			continue
		}
		go handle(m)
	}
	fmt.Fprintln(os.Stderr, "fake: stdin closed, exiting")
}

func handle(m msg) {
	switch m.Method {
	case "initialize":
		var p struct {
			ProtocolVersion string `json:"protocolVersion"`
		}
		_ = json.Unmarshal(m.Params, &p)
		reply(m.ID, map[string]any{
			"protocolVersion": p.ProtocolVersion,
			"capabilities":    map[string]any{"tools": map[string]any{"listChanged": true}},
			"serverInfo":      map[string]any{"name": "fake", "version": "0"},
		})
	case "ping":
		reply(m.ID, map[string]any{})
	case "tools/list":
		reply(m.ID, map[string]any{"tools": []any{
			map[string]any{"name": "echo", "inputSchema": map[string]any{"type": "object"}},
			map[string]any{"name": "ask_roots", "inputSchema": map[string]any{"type": "object"}},
		}})
	case "tools/call":
		var p struct {
			Name string          `json:"name"`
			Args json.RawMessage `json:"arguments"`
			Meta struct {
				ProgressToken json.RawMessage `json:"progressToken"`
			} `json:"_meta"`
		}
		_ = json.Unmarshal(m.Params, &p)
		switch p.Name {
		case "echo":
			reply(m.ID, text("echo:"+string(p.Args)))
		case "ask_roots":
			if len(p.Meta.ProgressToken) > 0 {
				b, _ := json.Marshal(map[string]any{"progressToken": p.Meta.ProgressToken, "progress": 1, "total": 2})
				send(msg{Method: "notifications/progress", Params: b})
			}
			pendMu.Lock()
			nextSrv++
			id := json.RawMessage(fmt.Sprintf(`"srv-%d"`, nextSrv))
			ch := make(chan msg, 1)
			pending[string(id)] = ch
			pendMu.Unlock()
			send(msg{ID: id, Method: "roots/list", Params: json.RawMessage(`{}`)})
			r := <-ch
			reply(m.ID, text("roots answer: "+string(r.Result)+string(r.Error)))
		default:
			b, _ := json.Marshal(map[string]any{"code": -32602, "message": "unknown tool"})
			send(msg{ID: m.ID, Error: b})
		}
	default:
		if len(m.ID) > 0 {
			b, _ := json.Marshal(map[string]any{"code": -32601, "message": "method not found"})
			send(msg{ID: m.ID, Error: b})
		}
	}
}

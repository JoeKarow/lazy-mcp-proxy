// PROTOTYPE — throwaway. Raw-HTTP client driver for the spike.
//
// Scenario:
//  1. Sessions A and B initialize and open GET streams.
//  2. A calls echo (id remap round trip).
//  3. A calls ask_roots: the backend's roots/list must reach A only; A answers
//     with file:///A and the tool result must contain it.
//  4. Session C (no GET stream) calls ask_roots, 3 s timeout.
//
// Every SSE event and POST response is printed, tagged with its session.
package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
)

var base string

type sess struct {
	name, id string
}

func post(s *sess, body string, timeout time.Duration) {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, "POST", base, strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json, text/event-stream")
	req.Header.Set("Mcp-Protocol-Version", "2025-06-18")
	if s.id != "" {
		req.Header.Set("Mcp-Session-Id", s.id)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		fmt.Printf("[%s] POST error: %v\n", s.name, err)
		return
	}
	defer resp.Body.Close()
	if id := resp.Header.Get("Mcp-Session-Id"); id != "" && s.id == "" {
		s.id = id
	}
	ct := resp.Header.Get("Content-Type")
	fmt.Printf("[%s] POST %s -> %d %s\n", s.name, method(body), resp.StatusCode, ct)
	if strings.HasPrefix(ct, "text/event-stream") {
		readSSE(s.name+" POST", resp.Body, nil)
		return
	}
	b, _ := io.ReadAll(resp.Body)
	if len(b) > 0 {
		fmt.Printf("[%s]   body: %s\n", s.name, bytes.TrimSpace(b))
	}
}

func method(body string) string {
	var m struct {
		Method string `json:"method"`
		ID     any    `json:"id"`
	}
	_ = json.Unmarshal([]byte(body), &m)
	if m.Method == "" {
		return fmt.Sprintf("response(id=%v)", m.ID)
	}
	return m.Method
}

func readSSE(tag string, r io.Reader, onData func(string)) {
	sc := bufio.NewScanner(r)
	for sc.Scan() {
		line := sc.Text()
		if d, ok := strings.CutPrefix(line, "data: "); ok {
			fmt.Printf("[%s] event: %s\n", tag, d)
			if onData != nil {
				onData(d)
			}
		}
	}
	if err := sc.Err(); err != nil {
		fmt.Printf("[%s] stream ended: %v\n", tag, err)
	}
}

func openGET(s *sess, rootURI string) {
	req, _ := http.NewRequest("GET", base, nil)
	req.Header.Set("Accept", "text/event-stream")
	req.Header.Set("Mcp-Session-Id", s.id)
	req.Header.Set("Mcp-Protocol-Version", "2025-06-18")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		fmt.Printf("[%s] GET error: %v\n", s.name, err)
		return
	}
	fmt.Printf("[%s] GET -> %d %s\n", s.name, resp.StatusCode, resp.Header.Get("Content-Type"))
	go readSSE(s.name+" GET", resp.Body, func(d string) {
		var m struct {
			ID     any    `json:"id"`
			Method string `json:"method"`
		}
		_ = json.Unmarshal([]byte(d), &m)
		if m.Method == "roots/list" && m.ID != nil {
			idb, _ := json.Marshal(m.ID)
			go post(s, fmt.Sprintf(`{"jsonrpc":"2.0","id":%s,"result":{"roots":[{"uri":%q}]}}`, idb, rootURI), 5*time.Second)
		}
	})
}

func initSess(name string) *sess {
	s := &sess{name: name}
	post(s, `{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-06-18","capabilities":{"roots":{}},"clientInfo":{"name":"driver-`+name+`","version":"0"}}}`, 5*time.Second)
	post(s, `{"jsonrpc":"2.0","method":"notifications/initialized"}`, 5*time.Second)
	return s
}

func main() {
	url := flag.String("url", "http://127.0.0.1:8931/servers/fake0/mcp", "")
	flag.Parse()
	base = *url

	fmt.Println("== 1. two sessions with GET streams")
	a, b := initSess("A"), initSess("B")
	openGET(a, "file:///A")
	openGET(b, "file:///B")
	time.Sleep(200 * time.Millisecond)

	fmt.Println("== 2. A: echo (id 7) and B: echo (id 7) — same client id, both sessions")
	post(a, `{"jsonrpc":"2.0","id":7,"method":"tools/call","params":{"name":"echo","arguments":{"from":"A"}}}`, 5*time.Second)
	post(b, `{"jsonrpc":"2.0","id":7,"method":"tools/call","params":{"name":"echo","arguments":{"from":"B"}}}`, 5*time.Second)

	fmt.Println("== 3. A: ask_roots — roots/list must reach A's stream only")
	post(a, `{"jsonrpc":"2.0","id":8,"method":"tools/call","params":{"name":"ask_roots","arguments":{},"_meta":{"progressToken":"tokA"}}}`, 5*time.Second)

	fmt.Println("== 4. C (no GET stream): ask_roots, 3 s timeout")
	c := initSess("C")
	post(c, `{"jsonrpc":"2.0","id":9,"method":"tools/call","params":{"name":"ask_roots","arguments":{}}}`, 3*time.Second)
	time.Sleep(300 * time.Millisecond)
}

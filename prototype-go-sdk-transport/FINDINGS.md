# PROTOTYPE — go-sdk transport spike (throwaway)

Answers wayfinder ticket "Can go-sdk's transport layer carry a raw multiplexing proxy?" (JoeKarow/lazy-mcp-proxy#4).
This branch is never merged.

## Run

```sh
cd prototype-go-sdk-transport && go build -o bin/ ./...
bin/sdkproxy -port 8931 -n 1 -- bin/fakeserver &   # or bin/stdproxy -port 8932 ...
bin/driver -url http://127.0.0.1:8931/servers/fake0/mcp
```

- `fakeserver`: stdio MCP server; `ask_roots` sends progress + a `roots/list` request and waits for the answer.
- `sdkproxy`: `StreamableServerTransport` per session used only as a `Connection` (no `mcp.Server`), `CommandTransport` over our own `exec.Cmd` (`Setpgid`, stderr piped and prefixed).
- `stdproxy`: same router, stdlib only, JSON-response mode + hand-rolled GET SSE.
- `driver`: raw HTTP client; sessions A and B (with GET streams), C (without).

## Results (go1.27.4, darwin/arm64, go-sdk v1.9.0)

| | sdkproxy | stdproxy |
|---|---|---|
| Driver scenario (remap, same id 7 in two sessions, roots/list to originator only, answer routed back) | pass | pass |
| Idle RSS, `-n 5`, no backends | 10.9 MB | 9.6 MB |
| Binary (default / `-s -w -trimpath`) | 12.4 / 8.3 MB | 9.5 / 6.4 MB |
| Linked packages | 235 | 199 |
| main.go lines | 302 | 278 |

SDK modules linked: go-sdk, jsonschema-go, segmentio/encoding+asm, uritemplate, x/oauth2, x/sync, x/sys, x/time.
golang-jwt is **not** linked (dead-code eliminated); x/oauth2 is (via `mcp` → `auth`).

## Findings

1. **Raw `Connection` works both ways.** `StreamableServerTransport.Connect` + `ServeHTTP` serve POST/GET without
   an `mcp.Server`; session-id header, SSE framing, stream bookkeeping are handled. `CommandTransport` accepts our
   own `exec.Cmd`: `Setpgid` and `StderrPipe` set before `Connect` work (fake reports `pgid-leader=true`).
2. **Server→client messages can only go on the GET stream.** `Write` correlates a request/notification with the
   triggering POST through `idContextKey`, which is **unexported** (the SDK's own comment says only
   `ServerSession.handle` may set it). So `notifications/progress` and `roots/list` for a tools/call land on the
   session's standalone GET stream, not that call's POST SSE stream. Correct session, wrong stream. Both target
   clients open a GET stream (research ticket #2), so it works for them; the spec says the GET stream SHOULD carry
   messages *unrelated* to in-flight requests, so this is a soft deviation.
3. **No GET stream → immediate `ErrRejected`.** Session C: `Write` returns "stream not connected", so the proxy
   can answer the backend's request with an error instead of hanging (the mcp-snooze reap-blocking pitfall).
4. **JSON-response mode is irrelevant to clients.** The raw transport always answers POSTs with SSE. Claude Code
   (TS SDK) and mcp-remote both send `Accept: application/json, text/event-stream` and handle both (#2). Losing
   it only matters if we want mcp-proxy-identical bytes on the wire.
5. **What the handler does that we must redo with the raw transport:** session map + 404 `-32001`, DELETE,
   Content-Type/Accept checks, localhost/Host/Origin protection, `Mcp-Protocol-Version` header validation
   (the transport's protocol-version context key is also unexported, so it assumes 2025-03-26 for every request),
   session timeouts. Small, but it is most of what a hand-rolled HTTP side would be anyway.
6. **`CommandTransport.Close` signals the pid, not the group.** Group SIGTERM/SIGKILL (`kill(-pgid)`) is ours either way.
7. **The router is ours in every option.** Id remap, originator tracking, server→client id remap, cancellation remap:
   ~same code in both proxies. The SDK buys HTTP/SSE framing, resumption (EventStore), keep-alive, batching, and
   2026-07-28 groundwork; hand-rolling buys the option to put progress/server requests on the call's own POST SSE stream (stdproxy
   doesn't: it is JSON-response mode, so it uses the GET stream too), ~1.3 MB RSS and ~2.9 MB binary.

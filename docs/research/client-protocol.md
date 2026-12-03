# What do Claude Code and mcp-remote speak over streamable HTTP?

Research for issue #2. Researched 2026-12-03. Treat anything tagged **[unverified]** as a lead, not a fact.

## Sources and how much to trust them

| Tag | Source | Trust |
| --- | --- | --- |
| **[spec]** | MCP spec 2026-07-28 and 2025-11-25, `modelcontextprotocol/modelcontextprotocol` @ `e1effa0`, `docs/specification/...` | Primary |
| **[mcp-remote]** | `dezer32/mcp-remote` @ `cbb22bf` (Go source, read via `gh api`, not built or run) | Primary for mcp-remote |
| **[cc-docs]** | Claude Code docs, `code.claude.com/docs/en/mcp`, `/env-vars`, `/errors` (via Context7, `/websites/code_claude`) | Primary, but silent on wire details |
| **[sdk]** | `modelcontextprotocol/typescript-sdk` branch `v1.x` @ `3b73021`, `src/client/streamableHttp.ts` | Primary for the SDK. Claude Code is built on it ([cc-docs]), but Claude Code adds its own logic on top |
| **[cc-binary]** | Strings read from the locally installed Claude Code 2.1.305 binary (`strings`, never executed). The bundle is minified. | Evidence only. It shows what the shipped code contains, not documented behaviour. Re-check on upgrade. |

Claude Code is closed source, so every Claude Code wire claim not in [cc-docs] rests on [sdk] or [cc-binary].

## Short answer

1. **Claude Code can speak 2026-07-28.** Its "v2 runtime" is built on MCP TypeScript SDK 2.0 and is the default. It probes HTTP servers for the newer revision and uses it where supported [cc-docs]. It also keeps the legacy `initialize` path.
2. **mcp-remote cannot speak 2026-07-28.** It is a 2025-03-26 stdio-to-HTTP pass-through. It uses `Mcp-Session-Id`, the GET stream, `Last-Event-ID` and the `initialize` replay, and sends no `Mcp-Method` or `Mcp-Name` headers [mcp-remote]. A 2026-07-28-only server would reject it (see below).
3. **So 2026-07-28 support is optional for v1 of the proxy, not required.** Claude Code on the v2 runtime will probe, fall back cleanly and work on a legacy-only proxy, as long as the proxy rejects the modern request the way the spec describes (a `400` the client can recognise as "not modern"). Dual-era support is the later upgrade. A legacy-only proxy must still answer correctly in the fallback path (see Design implications).
4. **Both clients can drive a legacy session model**, so the legacy design has to work for them. Client-side session handling is simple and well bounded (below).

## 1. Protocol versions

### Claude Code

- Two runtimes: v1 (TypeScript SDK 1.x) and v2 (TypeScript SDK 2.0, adds 2026-07-28). Without `MCP_SDK_GENERATION`, Claude Code uses v2 [cc-docs: env-vars, "MCP client runtimes"]. The docs name the versions where v2 became default in the "MCP client runtimes" section; `MCP_SDK_GENERATION` requires v2.1.218+.
- On v2, Claude Code "asks HTTP, stdio, and claude.ai connector servers whether they support the newer revision and uses it with those that do", and connects to every other server "as v1 does" [cc-docs].
- `MCP_PROTOCOL_NEGOTIATION=legacy|auto` controls the probe (requires v2.1.221+). Anthropic can also keep a given server on the older protocol through a feature flag Claude Code fetches [cc-docs].
- **Which version is offered in legacy `initialize`:** the bundled SDK constants are `LATEST_PROTOCOL_VERSION = "2025-11-25"` with supported list `["2025-11-25","2025-06-18","2025-03-26","2024-11-05","2024-10-07"]`, and the modern constant `"2026-07-28"` [cc-binary]. By the 2025-11-25 lifecycle rule the client "SHOULD" send the latest it supports [spec 2025-11-25 lifecycle], so expect `protocolVersion: "2025-11-25"` in `initialize`. The proxy must answer with a version it supports, ideally echoing `2025-11-25`. **[unverified on the wire]** (not observed in traffic).
- **How the HTTP probe is done is not documented.** The spec's recommended method is "attempt a modern request first; on `400`, inspect the body before falling back" [spec 2026-07-28 streamable-http, Backward Compatibility]. Claude Code's code contains `server/discover` and the modern `_meta` keys [cc-binary], but whether it probes with `server/discover` or with a first real request is **[unverified]**. Design for either.
- Fallback: [cc-docs] says Claude Code "connects to every other server as v1 does" and skips probing some servers; it does not describe what happens when a server rejects the modern request. The spec says a non-modern `4xx` body means fall back to `initialize` [spec]. Whether Claude Code follows that exactly is **[unverified]**, but it is the contract the proxy should serve.

### mcp-remote

- It **does not choose** a version. `initialize` comes from the stdio client (Claude Desktop) and is forwarded unchanged; the proxy stores a copy for replay (`firstInitialize`) [mcp-remote: `internal/proxy/proxy.go`]. What Claude Desktop offers is **[unverified]** (closed source, not in this research).
- After the `initialize` response it parses `result.protocolVersion` and sends it as `MCP-Protocol-Version` on every later request [mcp-remote: `proxy.go` `captureProtocolVersion`, `httpmcp/client.go` `setRequestHeaders`].
- Its docs and code target spec 2025-03-26 [mcp-remote: `README.md`, `CLAUDE.md`, package comment in `client.go`].
- **2026-07-28 stateless mode: no.** No `_meta` handling, no `server/discover`, no `Mcp-Method`/`Mcp-Name` headers, no fallback logic of any kind; there is nothing to fall back from [mcp-remote: whole `internal/` tree]. Because those headers are required on every modern POST [spec 2026-07-28 streamable-http, Standard Request Headers], a modern-only server rejects mcp-remote with `400`. A client sending `initialize` to a modern-only server gets an error with implementation-defined code [spec 2026-07-28 versioning, matrix row "Legacy / Modern"].

## 2. Sessions and streams

### Claude Code

- **POST `Accept`:** the SDK sends `application/json, text/event-stream` and handles both response types [sdk: `send()`; spec requires clients to support both].
- **GET SSE stream:** yes on legacy. After a `202` to `notifications/initialized` the SDK opens a GET stream (`_startOrAuthSse`) [sdk]. A `405` is treated as "no stream offered" and is not an error [sdk]. Claude Code also logs a `get_stream_404_not_reinit` event: a `404` on the GET stream with a session id does **not** trigger re-initialisation, and exhausting GET reconnects leaves the transport up because POST still works [cc-binary]. On the modern path there is no GET endpoint; it uses a held-open `subscriptions/listen` stream instead [cc-docs "Notification streams on the v2 runtime"; spec].
- **`Mcp-Session-Id`:** stored from any response header and sent on every later request along with `mcp-protocol-version` [sdk]. The SDK's `terminateSession` sends DELETE only if a session id exists and tolerates `405` [sdk]; whether Claude Code calls it on exit is **[unverified]**.
- **404 / proxy restart:** the SDK transport does not re-initialise on its own [sdk]. Claude Code's wrapper does: on a stale-session or closed-connection error during a tool call it logs "MCP session expired during tool call ... clearing connection cache for re-initialization", drops the cached connection, raises an internal `McpSessionExpiredError`, then retries the tool call once after reconnecting (`kt<1`); a second failure surfaces "MCP session expired ... send mcp_reconnect and retry" [cc-binary]. This matches the spec rule that a client "MUST start a new session by sending a new `InitializeRequest`" after a `404` [spec 2025-11-25 transports, Session Management]. Exact trigger conditions (any `404`? only JSON-RPC `-32001`?) are **[unverified]**: return `404` with a JSON-RPC error body and HTTP `404`, as the spec and the SDK's own server do (`-32001 "Session not found"`), to be safe.
- Reconnects of a dropped remote server: five attempts with exponential backoff starting at 1 s, then background retries for transient errors [cc-docs "Mid-session drops of a remote server"].
- Modern path: no sessions, no `Mcp-Session-Id`, no `Last-Event-ID` [spec 2026-07-28].

### mcp-remote

- **POST:** `Accept: application/json, text/event-stream`, handles `200` JSON (single or batch), `200` SSE, `202`, and `404` [mcp-remote: `httpmcp/client.go` `setRequestHeaders`, `doSend`, `handleOK`].
- **GET SSE:** yes. Opened only after `notifications/initialized` is delivered (the code comment says servers reject GET without a session). `405` ends the listener cleanly and permanently; `408/429/5xx` reconnect with backoff (1 s to 30 s, jitter); it sends `Last-Event-ID` on reconnect [mcp-remote: `doListen`, `CLAUDE.md`].
- **`Mcp-Session-Id`:** taken from `200`/`202` responses (ASCII 0x21-0x7E only), sent on every request, DELETE on close (`405` ignored) [mcp-remote: `session.go`, `client.go`].
- **404 / proxy restart:** a `404` on a request that carried a session id becomes `ErrSessionLost`. The shim then holds the request, stops the GET listener, clears the session id, replays the **stored original `initialize`**, replays `notifications/initialized`, replays the held requests, and restarts the listener. Up to 3 consecutive failures (window 1 min), then it answers in-flight requests with JSON-RPC `-32000` and exits. A `404` on a request with no session id is a plain error with no recovery [mcp-remote: `client.go` `emit404`, `CLAUDE.md` "Session recovery"].
- Cross-origin redirects are blocked, and `Authorization` from `--header` overrides OAuth [mcp-remote: `redirects.go`, `CLAUDE.md`]. Relevant only if the proxy ever redirects.

## 3. Client capabilities

### Claude Code

- **Legacy `initialize` capabilities:** one capability builder in the bundle returns `{roots:{listChanged:true}, elicitation:{}}`, plus `extensions` when MCP Apps are enabled [cc-binary]. The docs say Claude Code declares `elicitation: {form:{}, url:{}}` on stdio/`sse`/`http`/`ws` servers from v2.1.287 and on all 2026-07-28 connections [cc-docs]. Both are consistent with a client that sends `elicitation` and `roots` but not `sampling`. **Sampling advertisement: not found in the bundle or docs, so treat Claude Code as not offering `sampling`. [unverified]**
- **Roots:** honoured. Claude Code answers `roots/list` with the launch directory plus `--add-dir` directories and sends `notifications/roots/list_changed` when that set changes [cc-docs]. Removed from 2026-07-28 (the notification) and deprecated along with Sampling and Logging [spec 2026-07-28 changelog].
- **Elicitation:** form and URL modes [cc-docs].
- **Tasks:** on 2026-07-28 connections capabilities travel per request in `params._meta["io.modelcontextprotocol/clientCapabilities"]`, including `extensions["io.modelcontextprotocol/tasks"]` [cc-docs].
- Capabilities therefore vary per client and per era, and can vary by version of Claude Code.

### mcp-remote

- It advertises nothing itself. Capabilities in `initialize` are whatever Claude Desktop sends, forwarded verbatim [mcp-remote: `handleClientRequest`]. Claude Desktop's capabilities are **[unverified]**.
- It does forward server-initiated requests (sampling, elicitation, `roots/list`) that arrive on POST-response SSE or the GET stream to stdout, and forwards the client's JSON-RPC responses back as POSTs [mcp-remote: `handleClientResponse`, `runListener`]. So a legacy server using server-to-client requests works through it, if the response is POSTed with the right session id.

## 4. List changes

### Claude Code

- Interactive session: on `list_changed` it fetches the updated list from that server, with no reconnect. With `-p` and in the Agent SDK it refreshes only the tool list. If a refresh fails it keeps the previous tools, prompts and resources [cc-docs "Dynamic tool updates"].
- v2 runtime on a 2026-07-28 server: it receives `list_changed` on a stream it holds open (`subscriptions/listen`). On close it reopens: if it closes again within 10 s, up to 3 reopens, then it stops for that connection; if it stayed open longer than 10 s, after 5 reopens in an hour it waits about 6 hours [cc-docs "Notification streams on the v2 runtime"]. During that time it keeps the last fetched lists.
- So re-listing is real, but depends on the client receiving the notification: legacy needs the GET stream (or a request-scoped SSE) and modern needs `subscriptions/listen`.

### mcp-remote

- It does not interpret notifications. `list_changed` from the server is written to stdout as is; whether Claude Desktop re-lists is **[unverified]** (not in this research) [mcp-remote: `runListener`, `dispatchRequest`].

## Design implications for lazy-mcp-proxy

These follow from the above; they are inferences, not findings.

1. **Scope of 2026-07-28 support.** Not needed to serve either client today: mcp-remote is legacy-only, and Claude Code falls back (the fallback mechanics in Claude Code are **[unverified]**, so test it). Because the proxy answers `initialize`/list from a cache and starts backends lazily, a modern mode is attractive later (no sessions, per-request `_meta`, cacheable lists with `ttlMs`/`cacheScope` [spec 2026-07-28 changelog, minor change 5]). That is a separate decision.
2. **If legacy-only, reject modern requests in a recognisable way.** The client decides "legacy server" from a `400`/`404`/`405` whose body is not a recognised modern JSON-RPC error [spec 2026-07-28 streamable-http, Backward Compatibility]. A `404` for "unknown server name" must not look like a modern or SSE-legacy signal that sends the client down the deprecated HTTP+SSE path (that path issues a GET for an `endpoint` event [same section]). **[unverified whether Claude Code does that fallback]**.
3. **Session model (legacy).** Mint `Mcp-Session-Id` at `initialize`; answer unknown ids with `404` (JSON-RPC `-32001`); both clients re-initialise after that. A proxy restart is therefore recoverable by both: mcp-remote replays its stored `initialize` automatically, Claude Code reconnects and retries a tool call once. Session ids must be ASCII 0x21-0x7E (mcp-remote drops other ids) [mcp-remote: `session.go`].
4. **GET stream.** Either serve it, or return `405`. Both clients accept `405` (mcp-remote stops its listener for good; the SDK treats it as "no stream"). With `405`, server-initiated messages and `list_changed` can then only travel on POST-response SSE for in-flight requests, so list-change pushes would be lost to both clients on the legacy path. Serve the GET stream if lazily-started backends' `list_changed` must reach clients.
5. **Initialize from cache.** Echo the client's `protocolVersion` if supported; never advertise capabilities the proxy cannot honour. Do not cache initialize results by client capabilities blindly: Claude Code varies (`roots.listChanged`, `elicitation` form/url, `extensions`) by version and era, and the proxy forwards server-to-client requests only for capabilities the client declared.
6. **Cache key.** The inputs that vary across these clients: server name, negotiated `protocolVersion`, and (in the modern era) per-request client capabilities. List endpoints "no longer vary per-connection" in 2026-07-28 [spec changelog 1], so `(server, listKind)` plus a version-aware response shape is enough for lists; keep `initialize` results per `(server, protocolVersion)`.
7. **Do not depend on `Last-Event-ID` redelivery.** mcp-remote sends it; the 2026 spec removes it; the SDK uses it only if the server supplies event ids. Ignoring it is safe for both.
8. **Re-listing is client-driven.** Emit `notifications/{tools,prompts,resources}/list_changed` when the cache is refreshed; Claude Code re-lists on it (interactive) and mcp-remote passes it through.

## Open items (left unverified)

- Exact `protocolVersion` string and capabilities Claude Desktop sends to mcp-remote.
- Whether Claude Desktop re-lists on `list_changed`.
- Claude Code's HTTP probe sequence and exact fallback triggers, and which HTTP statuses it treats as a lost session. A cheap way to settle all of these is to run a throwaway local HTTP server that logs requests and point Claude Code at it (deliberately not done here: it needs a Claude Code session).
- Whether Claude Code advertises `sampling` (nothing found).
- Claude Code behaviour is taken from docs plus a minified binary at 2.1.305 and will drift between releases.

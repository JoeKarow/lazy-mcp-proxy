# What Claude Code and Claude Desktop send on the wire

Capture for [Capture what Claude Code and Claude Desktop send on the wire](https://github.com/JoeKarow/lazy-mcp-proxy/issues/11), 2026-12-03. Follows up the open items in [client-protocol.md](https://github.com/JoeKarow/lazy-mcp-proxy/blob/research/client-protocol/docs/research/client-protocol.md).

**Method:** a throwaway legacy streamable-HTTP server ([`wire-capture/stub.mjs`](wire-capture/stub.mjs)) that answers `initialize` with `2025-06-18`, mints `Mcp-Session-Id`, serves a GET stream and one `echo` tool, and logs every exchange as JSONL (credential-like headers redacted; no env logged). Raw logs: [`wire-capture/logs/`](wire-capture/logs/).

- **Claude Code 2.1.305:** headless `claude -p` with `--strict-mcp-config`, one run per scenario ([`run-cc.sh`](wire-capture/run-cc.sh), [`run-cc-expire.sh`](wire-capture/run-cc-expire.sh)). Its User-Agent reads `claude-code/2.1.305 (claude-desktop, agent-sdk/…)` because it ran inside the desktop app's Code tab.
- **Claude Desktop:** a temporary `wire-stub` entry in `claude_desktop_config.json` using the same `mise x go:github.com/dezer32/mcp-remote` shim as the real servers, then a Desktop restart. Log: `logs/desktop.jsonl`.

## Answers

### 1. Claude Code's 2026-07-28 probe and fallback

- First request on a new connection (no session): `POST` JSON-RPC `server/discover` (id `server-discover-probe-1`), headers `Mcp-Method: server/discover` and `MCP-Protocol-Version: 2026-07-28`, with `_meta` carrying `io.modelcontextprotocol/protocolVersion`, `clientInfo` and `clientCapabilities`.
- It fell back to legacy `initialize` on **every** rejection tried: `400` with a JSON-RPC `-32600` body, `400` with an empty body, `404` with a JSON-RPC body, `405` with an empty body. The fallback `initialize` follows within ~20 ms.
- `MCP_PROTOCOL_NEGOTIATION=legacy` skips the probe entirely; `auto` and the default behave the same.
- **For the proxy:** any of those works. Answer `server/discover` (or any session-less non-`initialize` POST) with `400` and a JSON-RPC `-32600` body.

### 2. Claude Desktop through mcp-remote

- Desktop opens **two** sessions per configured server at startup, each through its own shim: chat (`clientInfo.name: "claude-ai"`, `0.1.0`) and agent mode (`"local-agent-mode-<server>"`, `1.0.0`). User-Agent is `Go-http-client/1.1`; mcp-remote does no probe.
- Both offer `protocolVersion: "2025-11-25"` and accept the server's `2025-06-18`; mcp-remote then sends `MCP-Protocol-Version: 2025-06-18`.
- Capabilities:
  - chat: `{elicitation:{form:{},url:{}}, extensions:{"io.modelcontextprotocol/ui":{mimeTypes:["text/html;profile=mcp-app"]}}}`
  - agent mode: `{roots:{listChanged:true}, extensions:{"io.modelcontextprotocol/ui":…}}`, and it sends `notifications/roots/list_changed` ~2 s after connecting.
- Each session sends `notifications/initialized`, opens the GET stream, then `tools/list`.
- **`list_changed`:** pushed on both GET streams. The chat session re-sent `tools/list` immediately and got the new list; agent mode did not re-list. **But the model never saw the new tool.** Both chats tested (one already open, one new) were claude.ai chats reaching the server through Desktop's `remote-devices` bridge ([shared chat](https://claude.ai/share/440e8336-a479-4cb9-8e16-69209a083502)). The model's "Refreshed tools" step was a `refresh tools` call with `{"server": "remote-devices"}`: it returned only `echo` and sent no request to the stub. So the tool set the model sees is a snapshot held above the shim, taken at connect time, and only a Desktop restart changed it in this test. Not tested: whether some other Desktop path picks up the re-list.

### 3. `sampling`

Neither client offers it. Claude Code: `{roots:{listChanged:true}, elicitation:{form:{},url:{}}, extensions:{"io.modelcontextprotocol/tasks":{}}}` (same set in the `server/discover` `_meta`). Desktop: as above.

### 4. What makes Claude Code re-initialise

- The **HTTP 404 status**, whatever the body (JSON-RPC `-32001` or empty). It then re-probes (`server/discover`), re-initialises, and retries the failed `tools/call` once on the new session.
- A `-32001` error under HTTP `400` or `200` does **not**: the error goes to the model, which retried on the same dead session and gave up.
- After a 404 it opened **two** sessions in parallel (two probes, two `initialize`s), used one and dropped the other's GET stream; at the end of the run it reconnected once more. Expect duplicate `initialize` bursts after a session loss.

## Implications for lazy-mcp-proxy

- Lost sessions must be HTTP 404 (body `-32001` is fine, but the status is what counts). Matches ADR 0002.
- Modern requests: `400` + JSON-RPC `-32600` is enough for Claude Code's fallback. mcp-remote never sends one.
- Every client offers `2025-11-25` and accepts an older answer, so answering with the Backend's `2025-06-18` (ADR 0002) works for all three client sessions; the "older version" risk in ADR 0002 does not materialise.
- Desktop's chat path (via the `remote-devices` bridge) keeps the tool list it took at connect time. A stale cached list served then stays with the model until Desktop restarts, even if the proxy later fans out `list_changed` and the shim re-lists. Claude Code (interactive) re-lists.
- Each Desktop-configured Server gets two Sessions, so a Server with Desktop plus one Claude Code session has three. Session counts in `/status` will show this.
- Neither client offers sampling, so a Backend's `sampling/createMessage` can only ever be refused.

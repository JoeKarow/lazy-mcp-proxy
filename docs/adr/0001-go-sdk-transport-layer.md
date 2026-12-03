# Use go-sdk's transport layer under our own router

We keep `github.com/modelcontextprotocol/go-sdk` (v1.9.0) and use it at the transport layer only. Each client session is a raw `StreamableServerTransport` used as a `Connection`, with no `mcp.Server`. Each backend runs through `CommandTransport` over our own `exec.Cmd`, with `Setpgid` set and stderr piped. Id remapping, originator tracking and cancellation stay in our router. A spike ([`prototype/go-sdk-transport`](https://github.com/JoeKarow/lazy-mcp-proxy/tree/prototype/go-sdk-transport/prototype-go-sdk-transport)) showed it routes correctly and idles at 10.9 MB with 5 servers configured. A stdlib-only equivalent idled at 9.6 MB, and both are under the 15 MB target. The SDK gives us SSE framing, resumption, keep-alive and groundwork for 2026-07-28 for that 1.3 MB.

## Consequences

- Server→client messages raised while handling a call (progress, `roots/list`, elicitation) go out on the session's **GET stream**, not on that call's POST stream. The SDK's request-correlation context key is unexported. Both target clients hold a GET stream. When a session has none, `Write` returns `ErrRejected` at once, and the router must turn that into an error back to the backend.
- The handler-level duties are ours to write: the session map, `404`/`-32001`, DELETE, Content-Type/Accept checks, Host/Origin protection, `Mcp-Protocol-Version` validation and session timeouts.
- Responses are always SSE. The SDK leaves JSON-response mode unexported, and neither client needs it.
- `CommandTransport.Close` signals only the pid, so the reaper kills the process group itself.
- x/oauth2 and segmentio/encoding get linked in (golang-jwt is eliminated): +2.9 MB of binary, which we accept.

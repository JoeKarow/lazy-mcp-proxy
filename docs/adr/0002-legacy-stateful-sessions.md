# Legacy-only, stateful sessions that speak the backend's protocol version

Clients get the legacy streamable-HTTP protocol only: stateful in-memory Sessions keyed by `Mcp-Session-Id`, with no 2026-07-28 support in v1. `initialize` is always answered with the protocol version the Backend negotiated (the cached one), whatever version the client offered. Neither client needs 2026-07-28 today ([research](https://github.com/JoeKarow/lazy-mcp-proxy/issues/2)), and mcp-remote cannot speak it. Because the proxy forwards messages without translating them, the client and the Backend have to speak one version, and the Backend's is the one that's real.

## Considered options

- **Dual-era (legacy plus 2026-07-28) from the start:** two code paths, per-request capabilities and `subscriptions/listen`, with no current client that needs them.
- **Echo the client's version:** the proxy would claim a version the Backend doesn't speak and would have to translate the differences.
- **Persist Sessions across restarts:** both clients already recover from a 404 by re-initialising, and `initialize` is served from cache, so persistence buys nothing.

## Consequences

- Modern requests are rejected with a 400 whose body Claude Code reads as "not modern". The exact body depends on [the wire capture](https://github.com/JoeKarow/lazy-mcp-proxy/issues/11).
- A proxy restart drops every Session. Unknown ids get HTTP 404 with JSON-RPC `-32001`, and clients re-initialise.
- A client that cannot speak the Backend's version disconnects. Revisit this if Claude Desktop turns out to offer an older version.
- Adding 2026-07-28 later is additive: a second front end on the same router.

# lazy-mcp-proxy

lazy-mcp-proxy is a proxy for stdio MCP servers. It exposes each configured server as a streamable-HTTP endpoint and starts the server process only when a request needs it. It answers `initialize`, the lists and `ping` from a disk cache, so an idle server costs no process. A server that nothing has used for the idle time is stopped, and it comes back on the next call.

It is a drop-in replacement for [sparfenyuk/mcp-proxy](https://github.com/sparfenyuk/mcp-proxy) 0.15.2: the same four flags, the same `servers.json` and the same `/servers/<name>/mcp` endpoints.

## Install

```sh
go install github.com/JoeKarow/lazy-mcp-proxy@latest
```

This installs a binary named `lazy-mcp-proxy`. It needs Go 1.27 or newer. Go 1.21 and later download the toolchain themselves when toolchain downloads are enabled; with an older Go, upgrade Go first.

## Quick start

Write a `servers.json` (see [Config](#config)), then run:

```sh
lazy-mcp-proxy --host 127.0.0.1 --port 9580 --named-server-config servers.json --log-level info
```

Each enabled server is served at `http://127.0.0.1:<port>/servers/<name>/mcp`. Connect a client to it:

**Claude Code**

```sh
claude mcp add --transport http <name> http://127.0.0.1:9580/servers/<name>/mcp
```

**Claude Desktop** speaks stdio, so bridge it to the endpoint with `mcp-remote`. Add this to `claude_desktop_config.json`:

```json
{
  "mcpServers": {
    "<name>": {
      "command": "npx",
      "args": ["mcp-remote", "http://127.0.0.1:9580/servers/<name>/mcp"]
    }
  }
}
```

Claude Desktop reads a server's tool list once, when it connects. A change to the server's tools after that shows up only after Desktop reconnects.

## Config

`servers.json` uses mcp-proxy's format. The proxy's own options go under a `lazyMcpProxy` key, which mcp-proxy ignores, so the same file still works with mcp-proxy.

<!-- readme-example: servers.json -->
```json
{
  "lazyMcpProxy": { "idle": "15m" },
  "mcpServers": {
    "fetch": {
      "command": "uvx",
      "args": ["mcp-server-fetch"],
      "lazyMcpProxy": { "idle": "5m", "startTimeout": "1m" }
    },
    "homeassistant": {
      "command": "hass-mcp-bridge",
      "args": ["--stdio"],
      "env": { "HASS_URL": "http://homeassistant.local:8123" },
      "lazyMcpProxy": { "lazy": false }
    }
  }
}
```

`fetch` is lazy: it starts on the first request that needs it and stops after 5 minutes with nothing in flight. `homeassistant` is Resident (`lazy: false`): it starts when the proxy starts, is never stopped for being idle, and is restarted if it crashes.

The `lazyMcpProxy` object goes inside an `mcpServers` entry, and an optional one at the top level sets defaults for every server. Durations are Go duration strings greater than zero, such as `"30s"` or `"10m"`.

| Key | Default | Meaning |
|---|---|---|
| `lazy` | `true` | `false` makes the server Resident. Per server only, not allowed in the top-level defaults. |
| `idle` | `10m` | How long a backend may have nothing in flight before it is stopped. Ignored, with a warning, on a Resident server. |
| `startTimeout` | `30s` | How long to wait for a backend to start and initialise. |
| `cacheMaxAge` | `24h` | How long a cached list is answered without asking the backend. An expired list waits for a refresh from the backend. |

Validation is strict. Any invalid entry stops the proxy at startup, naming the server and the field but never the value. Invalid entries are a server name outside `[a-z0-9_-]+`, a missing `command`, a wrong type for `command`, `args` or `env`, a bad duration, an unknown key inside `lazyMcpProxy`, and a `type` other than `stdio`. `enabled: false` skips a server, as in mcp-proxy.

A backend gets only `HOME`, `LOGNAME`, `PATH`, `SHELL`, `TERM` and `USER` from the proxy's environment, plus the entry's `env`. `${VAR}` is not expanded.

## Flags

| Flag | Default | Meaning |
|---|---|---|
| `--host` | `127.0.0.1` | Interface to listen on. |
| `--port` | `0` | Port to listen on; `0` picks a free port. |
| `--named-server-config` | none, required | Path to `servers.json`. |
| `--log-level` | `info` | `debug`, `info`, `warn` or `error`. |

## Cache

The cache lives in `os.UserCacheDir()/lazy-mcp-proxy/`: `~/Library/Caches/lazy-mcp-proxy/` on macOS, and `$XDG_CACHE_HOME/lazy-mcp-proxy/` (default `~/.cache/lazy-mcp-proxy/`) on Linux. It is safe to delete; the proxy fills it again on the next start of each server.

## Differences from mcp-proxy 0.15.2

| mcp-proxy 0.15.2 | lazy-mcp-proxy |
|---|---|
| Starts every backend at boot and keeps it running. | Starts a backend on the first request that needs it and stops it after the idle time. `lazy: false` keeps one running. |
| Does not restart a dead backend. | Restarts on the next request, with a growing delay after repeated failures. Resident servers restart without waiting for a request. |
| Drops a backend's `list_changed` and its requests to the client. | Tells connected clients when a list really changed, and routes a backend's requests to the session that can answer. |
| Skips an invalid entry in `servers.json`. | Refuses to start on any invalid entry. Server names are limited to `[a-z0-9_-]+`. |
| SSE transport. | Dropped. Streamable HTTP only. |
| Flags beyond the four above, such as `--stateless`, `--pass-environment`, auth and CORS. | Dropped. |
| `--log-level` also accepts `WARNING` and `CRITICAL`. | Accepts `debug`, `info`, `warn` and `error`. |
| Runs on Windows. | Dropped. macOS and Linux only. |
| Reloads `servers.json` when it changes. | Dropped. Restart the proxy to pick up changes. |

## Development

```sh
go test -race ./...
go test -count=1 -run '^TestIdleRSS$' -v ./
```

The first command is the main test run. The second builds the binary with five lazy servers configured and checks that its idle RSS stays under 15 MB; it is skipped under `-race`, so CI runs it as a separate job. CI also runs `gofmt -l .`, `go vet ./...` and `staticcheck`. Build with `go build`.

## Design

Decisions are recorded in [`docs/adr/`](docs/adr/) and the vocabulary in [`GLOSSARY.md`](GLOSSARY.md).

# One root binary named lazy-mcp-proxy, installed from source by mise

`main.go` sits at the repo root of module `github.com/JoeKarow/lazy-mcp-proxy`, so `mise use go:github.com/JoeKarow/lazy-mcp-proxy` installs a binary called `lazy-mcp-proxy`. It is deliberately not named `mcp-proxy`: drop-in means the same flags, config and HTTP surface, not the same binary name. pitchfork's run line changes package at cutover anyway, and a second `mcp-proxy` on PATH would clash with the pipx shim while both are installed. Releases are annotated semver tags (`v0.1.0` onward) that mise builds from source; there are no release binaries. The version comes from `debug.ReadBuildInfo`, is logged at startup and is reported in `/status`, so no `--version` flag is added to the settled flag set. go.mod says `go 1.27.0`.

## Consequences

- Code lives in four internal packages. `internal/proxy` holds Sessions, the router, the HTTP handlers, `/status` and `New(Options)`; the integration tests and the re-exec fake Server live there too. `internal/backend` owns the process, the Start/Reap/backoff state machine (ADR 0004) and the **In flight count**: the proxy takes a hold for each In flight item and releases it, and the backend runs the idle timer and Reaps when holds reach zero. The router keeps only id maps and originators. `internal/config` parses servers.json (ADR 0005). `internal/cache` holds Cache entries.
- Router and HTTP handlers share a package because the session map is the handlers' state; splitting them would make a shallow seam.
- A Go older than 1.27 downloads a toolchain on `go install`.

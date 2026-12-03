# servers.json: namespaced options, strict validation, mcp-proxy's environment

The proxy's own options live under a `lazyMcpProxy` key: one object inside each `mcpServers` entry (`lazy`, `idle`, `startTimeout`, `cacheMaxAge`) and an optional top-level object for defaults (every option except `lazy`). mcp-proxy ignores unknown keys, so the same file still works if we roll back. A Server is Resident only with `lazy: false`. An idle time of 0 is invalid, not a second way to say Resident, and an idle time on a Resident Server is ignored with a warning. Durations are Go duration strings greater than zero. The built-in defaults are `10m` idle, `30s` start timeout and `168h` cache max age.

Unlike mcp-proxy, which skips a bad entry, any invalid entry makes the proxy fail at startup. A config typo should be loud, not leave a Server quietly missing. Invalid entries are:

- a name outside `[a-z0-9_-]+`, which is stricter than mcp-proxy;
- a missing `command`, or `command`/`args`/`env` of the wrong type;
- a bad duration;
- an unknown key inside `lazyMcpProxy`;
- a `type` other than `stdio`.

Disabled entries are validated too. Other unknown keys in an entry are ignored. `enabled: false` skips a Server, as in mcp-proxy.

A Backend's environment matches what mcp-proxy 0.15.2 gives it without `--pass-environment`, overriding the brief, which asked for config `env` to be merged over the proxy's whole environment. It is the safe set `HOME, LOGNAME, PATH, SHELL, TERM, USER` (dropping values that start with `()`), with config `env` on top. That way nothing from pitchfork's environment leaks into a Backend by accident. Backends run in the proxy's working directory, and `${VAR}` in command, args or env is never expanded.

## Considered options

- **One top-level section keyed by Server name:** it keeps entries untouched, but a Server's settings would sit away from its entry.
- **`idle: 0` as an alias for Resident:** it gives one concept two spellings that can disagree.
- **Skip invalid entries with a warning (mcp-proxy's behaviour):** it keeps healthy Servers up, but a typo goes unnoticed until a client finds the Server missing.
- **Full proxy environment plus config env (the brief):** convenient for `mise x`, but every Backend would inherit whatever pitchfork has.

## Consequences

- Validation errors name the Server and the field, never the value, because args and env hold secrets.
- Anything a Backend needs beyond the safe set has to be listed in its config `env`.

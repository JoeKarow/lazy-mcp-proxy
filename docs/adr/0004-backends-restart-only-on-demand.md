# Backends restart only on demand, behind a backoff gate

A lazy Backend is only ever started by a request that needs it. That covers the first start, a restart after a reap and a restart after a crash. Failed Starts open a gate of 1 s, 2 s, 4 s … capped at 60 s. While the gate is open, requests fail at once with `-32010` and the last failure reason, and the first request after it closes tries again. A successful Start resets the gate. Resident Servers are the one exception: they start at proxy boot, are never reaped, and come back after a crash on the same backoff without waiting for a request. With this rule a broken Server can never crash-loop while idle (the brief requires that), and a broken config can't spawn a process for every request when Claude Code fires several on connect.

A Start covers launching the process, `initialize` + `initialized`, and replaying setLevel and subscriptions. It is bounded by a 30 s timeout. A crash or the timeout during replay fails the Start like one during the handshake; a replayed request the Backend answers with an error does not. The Refresh runs after it, alongside the triggering request, and cannot fail it: a failed list keeps its last good value anyway, and making every cold call wait for each list (home-assistant's is 302 KB) adds latency for nothing.

## Considered options

- **Retry on every request, no gate:** simplest, but a broken Server spawns one process per request.
- **Restart a lazy Backend straight after a crash, with backoff:** it holds memory for a Server nobody is using and can loop while idle.
- **Make the Refresh part of the Start:** a slow or hung list would time out a Start that was otherwise fine.

## Consequences

- Backend states: stopped, starting, running, stopping, backoff. A lazy Backend that crashes goes to stopped (its In flight requests get `-32603`, ADR 0003). A crash during a Start counts toward the gate.
- Reaping and admitting requests share one lock. A request that arrives while the Backend is stopping waits until the old process group is gone, then triggers a fresh Start, and its timeout begins at that point. A Server never has two Backends.
- Stopping a Backend means closing stdin and SIGTERMing the process group, waiting 5 s, then SIGKILLing the group. On proxy shutdown In flight requests, and requests still waiting for a Start, get `-32603` before their Sessions close, and every Backend is stopped in parallel. On Linux, Pdeathsig covers a proxy that gets SIGKILLed. On macOS that case relies on the Backend seeing stdin EOF.
- Proxy error codes: `-32010` start failed (including while the gate is open), `-32011` start timed out, `-32012` server→client request timed out.

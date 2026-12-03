# Glossary

**Server**
A named entry in the proxy's server config. Clients reach it at its own endpoint, by name.
_Avoid_: backend (for the config entry), MCP server (ambiguous)

**Backend**
The running process for a Server. There is at most one per Server, shared by every Session on that Server. It is started on demand and stopped when idle.
_Avoid_: child, instance

**Session**
One client's connection to one Server, from its `initialize` until it ends. A Session outlives Backend restarts and reaps, but not a proxy restart. A Session never keeps a Backend running.
_Avoid_: connection, client (for the session itself)

**In flight**
The state of work a Backend still owes or is owed. This covers a request sent to the Backend and not yet answered (a cancelled request stays In flight for a short grace period), and a Backend's request to a Session that has not been answered yet. A Backend is idle only when nothing is In flight.
_Avoid_: pending, active, busy

**Session expiry**
The end of a Session that has gone an hour with no request and no open stream. An expired Session ends the same way as one the client closes: its unfinished work is cancelled.

**Cache entry**
What the proxy remembers about a Server so it can answer `initialize`, the lists and `ping` while no Backend runs: the Backend's `initialize` result and each list it advertises. It belongs to one exact launch of the Server (its command, arguments and configured environment), so changing any of them starts a new Cache entry. An expired Cache entry is still served while it is refreshed.
_Avoid_: snapshot, manifest

**Refresh**
Asking a running Backend for its lists again and updating the Cache entry with whatever changed. It happens on every Backend start and whenever the Backend says a list changed. Sessions are told only about lists that really changed.
_Avoid_: sync, reload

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

**Session expiry**
The end of a Session that has gone an hour with no request and no open stream. An expired Session ends the same way as one the client closes: its unfinished work is cancelled.

# Server→client requests go to the only Session with a request In flight

A Backend's server→client request (`roots/list`, elicitation) goes to the one Session that has a request In flight on that Backend, provided that Session advertised the capability. If no Session qualifies, or more than one does, the proxy answers the Backend at once with an error (`-32601`). stdio carries nothing that links a server→client request to the call that triggered it. When several Sessions share one Backend, any guess could show an elicitation prompt in the wrong Claude window or give the Backend another project's roots. Failing a rare concurrent case is better than misrouting.

A cancelled request stays In flight for a 30 s grace period, or until the Backend replies if that comes first. The spec says the Backend should not reply to a cancelled request, so waiting for a reply would block the reap forever, and dropping the request at once could reap a Backend that is still working (an mcp-snooze pitfall).

## Considered options

- **Most recent caller:** this misroutes whenever two Sessions overlap.
- **Send to every eligible Session, first answer wins:** this produces duplicate prompts, and the roots come from an arbitrary Session.
- **Advertise no client capabilities, as mcp-proxy effectively does:** this is simpler, but backends permanently lose elicitation and roots.

## Consequences

- The Backend's `initialize` advertises a fixed set, roots and elicitation, and never sampling. A Session that lacks one of them gets an error for those requests.
- A pending server→client request counts as In flight. It is errored when its call ends, when its Session ends, when the Session has no GET stream, or after 10 min, so it cannot hold a Backend awake indefinitely.

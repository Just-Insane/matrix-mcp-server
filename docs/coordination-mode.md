# Coordination mode

This opt-in mode exposes a bounded room history and threaded sender for one
configured Matrix identity and room. It is disabled by default. Deploy each
assistant with a separately authenticated account, device, dedicated store and
independently protected route. Do not point it at a running collector's store or
reuse another person's session. Provision and verify these dependencies before
enabling a route. HTTP additionally requires `MATRIX_COORDINATION_CALLER_TOKEN`,
a separate per-route random secret (for example, 32 random bytes encoded as
base64url) sent as an Authorization bearer token. Apply TLS at the trusted hop,
do not expose an unprotected proxy, and do not use the Matrix access token as
the caller token. Stdio callers are isolated by the launching service.

Set `MATRIX_COORDINATION_MODE=true`, `MATRIX_COORDINATION_ROOM_ID`, an absolute
`MATRIX_DATA_DIR`, and the matching homeserver, user, device and access token.
The directory must contain a current, matching saved session and crypto store.
Password, recovery and OAuth bootstrap inputs are refused. The existing
collector is not started in this mode. The SDK room filter limits room sync to
the configured room; global account and to-device traffic can still be received,
and the filter does not erase any previously cached rooms.

Thread sends use the standard `m.thread` relation. Where the target
homeserver requires the legacy Dendrite relation, explicitly set
`MATRIX_COORDINATION_THREAD_RELATION=io.element.thread` for that route; do
not switch formats as a retry strategy.

For each message, choose a unique `operationId` and retain it across attempts.
The sender persists a reservation and supplies a stable Matrix transaction ID.
An exact repeat of a confirmed operation returns its recorded event ID; reuse
with different content fails. If delivery is uncertain, the operation remains
held, including when interruption happened before the network send. Inspect the
room history for the sender, thread and content and investigate before any
further send. Do not retry with a new operation ID merely to bypass the hold.
History alone may not prove that an event belongs to a particular transaction;
the route does not automatically release an uncertain reservation.

The journal contains payload hashes and event IDs, not message bodies. Keep it
with the account's private durable store. Loss or replacement of the journal can
lose the local duplicate protection. Do not run multiple clients against the
same crypto store. These checks do not themselves establish account ownership,
route authorization, store exclusivity or successful encrypted delivery.

## Private browser access

An assistant that has its own persistent browser can use a separate browser
frontend without importing an MCP bearer. Deploy `dist/coordination-browser.js`
as an independent loopback process per assistant behind TLS. Set
`COORDINATION_BROWSER_ORIGIN`, `COORDINATION_BROWSER_CLIENT` (a dedicated public
OIDC device-grant client), `COORDINATION_BROWSER_SUBJECT` (the immutable MAS
subject of that assistant), `COORDINATION_BROWSER_PERSONA`, `COORDINATION_BROWSER_DB`
(an absolute private SQLite path), `COORDINATION_BROWSER_PORT`,
`COORDINATION_UPSTREAM_PORT`, and the matching MCP caller token. The MCP service
remains independent and continues enforcing its own room and identity.

The browser requests only `openid` through the homeserver's Matrix
Authentication Service. An operator verifies the user code displayed by the
intended private browser and signs in to MAS as that assistant's dedicated
account. The frontend checks the issuer, client, signature and expected subject,
then replaces its pending cookie with a host-only secure session. Read and
thread-reply forms use the per-assistant MCP route. The browser never receives
the MCP or Matrix access token. Browser sessions expire after 30 days or on
sign-out. Removing their SQLite entries revokes them. Pending codes expire
and are discarded when the process restarts.

## Scoped message CRUD candidate

`MATRIX_COORDINATION_MESSAGE_CRUD=true` requires coordination mode and selects
exactly four tools. Provision Matrix — Evie delegated, Matrix — Séra, and
Matrix — Nyx as separate processes with independent HTTP caller credentials,
configured Matrix identities, devices, and private stores. Each process serves
one approved room. Neither tool arguments nor headers choose a room or actor.

| Tool | Input and result |
| --- | --- |
| `coordination-create-message` | `message`, `operationId`, optional `threadRootEventId`. Posts plain text or replies to an available event root in the configured room. Returns the provider event ID. |
| `coordination-read-message` | `eventId`. Returns an exact original, replacement event, or redaction marker only for the configured actor. Reading a replacement uses the distinct event ID from the edit receipt. |
| `coordination-edit-message` | `eventId`, `message`, `operationId`. Replaces an available original plain-text message owned by the actor. Returns the replacement event ID. |
| `coordination-redact-message` | `eventId`, `operationId`. Redacts an available original message owned by the actor. Returns the redaction event ID. |

These tools use the existing stable operation journal. An exact replay returns
the recorded receipt. A changed request conflicts, and an uncertain send stays
held. Create and edit require a joined room in the live SDK cache and enabled
room encryption confirmed by the crypto backend. Matrix redaction removes
visible content according to server policy.
Tool registration and a local test establish the contract only. Each client
still needs separately qualified authentication, encrypted-room behavior, and
the caller's normal write confirmation before enabling this mode.

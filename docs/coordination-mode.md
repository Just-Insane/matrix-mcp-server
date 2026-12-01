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

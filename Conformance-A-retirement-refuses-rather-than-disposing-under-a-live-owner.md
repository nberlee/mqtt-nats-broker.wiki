### A retirement refuses rather than disposing under a live owner

The incarnation completion lease ("The incarnation completion lease" in
`docs/ARCHITECTURE.md`,
[issue #40](https://github.com/nberlee/mqtt-nats-broker/issues/40)) re-mints the
generation only under a permit proving no client is bound and the incarnation's owners
have drained.

[issue #40](https://github.com/nberlee/mqtt-nats-broker/issues/40)'s fix (the lease
identity, the two-dimensional PUBREL classifier and sites 1 and 3 on that identity) adds
three new residuals: the no-licence half of the deleted-record shape (in the
deleted-record bullet below), the orphan-reconciliation retention leak with its unbounded
discovery cost (its own section above), and the **take-to-durable-handoff window** on the
licensed retirement's Will — an abnormal exit after `mqttTakeWillLocked` has consumed the
Will but before it is published or durably enqueued loses it. That third one is
deliberate: the Will backstop on that route recovers an exit BEFORE the take and is a
harmless no-op after it, and closing the remainder would need a claimed/completed handoff
with a stable outbox identity, refused as disproportionate for a window no comparable
route survives either — `reparkRefusedDiscard` already documents that a crash there drops
a parked Will, and the eviction worker's guard accepts trigger loss. Production has no
post-take abnormal-exit source on this route, and a real uncaught panic ends the process.
"Three" counts what the fix adds, not the total: several pre-existing residuals in the
same area are unchanged by it, the most important being the **post-proof paused-releaser**
residual on the inbound QoS 2 release path. That one is narrowed but NOT eliminated: the
classifier catches every retirement already durable when it runs, so what survives is the
suffix after it — a releaser that has passed the classifier and then pauses can still fan
out while a peer completes and reaps the same exchange. It is stated where it arises.

Three stated consequences of the mechanism:

- **A clean-start takeover is REFUSED while the incumbent has work outstanding.** A wedged
  owner — a route blocked in a synchronous socket write, or one waiting out a JetStream
  request's own timeout — holds its lease until the drain ceiling, and the ceiling's
  disposition is to reopen admission, leave the incumbent bound with its Will, socket,
  expiry and disconnect state untouched, and refuse the contending CONNECT. A v5 contender
  is TOLD, with a CONNACK carrying reason **0x89** and a Reason String, because the
  disposition is "retry" and a bare socket close would leave that inference to the client;
  3.1.1 has no such code and gets the close. The client retries and succeeds once the work
  completes. Availability degrades; nothing is disposed under a live owner. The displaced
  socket is deliberately NOT closed by that arm: closing it would be a takeover effect
  with no successor established
  ([issue #86](https://github.com/nberlee/mqtt-nats-broker/issues/86)).
- **A displaced packet parked at the admission boundary is answered by nothing.** If
  the transition completes, the parked route is cancelled and its connection closed
  without a protocol response — the connection is being displaced, and the client's
  own CONNECT elsewhere is what it is waiting on.
- **A clean session's discard can be DEFERRED past the disconnect.** `[MQTT-3.1.2-6]`
  requires the discard, and it is still performed, but when the incarnation has not
  drained by the ceiling the obligation is parked and completed later — by the drain
  itself or by the next CONNECT for that client ID, which finishes it before doing
  anything else. In that window the session is resident but **non-resumable**: it
  reports no session present and its state is discarded before any reuse. What a
  client observes is a slower CONNECT, never resumed state from a session it asked to
  have discarded.

**A JetStream timeout abandons the WAITER, not necessarily the queued operation.** The
retirement waits for local execution — a route, a delivery callback, a timer fire — and
owes no wait beyond that owner's return. An operation already handed to the transport is
not held back, and what keeps it safe is a property of its target: an incarnation-scoped
or per-consumer-unique name a successor cannot recreate, an exact stream sequence, a
record write whose timeout marks the write uncertain (which refuses the discard until a
readback classifies it), the documented shared-group residual, or ordinary application
semantics for a user subject.

The teardown-owned release of shared group durables is **outside** this boundary: it is
retirement work created after the displaced incarnation has drained, not an effect derived
by an admitted displaced route. Its target is safe by a property of its own — a
`CONSUMER.DELETE` is issued only for an incarnation the group record has moved into
`retiring`, whose incarnation-qualified name no successor reuses.


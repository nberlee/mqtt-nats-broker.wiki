## Plain QoS 1/2 consumer reconciliation on resume

The session record persists each plain QoS 1/2 subscription's JetStream consumer
config (`Cons`), and the CONNECT restore path does not trust it verbatim: a
durable reaped by an inactivity threshold — a stream-forced
`ConsumerLimits.InactiveThreshold` on `$MQTT_msgs`, which reaches consumers
requesting 0 (since
[issue #107](https://github.com/nberlee/mqtt-nats-broker/issues/107) the broker
itself requests none for these consumers) — or deleted out of band would otherwise be
restored silently, and the client would get Session Present = 1 with a subscription
that never delivers again until a clean start.

A dedicated resume phase (`sess_resume_reconcile.go`) verifies them, run inside the
CONNECT's accept transaction **after** register recovery (so every in-flight
register is classified against the *old* durable names before any repair
exists) and **before** the CONNACK (so a failure refuses the CONNECT and
nothing has been transmitted when it fails). It is deliberately CONNECT-only:
repairing inside SUBSCRIBE processing would make every record-write site in
that thicket replacement-aware, and the packet's final update may legitimately
not write at all. Placing the repair before the CONNACK makes its save the
first record write after the accept save *by construction* — no general
subscription-processing write can observe a half-committed replacement.

The pass:

1. **Collect.** Every plain (non-shared) QoS 1/2 filter's `(subject, sid)`
   pairs from the restored subscriptions — the level-up companion of a
   multi-level filter included, since it is an independent consumer. A QoS 1/2
   sid with **no** `Cons` entry at all is classified *absent identity* and
   minted here (left alone, restoration would create its consumer later in the
   resume and never persist it: the restore path runs no final subscription
   save). No filter here can be in the reserved `$MQTT.>` namespace: such a
   record is refused at restore, and a resident session could never have
   subscribed to one. A stale `Cons` entry with **no** matching subscription is not an active
   delivery entry and is deliberately not verified (a stated residual in
   `docs/CONFORMANCE.md`). A membership at **QoS 0** carries no `Cons` entry where its
   consumer was *destroyed*, because the downgrade releases the reference at its packet's
   final-update boundary — so this pass's QoS 0 skip and the record agree by construction
   rather than by coincidence. Where such a membership *does* carry an entry the durable is
   **live and owed** — an adoption mid-packet, or one a failed filter left behind — and it
   is named on purpose.
2. **Subscribe everything closed, then batch-verify.** Before any lookup, a
   **closed, flushed** delivery subscription is installed on every recorded
   deliver subject, marked *phase-owned* — for present consumers too, because a
   consumer that is present at lookup can be reaped a moment later (the lookup
   does not stop the inactivity timer), and its dead recorded deliver subject
   would then be restored: the original bug, reproduced. The flush is what
   makes the interest authoritative before the lookup result means anything.
   It **narrows** that window rather than closing it outright: JetStream checks
   a consumer's activity, releases its lock, and only then performs the
   deletion, so interest that registers after the decision cannot revoke it
   while `ConsumerInfo` still reports the consumer present. A consumer reaped
   inside that last gap is trusted for this connection and repaired at the next
   CONNECT — the same disposition as any other out-of-band deletion, and a
   bounded fraction of the original defect, which persisted until a clean
   start.
   Installing interest this early means JetStream immediately pushes the
   session's whole **offline backlog** into a window in which nothing may be
   transmitted yet, so a QoS 1/2 delivery arriving there **waits** on the
   connection's restore verdict ("The restore gate" below) rather than being
   dropped: dropping it would hold every queued message until AckWait (30s by
   default), turning an immediate resume delivery into a half-minute stall.
   Waiting keeps the backlog prompt and in order. The verdict is armed before
   this phase installs anything and opens only after the success CONNACK, by
   which point every phase subscription has been adopted or swept, so there is
   no per-subscription gate. The wait is bounded by min(AckWait,
   `mqttPhaseGateWaitMax`); with AckWait above the cap it can end before any
   redelivery. A delivery that runs out its wait is **recorded as withheld**
   exactly as an in-flight-cap deferral is, so the resume can NAK it forward
   instead of waiting out AckWait (its DUP flag is its exchange's transmitted
   state, never the record's). A re-offer of a
   sequence that already has an exchange records nothing: the exchange owns its
   replay (see "A withheld marker names an unmapped source" below). Its
   position in the stream's order is not preserved, which is the ordinary
   consequence of any redelivery and is recorded as a residual.
   Then one bounded, batched `lookupConsumersMulti` pass resolves every
   collected durable: **present** (the closed subscription holds its interest),
   **absent** (authoritatively gone → repair), or **indeterminate** (a
   transport failure or unreadable entry → **refuse the CONNECT**; a session
   resumed with silently dead subscriptions is the bug this phase exists to
   fix, and nothing is ever recreated over a consumer that may still exist).
3. **Repair, under a fresh identity.** Recreation never reuses the recorded
   durable name, because that name is an identity to two mechanisms: an
   in-flight register naming `(dur X, seq N)` classifies *Lost* while X is
   authoritatively absent (a POSSIBLY-ATTEMPTED identifier is then reserved —
   the safe direction; a proven-unsent one is released on its marker, which is
   safe in either classification) but flips to a false *Complete* if a new
   instance of X reaches `AckFloor.Stream >= N`, freeing identifiers the client
   may still hold; and recorded `$JS.ACK`/NAK
   subjects embed the consumer name with per-instance counters. So the repair
   mints a fresh nuid durable and deliver subject, subscribes it closed
   **first** (interest exists before the consumer, so the replacement cannot be
   reaped in the create-to-subscribe gap), retires the stale charge
   (`refundConsumerChargeLocked` — permanently: it named a consumer that no
   longer exists, so no failure path re-adds it), creates the durable
   `DeliverNew`, charges the replacement, and replaces the session's `cons`
   entry. Any failure undoes exactly the phase's own work — phase subscriptions
   removed, created durables deleted (refunded exactly once), replaced entries
   restored **uncharged** — and refuses the CONNECT.
4. **One repair save, still pre-CONNACK.** Ownership is revalidated by the CAS
   at that instant — there is no lease. The two wrong-last-sequence kinds are
   deliberately not equivalent, and the raw store error is captured at the
   store boundary (`saveWithDetail`) because `save()`'s formatting destroys the
   kind: **10071** (the single-writer check) means the subject MOVED after our
   accept save — which is weaker than a takeover, and
   [issue #86](https://github.com/nberlee/mqtt-nats-broker/issues/86) owns the
   gap — and is disposed
   through `disposeForeignSessionLocked` in a DISCONNECT-suppressing mode (no
   success CONNACK was written, so no packet may precede one). **10164**
   (clustered contention) is a rejection, never a verdict: a bounded re-read
   loop retries the **identical** base sequence and body bytes while the record
   provably has not moved, adopts the landed sequence when the re-read finds
   our exact bytes at a newer one (the response was lost to contention), turns
   a moved record into the foreign disposition, and turns an unreadable re-read
   into an explicitly established pending-write state — a CAS rejection is
   definite, so `save()` deliberately does not mark it uncertain, and the phase
   must do so itself for the deferred settlement to classify or re-attempt anything. An
   **ambiguous** save refuses the CONNECT with the replacements KEPT: the
   settlement re-attempts the phase's own bytes, so the record ends up naming
   them and the next resume verifies them present — nothing further is owed, so
   no continuation is registered. Resolution is
   necessarily deferred — the accept transaction is still open — and no traffic
   is served meanwhile: no SUCCESS CONNACK was sent — a failure CONNACK carrying
   0x83 and the phase's own diagnostic is, which opens nothing — and every phase
   subscription is closed.
5. **Adopt in place.** Subscription restoration — which runs BEFORE the CONNACK
   ([issue #54](https://github.com/nberlee/mqtt-nats-broker/issues/54)) and
   after this phase — reaches each
   collected filter through `processJSConsumer`'s restore exists-branch, which
   — on finding a phase-owned delivery subscription — refreshes the MQTT
   metadata and clears the closed flag and the marker **on the same
   subscription object**, under the same dual-lock write the re-SUBSCRIBE
   refresh uses. Re-issuing it through `processSub` would unsubscribe the old
   subscription and install a new one, putting a no-interest gap right back
   into the flow — the exact stream-forced inactivity race the subscribe-first
   rule closes. A delivery parked on the verdict reads the fields just written
   once the verdict opens, and goes out under this filter's live options.
6. **Sweep what restoration did not adopt.** For a supported record this population is
   empty: restoration runs before the CONNACK
   ([issue #54](https://github.com/nberlee/mqtt-nats-broker/issues/54)) and a filter it
   cannot install refuses the CONNECT, so an unadopted collected filter always ends in a
   refusal and a teardown rather than a live connection. Left live, such a filter would
   sit closed forever holding consumer interest, since a later re-SUBSCRIBE's metadata
   refresh does not clear `closed`. The sweep is retained as the reclaimer of last
   resort — it still runs immediately after `processSubs`, before its error is tested,
   with an idempotent deferred fallback for the exits that never reach it. The phase's
   own `undo` is unaffected and remains live. A path that removes a subscription whose
   durable is being deleted disowns it first, so a delivery the abandoned verdict wakes
   into the removal records nothing.


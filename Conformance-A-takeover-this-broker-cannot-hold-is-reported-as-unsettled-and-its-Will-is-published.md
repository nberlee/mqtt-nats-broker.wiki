### A takeover this broker cannot hold is reported as unsettled, and its Will is published

[issue #86](https://github.com/nberlee/mqtt-nats-broker/issues/86) withdrew the
`0x8E` "session taken over" claim from every route that reaches its
verdict through a **record**, because no persisted shape proves a successor:
`createOrRestoreSessionWithin` adopts `WID`/`PWID` without validating provenance, valid-shaped
bodies arrive through unconditional publication, and acknowledged bytes are replayed
verbatim. Only an in-process same-client-ID replacement this broker holds both ends of
licenses the claim.

Four residuals follow, and the alpha ships with them stated.

1. **A genuine remote takeover is under-reported.** Another broker really does take the
   session, this broker observes its record, and the displaced client is told `0x89`
   "ownership could not be established; try again" rather than `0x8E` "stop reconnecting".
   The client will reconnect, and against permanently unreadable or unclassifiable state it
   will keep reconnecting. **This is an availability cost, not a state-safety failure**, and
   it is preferred to the alternative: telling a live client its session was taken over when
   nothing established that, on evidence a forged, replayed, unrelated or malformed record
   produces identically.

2. **That takeover's Will is published rather than suppressed.** A displacement that
   cannot prove a successor may not suppress a Will — suppressing it would be silent
   loss on evidence that establishes nothing — so the displaced connection's Will takes
   ordinary handling: published immediately, or enqueued on the outbox against its delay
   where a qualifying acceptance may still suppress it through its anchor. For a real
   remote takeover whose client reconnects promptly the acceptance converges it; for one
   whose
   client does not, a Will is delivered. **The specified behavior is the Will.**

3. **The in-memory consume window, newly reachable.** `mqttTakeWillLocked` marks the Will
   discharged and returns it, and the publish or enqueue follows outside `c.mu`. A crash in
   between loses that Will. This is the identical window `mqttPublishOwedWill` and every
   ordinary close already have —
   [issue #86](https://github.com/nberlee/mqtt-nats-broker/issues/86) did not
   create it — but it is now reachable on the
   disposal routes as well. Closing it needs a durable intent record written before the
   in-memory consume, which is new durable state the broker does not have. The same
   applies to a parked action consumed into a prepared disposition and lost to a crash
   before its discharge: the discharge deliberately does **not** re-park, because phase 1
   has already deresidented the session and a re-parked action would be unreachable by any
   pass.

4. **An already-due parked Will whose immediate delivery fails is LOST, and only logged.**
   `dischargeDeferredWill` consumes the parked action and, on the already-due branch,
   publishes through the outbox's client-free publisher. If that publish cannot proceed —
   an undeliverable topic, a transport failure — the helper warns and returns. Nothing
   retries it, and nothing puts the action back.

   **The absence of a re-park is deliberate, not an oversight.** Phase 1 has already
   deresidented the session, so an action put back there is unreachable by the periodic
   pass and by the next CONNECT: re-parking would convert a logged loss into a silent one.
   Pinned by `TestDeferredWillImmediatePublishFailureIsLoggedNotReparked`. Closing it
   needs a durable intent record written before the in-memory consume, which is new durable
   state the broker does not have — the same boundary residual 3 sits behind.

Two adjacent outbox behaviors are **pre-existing** and unchanged, and are recorded here
because these routes reach them: an enqueue whose retries are exhausted publishes
immediately as a fail-safe, and because the create is then unconfirmed rather than proven
absent, a record that landed with its ack lost fires later as well and the Will is published
**twice**; actual loss requires that fail-safe publication to fail too.


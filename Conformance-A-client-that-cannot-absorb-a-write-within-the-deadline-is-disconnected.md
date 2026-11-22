### A client that cannot absorb a write within the deadline is disconnected

Every MQTT application write is bounded by `mqttWriteDeadline` (10s, no operator knob),
installed and cleared in `writeSocket`; see `docs/ARCHITECTURE.md`, "Every MQTT
application write is deadline-bounded".

What the new behaviour costs, stated:

1. **It is a WRITE timeout, triggered by the broker having something to send.** A silent
   idle client is unaffected; a client that negotiated Keep Alive 0 and reads nothing
   is still bounded by nothing until the broker next writes to it.
2. **Session expiry zero** initiates the ordinary session discard on that close. A surviving
   session follows its existing persistence and expiry paths.
3. **Surviving plain QoS 1/2 exchanges** keep their ordinary unacknowledged/recovery
   semantics, subject to expiry and to the existing recovery limitations — not "redelivered
   to the next incarnation".
4. **Shared-group pending work may redistribute** to another member: the ordinary close
   gives up a shared delivery proven never transmitted (its exchange withdrawn) without
   acknowledging the group message and without destroying the group durable, so the group
   may re-offer it. A possibly-transmitted shared QoS 1 delivery keeps its identifier and
   custody like an ordinary obligation. Shared QoS 2 keeps its existing affinity rules.
5. **The Will follows abnormal-close classification**, and the timeout is a NEW producer of
   the documented "early close" that the already-owed-now takeover exception names. A
   delivery can hold `c.mu` while a displacer waits to discard or consume the Will; the
   timeout closes the socket before that Will phase runs, and the readLoop can then race the
   displacer. A peer reset could already produce that schedule — what is new is that a peer
   which is still connected can produce it.
6. **A frame can be truncated before the close** when a write times out mid-frame.
   Pre-existing on a peer reset; newly reachable on a timeout. A PUBLISH header and payload
   are separately bounded, so one frame gets two deadlines rather than one.
7. **No caller learns a new return outcome**, only a new cause of an existing failure. In
   particular a delivery timeout does not make `mqttEnqueuePreparedPublishMsgTo` return
   `false`, which means nothing of the frame was emitted: a timed-out write is recorded as
   written, never as a refusal, so nothing is acknowledged or removed on its account.
8. **No gate-duration bound is claimed.** The deadline removes indefinite blocking caused
   by a non-reading socket; it does not bound how long the gate is held. A `c.mu` section
   can contain more than one bounded write (a PUBLISH's header and payload under one
   hold; retained frames go to the replay driver, one frame per section), and a gate-held
   Will phase can wait on `subsBarrier.wait`, which has no elapsed-time bound: later
   SUBSCRIBEs cannot extend that wait, but it lasts as long as the slowest SUBSCRIBE in
   flight at its sample. Both are stated in `docs/ARCHITECTURE.md`.
9. **Two pre-existing durable-loss exposures become MORE REACHABLE, not new.** A Will
   living only in client or disposition memory when the socket closes, and the
   parked-teardown exposure behind an ambiguous probe, both have timeout-triggered
   schedules. A delayed Will's delay is measured from the observed close, not from its
   consumption. What that does **not** bound is the interval between the close and the
   observation itself, stated above under
   "Authorization of the authenticated identity — CLOSED, with residuals".


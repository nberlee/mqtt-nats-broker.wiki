### Retained delivery through the manifest (issue #107 7c) — residuals and dispositions

Tracked in [issue #107](https://github.com/nberlee/mqtt-nats-broker/issues/107).

A retained QoS 1/2 delivery is an admitted exchange with its own copy since 7c
(`docs/ARCHITECTURE.md`, "Retained delivery through the manifest"). What that still
leaves:

- **The dispositions, enumerated.** A landed admission is EMITTED, in order, while its
  entitlement and its subscription remain valid and it is still eligible for transmission.
  Otherwise: the subscription departs (UNSUBSCRIBE, its connection's close, a takeover) ->
  withdrawn unsent; no longer fits the resumed connection's Maximum Packet Size, or its
  topic is no longer authorized -> withdrawn unsent when proven unsent, ABANDONED (the
  retained arm of the abandonment fact, reason `packet-too-large` or `acl-deny`) when
  possibly sent. Spec5 [3.1.2.11.4] directs a packet that does not fit to be discarded "as
  if it had completed sending"; the abandonment releases the charge and holds the
  identifier until a valid completion or the generation's discard, exactly as an ordinary
  abandoned delivery (the deviation stated for the ordinary arm applies).
- **A snapshot whose materialization or admission definitively fails is SKIPPED** (the
  loss disposition): every attempt proven never landed, the identifier collisions
  exhausted, or the copy closed before it was admitted. That subscription does not receive
  that retained message; the allocation is released on proof, and the copy is closed and
  reclaimed.
- **The SUBACK precedes the reservation.** The replay is executed after the SUBACK, so a
  crash between the two loses the replay of a subscription that stands: retained messages
  are sent at SUBSCRIBE, and the resume restores admitted exchanges only.
- **QoS 1/2 live deliveries may overtake the retained replay at SUBSCRIBE.** The gate covers
  the subscription's raw QoS 0 path only; a live QoS 1/2 delivery rides the durable consumer
  and can arrive before that subscription's retained frames. This is the SUBSCRIBE-time
  replay only: on a resume, the owed retained retransmissions are re-sent before the restore
  verdict lets any live delivery out (docs/ARCHITECTURE.md, "The restore gate"). A live
  QoS 0 delivery waits on the gate; its memory is bounded by the NATS pending limits,
  beyond which the client library drops QoS 0 messages, and a departure drops the waiting
  ones.
- **The SUBSCRIBE-time replay has no arrival bound.** A session's replay is serial, and each
  QoS 1/2 item undergoes durable materialization and admission before it is sent, several
  JetStream writes on the client's authority record. The replay yields to the client's
  foreground operations and competes with the session's own retained reclaimer, and a step
  that loses that record is re-run after a growing backoff. On slow storage a client's
  fixed wait can therefore end before the last retained message arrives: Paho
  `test_subscribe_options` (1 s) fails that way on a JetStream store on NFS with
  `sync_interval: always`. The failures classified in
  [issue #156](https://github.com/nberlee/mqtt-nats-broker/issues/156) were late arrivals;
  the existing SKIP and SUBACK-before-reservation loss dispositions still apply.
- **An obligation this connection cannot settle closes the connection**. A
  retained PUBLISH or PUBREL that cannot be acquired, bound or written, a withdrawal whose
  register delete is refused, a PUBREL entry whose installation is refused, and a replay
  whose authorization verdict is INDETERMINATE are each re-attempted with backoff while
  the connection serves; after eight attempts the connection is closed so the reconnect's
  resume replays the exchange from its records. Authorization recovering while the
  connection stays open delivers the replay there. A restored retained PUBLISH on a resume
  is re-attempted before the connection releases any live delivery, so the connection does
  not serve meanwhile: its live deliveries and the CONNECT wait up to the budget's backoff
  (about 6.4 s), and an exhausted budget closes it before any of them goes out. A PUBREC
  whose advance is not recorded closes the connection as an ordinary one does. An
  admission that LANDED but whose register cannot be read back to promote the allocation
  is treated the same way — never as an unadmitted copy — and so is a materialization step
  whose attempt could not be settled, whose copy the next CONNECT's discovery reclaims. An
  abandonment decision that cannot stand within the budget closes its connection too. A
  connection is therefore closed for a sustained store fault, not only for a protocol
  violation.
- **A copy's reclamation is retried, not dropped, on a store failure** while its session
  object is resident; a store that keeps refusing keeps a capped retry running per copy
  for the session's life.
- **A retained exchange whose records the store positively answers as unusable is
  QUARANTINED, unowned** — the one exception to the ownership guarantee. When
  answered reads establish one of the enumerated unusable or contradictory conditions (in
  `docs/ARCHITECTURE.md`, "One exit door"), or the register's own shape is refused, the
  resume may succeed with that exchange owned by nothing and with no delivery progress on
  that connection. Its identifier stays unavailable, and the quarantine gives no authority
  to dispose of its records or material. A later resume classifies it again: evidence that
  was corrected restores it, unchanged corruption withholds it indefinitely. This is a
  fail-closed residual for a data-layer fault, not a settlement or a repair. Unanswered
  reads and refused restorations still refuse the resume.
- **Contradiction detection is not integrity protection**. The broker refuses
  the contradictions its shared consistency checks and the copy's admission address
  establish — at recovery, at the copy's close and at the acknowledgement advance — and
  quarantine grants no authority to act; an explicit generation discard remains
  independent authority. It does not protect against arbitrary rewriting or misreporting by
  the store: mutually consistent forged records, concealed records, and corruption
  introduced outside the supported concurrency model may evade detection.
- **A resume that cannot read a retained exchange is refused**, before CONNACK, rather than
  accepted with that exchange withheld: a failed read of its exchange, copy, chunks, marker
  or canonical PUBREL — first read or consistency re-read — refuses the CONNECT, and so does
  any walk that succeeds without installing anything — its passes exhausted, or a failed
  enumeration, register batch, marker or PUBREL scan withholding the identifier space —
  while its inventory cannot rule a retained exchange out; the client's
  reconnect classifies again. A sustained store fault, or a retained exchange that keeps
  moving under every pass, therefore keeps such a client from resuming at all.
- **Unfinished material without a CONNECT or a closure**: a crash
  can leave the session's single active retained materialization unfinished; without
  another CONNECT or generation closure its material can remain indefinitely; CONNECT
  discovers prior material and schedules reclamation; closure exposes it to recovery.
  Cleanup backlog and repeated reconnect/crash cycles have no fixed total-storage bound.
- **On a Discard, 7c reclaims the MATERIAL only.** The exchange's own records — its
  register, its canonical PUBREL and its exchange duty — are the recovery executor's discard
  census's since 7d: the `rel` is deleted first, then the register, and only then may the
  generation certify past the exchange.
- **The close's producer arm is a trusted-caller obligation.** Within the producing tenure
  the write boundary cannot tell the producer's own disposition from another caller of
  this broker composing from the same standing authority; only the producer's workers
  close an unadmitted copy under that arm.
- **Foreground priority is bounded, not total.** A foreground authority operation on this
  broker (the SUBSCRIBE name claims, the PUBREC, PUBACK and PUBCOMP advances, the delivery
  admission and acquisition) loses at most its announcement's ALLOWANCE of attempts to
  this broker's background writes: one per background actor of the same client
  registered when it announced, which counts the session workers of every session object
  of the client and every recovery visit of its roots, so a reused client identifier's
  claim is covered against the previous object's workers and the previous generation's
  recovery alike. Its budget is derived from that allowance and is never smaller than
  before. Contention from writers outside the handshake can still exhaust it and, for a
  SUBSCRIBE claim, refuse the subscription: another broker, the adopted teardown's
  completion (the one recovery exclusion), background writes made without an admission
  (the retained PUBREL action drain's completion, the denied delivery's disposal timer
  step, `abandonOwnProposal`'s settlement, record-driven expiry's clear, the custody
  dispatcher's units other than the floor unit), foreground operations of the same client
  contending with each other, and store failures; the spacing adds 70-175 ms in that case
  and bounds no latency. Background work waits, and recovery of the client's roots is
  refused, while any foreground operation of that client is announced, so continuous
  foreground traffic on one client delays its background work and the cleanup of its
  previous generations without bound, and a foreground operation that never returns keeps
  them waiting. A refused root of a discarded generation is retried by the prompt drive
  behind a 50 ms to 1 s backoff, uncharged; one of a non-discarded generation waits for
  the periodic pass's next cycle. Nothing is delayed for any other client.
- **The other bounded re-attempt loops are unchanged.** Sixteen further loops
  re-attempt an authority or register write with `mqttInflightStoreAttempts` (3) and no
  spacing; each is classified, with its disposition, in `bounded_reattempt_census_test.go`
  ([issue #116](https://github.com/nberlee/mqtt-nats-broker/issues/116)).


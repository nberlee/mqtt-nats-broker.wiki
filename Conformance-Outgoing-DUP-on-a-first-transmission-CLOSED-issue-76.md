### Outgoing DUP on a first transmission — CLOSED (issue #76)

The outgoing DUP flag is derived from **durably recorded send intent for this identifier —
the PUBLISH may have been written** — and from nothing else. `trackPublish` does not read
the JetStream delivery count for it (a copy offered and refused
before tracking raises that count without any PUBLISH reaching the client). The durable fact
is the **unsent marker** — a sibling record created with the in-flight register in one
atomic batch and consumed, by a CONFIRMED delete, after the frame is admitted and BEFORE the
first byte is written — so DUP is `mqttPending.transmitted`, set under the session lock by
the section whose intent landed and by a PUBREC rollback, and seeded on resume from the
marker's presence and, since
[issue #90](https://github.com/nberlee/mqtt-nats-broker/issues/90), from an
output token the register still carries
beside a standing marker (`inflight_marker.go`, `docs/ARCHITECTURE.md` "Outbound in-flight
registers"). Both acceptance tests hold: a pre-`trackPublish` refusal sends DUP=0
on the next offer although its delivery count is above one, and a broker that dies after
the pair's confirmation and BEFORE intent is recorded re-offers the delivery DUP=0 under the
register's own identifier after recovery.

**Accepted conservative behaviour, stated rather than claimed away.** A broker that dies
AFTER intent is confirmed and before the socket write leaves a durable state identical to
one that wrote and died before the acknowledgement. Recovery therefore answers both the same
way: the same identifier is re-offered with **DUP=1** and is HELD — neither Message Expiry
nor an UNSUBSCRIBE drain's withdrawal nor a Maximum Packet Size refusal may discard it as
never sent; on those three paths only the client's terminal acknowledgement or the
session's destruction releases it. The durable record
proves intent, not a physical write, and this document does not claim otherwise. A spurious
DUP=1 on a PUBLISH the client never saw is not a conformance failure: §3.3.1.1 makes DUP a
"possible redelivery" signal, never a receiver-side dedup instruction, and QoS 2 is
protected by the packet-identifier exchange regardless. DUP=0 on a genuine
retransmission —
the behaviour this replaces — is the wire-visible error.

**Cost accepted with it.** A Maximum Packet Size refusal of a RECOVERED possibly-attempted
exchange retains the exchange whole — entry, register, source, identifier — because
refusing this attempt proves nothing about earlier ones and the receiver may hold the
identifier. The message is re-offered and refused at AckWait cadence until the client
acknowledges it or the session ends; it occupies one in-flight slot for that long. The
same holds across a restart for a possibly-attempted exchange whose source has meanwhile
been acknowledged or reaped by its Message Expiry TTL: recovery reserves the identifier
rather than consuming the register as complete, and nothing can be re-offered for it, so
it too is held until the client acknowledges or the session ends. **And it holds on the
LIVE resume reap** ([issue #102](https://github.com/nberlee/mqtt-nats-broker/issues/102)):
the identifier and its Receive Maximum slot are retained there on the same evidence,
because a message leaving `$MQTT_msgs` says what this broker can no longer do and nothing
about what the client is holding. The cost is one identifier and one slot per such
exchange, in place of a slot freed under a live obligation — and freeing it was the worse
direction, since a later allocation of a *different* identifier then transmits while the
first exchange still stands.

**The same cost now covers a NEVER-WRITTEN message whose holder's output authority was
outstanding at recovery
([issue #90](https://github.com/nberlee/mqtt-nats-broker/issues/90)).** Recovery
classifies an ordinary register whose unsent
marker stands but which still carries an output token as possibly attempted, keeping the
marker as deletion debt (`docs/ARCHITECTURE.md`, "A late acknowledgement is bound before
it arrives"): the token's holder, a displaced tenure among them, may record intent and
write after the read, and at the read the two outcomes are indistinguishable. Where the
holder never writes (its token drains without intent, or its write is prevented, as in
[issue #123](https://github.com/nberlee/mqtt-nats-broker/issues/123)'s B-first
ordering, where the takeover sealed the displaced connection's gate before
its certificate cleared the token), a message the client never received is retained:
its identifier and Receive Maximum slot are held, Message Expiry, a drain's withdrawal, a
teardown's purge and the void staging all refuse to release it as unsent, and a later
send delivers it with DUP=1. Over a source that can never be re-offered (Complete or
Lost) nothing sends it again, so it stays reserved until the client's acknowledgement or
the session's end. This is the price of two repaired failures, not a residual of either:
a PUBLISH a displaced holder legitimately wrote, whose delivery the successor then
cancelled, no longer loses the client's PUBACK (the entry is enrolled or routed rather
than withdrawn as unsent), and a register covered by a void verdict that recovery
restores acting is no longer fenced from every retransmission (the restoration retires
the verdict). Both were witnessed failing before the fix, and the same tests are now
their regressions (`TestCrossTenureLegitimateTransmissionThenCancellation`;
`TestCrossTenureVerdictOverAPossiblyAttemptedRegisterCold`, re-expressed over a
persisted verdict, since the fix removes the producer that made one).

**Two qualifications on that hold, neither conditioned on a rollout.** A consumer
teardown's purge no longer ends it: since
[issue #103](https://github.com/nberlee/mqtt-nats-broker/issues/103)
`purgeConsumerPendingLocked` reserves a
possibly-attempted entry rather than deleting it, and the void staging before it records a
never-transmitted verdict only for a register that is actually proven unsent. The
reap's reservation, unlike recovery's, **keeps** its source mapping, so drain enrolment can
claim a vanished source; the claim floor runs before `recoverDrains` and gets a pruning
opportunity in the same resume, but a claim staged by a live UNSUBSCRIBE after the reap has
none before the next resume, and neither is a guarantee. And **cross-broker authority over
a live incarnation's identifiers remains
[issue #100](https://github.com/nberlee/mqtt-nats-broker/issues/100)'s**: this
gate reads local cached state, so
it narrows what a single broker releases without establishing what a peer has consumed.

An exchange PROVEN unsent is still discarded and
completed as before. An intent delete whose result is ambiguous writes nothing and releases
nothing; the next offer re-attempts the same exact delete — and "ambiguous" includes a
generic delete failure, since the store may have recorded the deletion before failing.

**Stated residuals.**

- **[issue #103](https://github.com/nberlee/mqtt-nats-broker/issues/103) —
  both routes release only on proof.** A teardown's purge and
  the void staging before it both ask `provenUnsentReleasableLocked`, so a
  possibly-attempted exchange keeps its identifier and its capacity charge, keeps its
  durable owner register — uncollected, so the ladder cannot destroy the slot the exchange
  needs to complete — and gets no never-transmitted verdict. A retained QoS 1/2 delivery
  has a register of its own since 7c and its dispositions are the exchange's ("Retained
  delivery through the manifest" below); only a STAGED retained allocation, never
  admitted, is still released at its ABANDONMENT, the one site that proves no bytes were
  written. A staged verdict also fences its own register in `beginSendLocked`, or a
  callback
  already past the subscription barrier could transmit after the verdict was staged and
  make it false. What each route costs is stated below.
- **[issue #103](https://github.com/nberlee/mqtt-nats-broker/issues/103)'s own
  accepted cost, stated rather than concealed behind
  [issue #104](https://github.com/nberlee/mqtt-nats-broker/issues/104).** When a consumer
  teardown overlaps an OPEN outbound PUBLISH send section, the teardown preserves the entry
  and its durable owner register and schedules no later release — it cannot decide an
  outcome that has not happened yet, and a release it cannot perform under its own lock is
  not performed elsewhere. If first-send intent then fails DEFINITELY before any write,
  this **can** retain one packet identifier and one capacity charge despite proven
  non-transmission, and repeated occurrences **can** exhaust the session's outbound QoS 1/2
  capacity.
  **[issue #104](https://github.com/nberlee/mqtt-nats-broker/issues/104) changes
  what ends it, and not by much.** A fresh recovery over a
  `Lost` source now CONSUMES a surviving marker-present register instead of restoring it,
  so an ELIGIBLE hold of this shape is released at the next resume rather than persisting
  for the session's remaining lifetime. Eligible excludes a drain-owned, unproven-affine,
  cancelled or retired record. The MEMORY release is applied under the session lock and
  depends on neither the freshness fence nor the pass reaching its drop loop; those two
  govern the DURABLE cleanup only, so a refused or unreached delete leaves the pair for the
  next resume with the identifier already free in memory.
  Two further paths can still end it: a later same-object resume can release the surviving
  LIVE entry through
  [issue #102](https://github.com/nberlee/mqtt-nats-broker/issues/102)'s
  proven-unsent reap, which a fresh recovery still cannot,
  because it installs no ack subject; and the Maximum Packet Size callbacks keep their own
  independent proven-unsent disposal. What
  [issue #103](https://github.com/nberlee/mqtt-nats-broker/issues/103) accepts
  is unchanged in kind: there is
  still no **prompt** reclamation for this window, and a possibly-attempted hold over a
  `Lost` source is still held to the session's end.
- **Charging a reservation against a NEW connection's Receive Maximum is conservative
  broker policy, not a spec requirement.** MQTT 5.0 §4.9 states that the send quota and
  Receive Maximum "are not preserved across Network Connections, and are re-initialized
  with each new Network Connection... They are not part of the session state". This broker
  counts every outstanding exchange the custody ledger holds, plus the scheduling entries
  the ledger does not own, which is stricter, and deliberately so
  (`receiveMaxOccupancyLocked`,
  [issue #107](https://github.com/nberlee/mqtt-nats-broker/issues/107) row 5).
- **A STAGED retained allocation whose disposition never runs, or runs after its hold has
  been swept, keeps its identifier.** The release is at the abandonment, and
  `releaseRetainedSendAbandonedLocked` returns early when the hold is gone — rebind sweeps
  a predecessor's owner-scoped inert holds before the displaced connection is closed
  asynchronously, so a late abandonment can find no hold and leave the entry reserved even
  though no bytes were written. Fail-closed and accepted: the alternative is releasing an
  identifier on something other than the proof, which is the defect
  [issue #103](https://github.com/nberlee/mqtt-nats-broker/issues/103) removes.
- **[issue #104](https://github.com/nberlee/mqtt-nats-broker/issues/104) — an
  eligible release with conditional durable cleanup, and what each word
  excludes.** A proven-unsent register whose source can never be re-offered — *Complete* or
  *Lost* — is consumed by recovery and its identifier freed, on the strength of its unsent
  MARKER rather than of the source classification. That closes the reservation which
  previously had no release edge at all.

  **Eligible** is a real restriction, not a hedge. Only a register that reaches the routing
  site is a candidate, so a drain-owned, unproven-affine, cancelled or retired record is
  excluded from THIS arm — not preserved outright, since other arms may still consume them
  on their own evidence. Those exclusions are what keep ownership where it belongs, and a
  drain-owned register is excluded by nothing else.

  **Conditional** applies to the durable half only. The memory release is applied under the
  session lock; the register delete comes later and can be refused by the freshness fence
  on a same-exchange rewrite, can fail, or can be skipped entirely when an earlier
  unresolved terminal advance ends the pass — no crash required. Each leaves the pair for
  the next resume, and convergence needs storage progress rather than a bounded number of
  retries.

  **A possibly-attempted exchange over a Lost source is still reserved** until the client's
  acknowledgement or the session's end, exactly as over a Complete one. Consumer absence is
  not client completion.

  **A never-sent message can enter that possibly-attempted population
  ([issue #123](https://github.com/nberlee/mqtt-nats-broker/issues/123)).** After a
  takeover certifies the displaced connection, a send section of it still open across the
  certification (parked there by the witness) can still record intent, a confirmed
  delete of the unsent marker, although its sealed gate then prevents
  the write: the durable state reads possibly attempted for a PUBLISH that never left.
  Where the certificate clears the token before the successor's recovery read (the
  A-first ordering), the successor has already classified the delivery proven unsent, its
  UNSUBSCRIBE withdraws the entry and lands the occupant tombstone, and the exchange is
  left at `Publish` with no entry and no AckRoute, its identifier and Receive Maximum
  capacity held by the custody ledger. No legitimate acknowledgement is forthcoming, since
  the client never received the message, so the hold lasts until the generation is
  discarded. In the
  B-first ordering, where the token is still outstanding at the successor's
  read, [issue #90](https://github.com/nberlee/mqtt-nats-broker/issues/90)'s
  classification keeps the delivery and nothing is stranded. The source's state is as
  observed by the witness (its consumer at `NumAckPending` 2, `AckFloor.Stream` 0,
  `NumRedelivered` 0), never inferred from the recovered register carrying no
  `jsAckSubject`. Pinned by
  `TestIntentDeleteAfterCertificationStrandsAWithdrawnExchange`, and filed
  as [issue #123](https://github.com/nberlee/mqtt-nats-broker/issues/123) in
  `docs/ROADMAP.md` §0.3; its fix needs an ordering design. **Accepted as a residual on
  2026-10-12:** no owed delivery is lost, because the message never left and withdrawing
  a never-started delivery after UNSUBSCRIBE is permitted (MQTT 5 §3.10.4). The cost is
  one identifier and one Receive Maximum charge per affected exchange, held with no time
  bound until the generation is discarded; repeated occurrences accumulate, and at a
  Receive Maximum of 1 one occurrence stops further QoS 1/2 delivery to that session. This
  says nothing about genuinely transmitted messages, and the logged consumer counters
  establish neither source deletion nor eventual delivery.
  A flush whose deliveries were acquired together does not widen this: before each of its
  sections the connection's output gate is asked, and once it is sealed that section and
  every later one end without recording intent, so per flush only a section already past
  that check when the seal lands can record intent after it, as one section could before.

  **A displaced subscription churns while its eviction is delayed
  ([issue #124](https://github.com/nberlee/mqtt-nats-broker/issues/124), accepted as a
  residual 2026-10-12).** While a takeover's eviction of the displaced broker's resident
  session is delayed, that session's still-live subscription keeps re-offering, each offer's
  admission is refused against the moved entitlement, and its authority writes can starve
  the successor's authority-CAS advances. Completion stays owed and is retried, so it is
  delayed, not lost. It was shown only under a fixture's artificial eviction hold: the
  observed ~1,750 refused identifiers in ~15 s is neither a production rate nor an
  exhaustion proof, and no production eviction-latency bound is established, so the 15 s
  hold is not one either.

  **Identifier exclusion outlives the entry, and its reclamation is bounded but not
  guaranteed**
  ([issue #100](https://github.com/nberlee/mqtt-nats-broker/issues/100)). Every
  route that removes local tracking while the durable slot's release is unconfirmed hands
  the IDENTIFIER's exclusion to the send hold. The exclusion charges **no** Receive Maximum
  capacity, so it never consumes the client's in-flight window — but it does **not** follow
  that it cannot throttle delivery: allocation needs a free packet identifier, and
  accumulated exclusions can exhaust the identifier space and stop allocation outright.

  **What is now promised**: while the session is connected and resident, every held
  exclusion is re-tested on a bounded cycle, and it is lifted as soon as every subject it
  binds is CONFIRMED ABSENT. **What is not promised**: any bound on how long a standing
  durable record holds an identifier, and any convergence guarantee at all. The pass
  polls —
  it writes nothing durable and cannot make a record go away — so an exclusion whose record
  never disappears is retested forever and never lifts. A pass is bounded in subject reads
  rather than identifiers, and its cycle length scales with the accumulated distinct
  restrictions, so the capped retry delay is **not** a capped reclamation latency.

  **What does lift one**, so the boundary is not mistaken for "nothing ever lifts": terminal
  cleanup lifts an exclusion whose subject it has proven EMPTY — both the PUBLISH side
  (`recoverPublishTerminalSlot`) and the PUBREL side (`finalizeTerminalSlot`); recovery's
  drop loops and the proven-unsent disposal lift through `settleRecoveryDropExclusion`
  on the same proof; and a RECOVERED exchange adopts its own exclusion back, on a
  unanimous exact subject-and-nonce match. Each capturing route takes the exclusion
  instance BEFORE its confirming read, and a reassertion of an identical bind advances
  that instance, so an absence observed before one cannot discharge it. A successor
  occupying the subject deliberately does not lift: that is the case the
  exclusion exists for. Everything below is what neither route reaches.

  Of the five cases that had no prompt release, **the reclamation pass reaches three**,
  and none of the five needs a crash or a peer:

  - **A landed delete whose confirmation failed.** REACHED. The register is gone but the
    absence was never proven, and recovery reconciles through records it OBSERVES — a
    register that vanished contributes no row — so nothing re-derived the proof. The pass
    re-reads the subject and lifts on the absence.
  - **A handoff installed after its successor already finished.** REACHED. The exclusion is
    correct when taken and no *event* lifts it, but the subject is empty, so the next pass
    confirms it.
  - **A drain that retired from a non-completing phase.** REACHED WHEN THE RECORD GOES. The
    rule installs unless the drain itself completed the exchange, and an ordinary retirement
    leaves an exclusion only a later confirmed absence clears — the pass now supplies that
    confirmation instead of waiting for an unrelated edge to cross it.
  - **A withheld PUBREL record.** NOT REACHED, and correctly so: the record stands, so no
    absence is provable. Continued withholding prevents terminalization entirely,
    so repeated PUBCOMPs consume their debt without ever proving the durable slot released,
    and the identifier stays excluded while the withholding persists. Distinct from the
    pending PUBREL entry beside it, which charges capacity conservatively where the
    exclusion does not. The reachable population here is a persisted affine reference
    this broker does not generate, so this is failure containment rather than a shape
    normal operation produces.

  - **A retired register whose source completed, preserved by recovery.** NOT REACHED, and
    correctly so for the same reason — the record stands. The source's
    completion consumes the source and nothing else: `Retired` is written on the strength
    of the client's own PUBREC, so the PUBLISH provably reached the client and no proof of
    non-transmission can be true of it. Recovery therefore PRESERVES the register and
    excludes its identifier on every pass that finds the record, including a cold resume
    with no in-memory entry to carry the obligation. Nothing lifts it while that record
    stands, which is the correct direction: the client may still be holding the identifier.

  Storage is proportional to the accumulated **distinct** restrictions rather than to the
  65,535 map entries, since differing exchanges and generation-bearing subjects are separate
  constituents and only exact duplicates are suppressed. The asymmetry that ordered this
  work stands: an identifier held too long is an availability cost, where an identifier
  exposed while an exchange still owns it is a lost or duplicated message.

  **The reclamation pass reclaims IDENTIFIERS, never VERDICTS.** A void verdict
  retained because a foreign shared claim did not provably supersede ours is kept
  indefinitely, and a verdict whose register later disappears is kept too — an absence
  observed at scan time cannot exclude a late CAS, so unseen verdicts are deliberately
  preserved. Storage for those is bounded by the number of such cancellations, not by
  traffic.

  **A cancelled experimental affine delivery can still be served after its pending fence
  is disposed of (chapter P).** For the supported classes (ordinary, supported shared,
  retained, and the recovery paths)
  [issue #121](https://github.com/nberlee/mqtt-nats-broker/issues/121) closed
  this: a pending fence of the serving
  generation is deleted only behind a confirmed, entitlement-fenced authority advance and
  only once no admission ladder of its nonce is still running, so no admission attempt of
  a cancelled allocation can land after its fence is gone. What that costs: one authority
  revision per such disposal (a concurrent operation of the session pays one
  compare-and-swap re-read); and a fence whose advance cannot land, whose ladder has not
  returned, or whose session object has no current connection (it cannot tell whether
  another broker now serves the session) stays standing, with its identifier excluded,
  until a later disposer can. The experimental affine (slot-only) class has no authority
  to advance and keeps the plain disposal: an affine admission paused past its ownership
  check, or an ambiguous affine pair that commits after its placeholder was abandoned, can
  still land after its fence was disposed of, and with no surviving verdict a resume may
  restore it acting. That remainder is tracked in chapter P of `docs/ROADMAP.md`;
  [issue #121](https://github.com/nberlee/mqtt-nats-broker/issues/121)
  records the supported closure.

  **A foreign successor keeps the identifier excluded.** When an acknowledgement's cleanup
  finds a successor at a higher acquisition counter, the successor is preserved and this
  broker's obligation is discharged — but the identifier is not freed, because a drained
  action proves only that the ACTION drained, never that the client exchange completed.

  **A condemned open send keeps its capacity charge.** An entry whose transmission has not
  returned is condemned rather than deleted and still counts against Receive Maximum until
  `endSendWith` settles it, so the memory release and the capacity coming back are not the
  same moment.

  **The release rests on a classified snapshot, not on confirmed durable relinquishment**,
  and there is no within-generation fence against a concurrent sender. Worked: broker A
  holds a send token with the marker still present; B reads the marker, classifies the
  source non-reofferable and releases the identifier in memory; B's register delete then
  fails or is declined on a rewrite; A confirms its intent, deleting the marker, and
  writes. B's local release was unlicensed, and the surviving record is now marker-absent,
  so B's next recovery reserves it as possibly-attempted rather than repeating the drop.
  The end state is fail-closed — the identifier ends reserved, never reused — but the
  intermediate release was not proven. `condemnSendLocked` protects a LOCAL active
  section's reservation until it settles; it is not cross-broker authority. This window is
  equally reachable through `Complete` after a TTL expiry and is
  [issue #100](https://github.com/nberlee/mqtt-nats-broker/issues/100)'s, not
  [issue #104](https://github.com/nberlee/mqtt-nats-broker/issues/104)'s.

  **The store path still refuses that identifier while the pair survives.** Until a
  recovery pass deletes it, `storeInflightRegister` meets the stranded record, classifies
  its source `Lost` rather than Complete and fails closed, so an allocation that wraps onto
  that identifier is abandoned and re-offered under a different one. The cost is one
  abandoned allocation and one AckWait-paced retry per wrap, ended by the next successful
  recovery cleanup rather than by the incarnation.

**Residual, not a defect.** When a message that WAS transmitted is redelivered under a
FRESH identifier — the drain re-offering a completion whose acknowledgement save failed,
after the PUBACK already released the original identifier — its first send under the new
identifier carries DUP=0: that identifier's durable pair records no transmission, and
`drainClaimed` no longer forces DUP (the source having been claimed is not the same fact
as this identifier's PUBLISH having been sent). This is honest per identifier and harmless
to a conforming receiver — §3.3.1.1 says DUP is not a receiver-side dedup signal, and
QoS 2 is protected by the packet-identifier exchange regardless.

**Residual: a QoS 1 re-offer dispatched before its acknowledgement landed (2026-10-15).**
A QoS 1 source re-offer that JetStream dispatched before it processed the source's
acknowledgement can reach admission after the terminal-source suppression has been
released; it is then delivered again, after the client's PUBACK, with a fresh packet
identifier and DUP=0 — the at-least-once duplicate a QoS 1 receiver must already tolerate.
An acknowledgement's terminal release is handed to the terminal-retry dispatcher rather
than run on the delivery goroutine, so it does not hold re-offers queued behind it, and
re-offers processed while the suppression is still held meet it (docs/ARCHITECTURE.md, "An
acknowledgement's release never runs on the delivery goroutine";
`TestMQTTInflightParkedAckReleaseLeavesReOffersSuppressed`). It does not guarantee timely
admission: no ordering barrier is established between a delivery callback and the
acknowledgement's confirmation, so a re-offer that came due before the acknowledgement was
processed can still be admitted after settlement. That is reachable in practice whenever
the release (first delivery to confirmed source acknowledgement) outlasts AckWait:
observed 2026-10-15 under CPU starvation at a 500 ms AckWait, where the release took
590-680 ms and the re-offer was admitted 165-222 ms after the confirmation, which is why
`TestMQTTInflightTransmittedRedeliversWithDup` budgets 2 s. **At the 30 s default it needs
only a backlog**, not a slow release: JetStream pushes up to MaxAckPending (1024) offers
to the delivery callback at once, and every offer that waits there longer than AckWait is
re-offered while its first offer is still queued. A re-offer of a source THIS SESSION
acknowledged is declined at the allocation point and its reply re-acknowledged
(docs/ARCHITECTURE.md, "An acknowledged PUBLISH is not sent again"); a burst of 500 then
re-offered 339 times and delivered nothing twice. What remains of this residual: a
re-offer of a source acknowledged by another session or broker (a takeover, another member
of a shared group), or evicted from the session's bounded record (1024 sequences per
durable, 64 durables), or one arriving after a restart (the record is in memory). QoS 2 is
not affected: its retirement suppression carries the exchange past the source
acknowledgement (`TestMQTTInflightQoS2SlowSourceAckLeavesNoDuplicate`).

**Second residual: a pair whose register delete never lands is re-offered as unsent.**
Recovery's drop loop deletes an unverdicted register fire-and-forget and reaps its marker
only where the sibling reads authoritatively absent, so a register delete that fails
permanently leaves the **pair** intact, and a resume before the sweep restores that
identifier as never-transmitted and re-offers it with DUP=0. The orphan-marker sweep is
not a backstop for this shape: it reaps a marker whose register is absent or belongs to
another exchange, and it likewise preserves a same-exchange pair, so it cannot delete the
marker while the register survives beside it. The consequence is bounded to a duplicate
delivery flagged as a first transmission, which §3.3.1.1 already tolerates (DUP is not a
receiver-side dedup signal) and which QoS 2's packet-identifier exchange protects
outright. Terminal cleanup is the path where this is NOT tolerated — it confirms the
register delete before reaping, and reaps nothing if that delete cannot be proven.

Two qualifications after
[issue #104](https://github.com/nberlee/mqtt-nats-broker/issues/104). Over a
source that can never be **re-offered** the
duplicate-delivery consequence usually cannot arise at all, because nothing remains to
offer the source — but "usually" is the honest word: a payload already dispatched to a
callback is not retracted by the consumer's deletion, so an outstanding sender can still
put those bytes on the wire. And a marker-proven drop reaches this residual by a second
route: its delete is declined outright on a same-exchange rewrite, deliberately, and it
then leaves the marker alone as well, so the pair stays intact for the next resume rather
than becoming a half-torn pair.

The experimental affine QoS 2 path shares the one derivation site, so it inherits the fix;
its own parked ordering defect (below) is unrelated. See
[issue #76](https://github.com/nberlee/mqtt-nats-broker/issues/76).


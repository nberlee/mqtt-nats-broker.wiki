### Shared-subscription QoS 2: affinity holds, against a non-atomic proof

A QoS 2 message the broker has started sending to a Shared Subscription member
now stays with that member. Ownership is a durable assignment claim on
`$MQTT_qos2assign`, elected by a create-only CAS per
`(group durable, source stream sequence)` and honored by every contender
indefinitely; the message is copied onto the owning session's own
generation-scoped `$MQTT_out` subject and delivered by a durable only that
session generation can read (`internal/mqtt/qos2_shared_affine.go`). So:

- UNSUBSCRIBE, disconnect, or the owner being the last holder of the group
  durable no longer re-offers the message to another member;
- the exchange completes with the client it began with when that client returns;
- if the owner's session ends, the message dies with it — which MQTT 5.0 [4.8.2]
  permits — rather than being redistributed.

One failure mode is outside the protocol's control and is recorded rather than
hidden: if the session's affine JetStream consumer is destroyed out of band,
`$MQTT_out`'s interest retention deletes the copies it still held, and delivery
of those QoS 2 messages can no longer be PROVEN. Because the affine side of an
assignment is recorded **before** its copy is acked, that outcome is
distinguishable from a *proven* delivery in the durable state alone — no broker
has to have witnessed the consumer disappear — and each affected assignment is
marked `Lost`: a terminal state that is deliberately **not** reapable, so the
record survives for an operator to find instead of being written off as a
completed delivery.

**`Lost` is what the broker can prove, not what necessarily happened**, and the difference
matters to anyone acting on the marking. The write order above is sound for the JetStream
copy acknowledgement and **not** for the client's PUBREC, which is answered earlier:
`mqttProcessPublishReceived` stores the correlated PUBREL before it reaches
`mqttFinishQ2AffineDelivery`. So a client may already have received and acknowledged the
PUBLISH while only the copy acknowledgement is unproven. The stored PUBREL names the
assignment it completes, and resolving that reference on resume records `PubRecProven`,
which outranks `Lost`. The five residuals that remain are stated below.

**The marking is not automatic.** `Lost` has exactly one writer in the tree,
`recoverQ2AffClaims`, and it runs on **the owning session's own resume**. While the record
is live and names the same generation, the orphan sweep skips every claim of that
generation by design, so an assignment orphaned by an out-of-band consumer destruction is
marked `Lost` only if that session comes back. A session that never resumes — which a
session expiry interval of `0xFFFFFFFF` permits — leaves it unmarked
([issue #68](https://github.com/nberlee/mqtt-nats-broker/issues/68)). For an assignment
that never reached `materialized`, a contender taking the group redelivery restores the
destroyed consumer from the winner's record and materializes onto it, so the source is
released without the owner. For an assignment that DID reach `materialized`, nothing is
restored: a replacement copy could become a second PUBLISH for an exchange already past
PUBREC, so its source is still re-offered forever, because the group consumer sets no
`MaxDeliver`. That remainder is
[issue #68](https://github.com/nberlee/mqtt-nats-broker/issues/68)'s **residual 8**, and
the sentence above still describes the resumed case only.

**[issue #69](https://github.com/nberlee/mqtt-nats-broker/issues/69), closed: a
reaped claim no longer strands its copy — with a re-scoped
guarantee.** What is guaranteed: no reaper deletes a claim on a copy reading older than
its own last write; no actor writes an incarnation-specific fact onto a claim
incarnation it did not observe; and every copy a materialization attempt proves present
is withdrawn once that attempt proves no claim of that copy's own incarnation remains to
authorize it.

What is NOT guaranteed. This is a RE-SCOPE of the same kind
[issue #67](https://github.com/nberlee/mqtt-nats-broker/issues/67)'s re-scope
records. The withdrawal is a **compensation, not an arbitration** — the claim lives on
`$MQTT_qos2assign` and the copy on `$MQTT_out`, and JetStream cannot commit a write to
both together (its atomic batches are per-stream), so no claim-side state can arbitrate a
copy-side store. The compensation can therefore be lost three ways, and in each the copy
is RETAINED rather than collected:

1. the attempt crashes between proving the copy present and withdrawing it;
2. the withdrawing delete is unconfirmed — **whether it failed definitely or
   indeterminately**, because no confirming read follows it;
3. the attempt's final claim observation is itself indeterminate, which retains the copy
   by design rather than guessing at it.

Two later events remove such a copy: the winner's ordinary session teardown, which deletes
the affine consumer and takes its retained copies with it; or, where a LATER incarnation
now holds the claim subject, the delivery gate disposing the superseded copy on its next
redelivery — a positive fact about a record just read, not an inference from an absence.
No orphan-sweep pass deletes that consumer for lack of a session record
([issue #40](https://github.com/nberlee/mqtt-nats-broker/issues/40) course E). Where
neither of the two occurs — a session that keeps running, never resumes, and whose claim
subject no later incarnation claims — the copy is retained until an operator removes it or
[issue #70](https://github.com/nberlee/mqtt-nats-broker/issues/70)'s stream-identity
remedy supplies the fact that would license collecting it. A retained copy is invisible to
the client: it is never published, because the delivery gate refuses a copy no live claim
of its own incarnation authorizes.

On the successful-PUBREC path, if the incarnation-fenced `AffineDone` write fails, the
affine copy remains unacknowledged and the register is durably rewritten as retired; the
immediate source-state probe sees the copy still live and removes neither. Orphan
reconciliation collects the resulting triple — the `$MQTT_qos2assign` claim, the retired
`$MQTT.inflight.` register and the copy — even under a live session record: the register is
durable evidence of a successful PUBREC, so under a live reference the sweep records
`AffineDone` from it, deletes the copy at its exact sequence with a confirmed delete,
reaps the claim and deletes the register last. Terminal claims of a live generation are
likewise reaped rather than left to an owner resume that may never come.

**What remains open in that area, stated with its direction.** Two populations:

- **A `materialized` assignment whose copy is gone** still waits for its owner. That is
  [issue #68](https://github.com/nberlee/mqtt-nats-broker/issues/68)'s residual
  8, unchanged, and re-storing a replacement copy is refuted twice in
  the dossier.
- **A NONTERMINAL claim of a live generation whose source is authoritatively gone** is
  reconciled only by its owner's resume, and that is a proof rather than an omission. No
  fact an owner-independent pass could write there is both true and terminal:
  `AffineDone` would assert a delivery that never happened, `Lost` is unprovable without
  the payload and is never reapable, `SourceAcked` alone leaves the claim nonterminal,
  and `Discarded` is false while the session is live — and committing it makes a
  concurrent materializer withdraw an unpublished copy, because that materializer stores
  the copy BEFORE its own phase CAS, so no phase guard can see the store. So the claim,
  and any copy a late materializer gives it, are retained until the owner returns.

**A residual on the owner's own path, narrowed rather than closed.** `recoverQ2AffClaims`
does settle that nonterminal population, and its window is the final copy read to the
CAS — bounded RETRIES, not one round trip, since the transition may repeat load-and-CAS
up to three times. Within that window a dispatched materializer can store a copy the
transition then discards. The ordering (source read first, copy read LAST) and a
retry-time phase veto narrow it; nothing closes it, because the claim and the copy live
on different streams and JetStream commits to one stream at a time. It is narrowed
further in practice by `moveStartedSharedQoS2` dropping a message whose Message Expiry
Interval has elapsed BEFORE it elects or stores anything, so the actor that could store
the copy refuses to when the source expired.

**And a stated limit on shape refusal, in the direction it actually runs.** Every checked
transition and reap this reconciliation performs refuses a record failing
`q2AffShapePrecheck` — the sweep shape validator, the generation floor and the
direct-decision identity floor — inside the CAS loop, before any mutation. Those reject
the enumerated structural defects; they do NOT reconstruct the order in which this
broker's writers may set these fields. A self-consistent record that no supported writer
emits may therefore pass and be interpreted. Under the compatibility boundary no such
record exists, because no release produced one. The converse is not assertable: an
invariant of the form `AffineDone ⇒ materialized` would refuse a LEGITIMATE record, since
the delivery gate's `Discarded` arm records `AffineDone` before its phase arm is
reached.

**[issue #67](https://github.com/nberlee/mqtt-nats-broker/issues/67): the broker does not
release a source against a store response.** Because `$MQTT_out` is interest-retained, a
copy stored after its consumer is gone succeeds and keeps nothing. Every route to the
group source's acknowledgement therefore proves the copy with a presence check on the copy
subject and authorizes the release from `copyPresent ∨ AffineDone ∨ Discarded ∨ Lost ∨
SourceAcked`, refusing otherwise. A claim left nonterminal by that refusal is
**[issue #68](https://github.com/nberlee/mqtt-nats-broker/issues/68)**'s to resolve;
refusal preserves the only recoverable asset, which is the unacked group delivery.

**The stated residual: a consumer deleted between the final proof and the ack.** The
guarantee is conditioned on a fresh but **non-atomic** observation, and that wording is
exact rather than cautious. The claim read and the copy read are separate JetStream round
trips, the copy lives on a different stream from the claim, and JetStream's
`CONSUMER.DELETE` carries no precondition field at all — so no finite check binds copy
existence to the acknowledgement that follows it. The interleaving, worked:

1. A broker proves the copy present on `$MQTT.out.q2.<hash>.<gen>.<claim-hash>`.
2. On a claim that was not already `materialized`, the broker then commits the
   `claimed`→`materialized` CAS — a load-and-CAS with a three-attempt retry budget
   (`mqttQ2AffClaimAttempts`), each attempt a further round trip.
3. An operator, or any other client of the JetStream API, deletes
   `$MQTT_Q2AFF_<hash>_<gen>`. Interest retention takes the proven copy with it.
4. The broker's confirmed group ack (`confirmSourceAckAndRecord`) commits, irreversibly
   releasing the group source.

**The window spans step 1 to step 4, and step 2 is part of it.** How much of step 2
depends
on the route, and only ONE route omits it entirely:

- The contender's foreign-materialized arm never enters `materializeQ2AffCopy`, so its
span
  really is the copy lookup and then the ack.
- An owner re-verifying an already-`materialized` claim still calls `advanceQ2AffClaim`,
  which **loads the claim** before finding the phase unchanged and skipping the write. The
  CAS is a no-op; the load is not.
- A fresh or on-behalf materialization pays the full load-and-CAS, retried up to three
  times.

The span is not zero. Such an assignment is left `materialized` with no copy and no
`AffineDone`, which is exactly the state `recoverQ2AffClaims` records as `Lost` on the
owner's next resume — so the outcome is retained as evidence rather than laundered,
subject to the resume caveat above
([issue #68](https://github.com/nberlee/mqtt-nats-broker/issues/68)).

That discrimination holds **while the owning session record still exists**. If the
record disappears first — the session expired, or a broker died without tearing it
down — a legitimate teardown deleting the consumer and an out-of-band destruction
of it look identical, so orphan reconciliation records `Discarded` (which
MQTT 5.0 [4.8.2] permits) rather than `Lost`. A `Lost` flag already committed is
never automatically removed except by a `PubRecProven` a surviving PUBREL still
licenses (below); what cannot always be recovered afterwards is a loss
that occurred before the record vanished and that no broker had yet recorded. A
discarded assignment is itself retained until the source is proven closed, so
reaping it can never let a redelivery elect a second winner.

**What remains in this section**, therefore: the out-of-band consumer destruction above,
whose `Lost` marking depends on the owner resuming
([issue #68](https://github.com/nberlee/mqtt-nats-broker/issues/68)'s residuals
1 and 8), and
[issue #67](https://github.com/nberlee/mqtt-nats-broker/issues/67)'s non-atomic
span between the final copy proof and the source ack. Both are stated
with their mechanism rather than a bound they do not have.

`mqttProcessPublishReceived` stores the correlated PUBREL before it records `AffineDone`,
so PUBREC → broker stop → out-of-band consumer destruction leaves
`materialized ∧ ¬AffineDone ∧ copy absent` for a message the client already answered. A
`Lost` recorded for that shape is untruthful but never a deviation: `Lost` releases the
group delivery without re-offering the message, and the handshake completes from the
independently persisted PUBREL. Recording `Discarded` for that shape is not available:
where a correlated PUBREL proves PUBREC it would merely be untruthful, but for the
undifferentiated shape, where nothing proves the client was reached, it would deprive a
client still owed the PUBLISH, and `[MQTT-4.8.2-4]` does bite.

The stored PUBREL now names the assignment it completes, as a bound
`(claim subject, copy subject)` pair, and `reconcileQ2AffPubRelProofs` resolves that
reference on resume before any loss can be inferred. A resolved reference records
`PubRecProven`, which outranks `Lost` in either arrival order, so even a `Lost` that won
a cross-broker race is corrected. PUBCOMP will not acknowledge such a PUBREL away while
its proof is unrecorded, and it keeps the packet identifier reserved while it refuses. A
duplicate PUBREL record under an identifier already tracked by a different record is
discharged before it is acknowledged, for the same reason. The loss diagnostic is emitted
only for a verdict that actually landed, so a proof winning the race no longer produces a
loss report with no loss behind it — and a proof that arrives AFTER a verdict was recorded
and logged retracts that report explicitly, since it also reaps the record that would
otherwise contradict it. The loss report itself is worded as provisional and the two lines
carry no guaranteed order, because the record rather than the log is the authority.

**Five residuals remain, each with its mechanism rather than a bound it does not have.**

- **A whole-bundle reset destroys the proof.** The PUBREL and the copy identity it
  names live on `$MQTT_out`, so a reset takes both, and a surviving `Lost` on the claim
  can no longer be corrected. Recreating `$MQTT_out` ALONE is no longer a supported
  operation and is refused at startup
  ([issue #70](https://github.com/nberlee/mqtt-nats-broker/issues/70)); what
  remains is the accepted-data loss a
  reset causes by construction, which coupling never fixed.
- **The reconciliation is not atomic with the consumer deletion.** Teardown records every
  stored PUBREL's proof before deleting the consumer that retains them, but a broker still
  serving the retiring generation can store a proof-bearing PUBREL AFTER that scan's last
  read and BEFORE the delete. That record dies with the consumer, and a `Lost` already on
  its claim is then uncorrectable. The window is narrow — it needs a stale broker
  completing a PUBREC inside the teardown's own delete interval — but it is real, and it
  is the ordinary late-proof case rather than the malformed-reference one below.
  **Closing it requires a durable mechanism, and a cheap one was refused rather than
  shipped.** A store-then-verify read of the generation's standing is REFUTED and must not
  be re-proposed: the verifying read is not crash-persistent, and the arm it would take
  does not clear an existing `Lost` anyway. Three candidate closures
  remain, each its own piece of work: a stale-serving predicate for the retiring AFFINE
  generation — which
  [issue #40](https://github.com/nberlee/mqtt-nats-broker/issues/40)'s closure
  does NOT supply, since its licence names the SESSION
  generation and the affine one outlives incarnations — after which the existing
  scan-before-delete suffices; a
  retention handoff that keeps proof records independent of the consumer; or a claim-side
  "PUBREL owed" intent with register-driven recovery.
- **A teardown carrying a MALFORMED carrier still loses it.** Session teardown now
  reconciles every stored PUBREL's PUBREC proof into its assignment BEFORE deleting the
  consumer that retains those records, and fails closed on a walk it could not complete or
  a claim it could not read — so the ordinary late-proof-then-teardown sequence no longer
  strands a `Lost ∧ Discarded` claim. The exception is a reference this broker does not
  write: it names no assignment that can be identified, so nothing can be recorded and no
  retry could ever succeed, and failing closed there would wedge the session's teardown
  forever. Such a record is destroyed with its consumer, with a diagnostic. The claim it
  could not name is `Discarded` regardless, which MQTT 5.0 [4.8.2] permits.
- **A permanently unreadable claim, or a malformed carrier, defers rather than
  resolves.** Recovery writes no loss verdict for that incarnation at all — an inference
  drawn from a search that failed is a guess — and PUBCOMP withholds its acknowledgement,
  holding one packet identifier and one Receive Maximum slot until the record becomes
  readable. Fail-closed, and an availability cost rather than a correctness one. Only
  this broker writes those headers, so a malformed one is corruption or direct backend
  manipulation, never something a client can send.
- **An authoritatively ABSENT claim is acknowledged, not withheld.** That is not
  fail-closed and is not claimed to be: with no record there is nothing for a later
  resume to report untruthfully, and withholding would hold the exchange forever on
  something that can never reappear.

**Residuals of on-behalf restoration itself.** A contender restoring a destroyed
consumer refuses, storing nothing and acking nothing, on: a record whose `Q2Aff` is not
exactly the canonical provisioning shape or whose variable fields are out of bounds; a
record carrying a teardown marker; an indeterminate consumer lookup or stream read; a
nonzero `ConsumerLimits.InactiveThreshold`; an unconvergeable immutable mismatch; and a
second storage conflict after one bounded retry. The owner's own recovery
additionally declines to retry while `$MQTT_out` carries a nonzero
`ConsumerLimits.InactiveThreshold`, because the retry would arm a deletion timer on
a durable the refused create had left untouched — so an operator who mutates that
limit after startup keeps today's inert provisioning failure rather than gaining a
reapable durable.

**That read is not atomic with the retry, and the remaining window is stated here
rather than narrowed again.** It requires all three of:

1. the owner's initial create meets the exact `MemoryStorage` immutable conflict
   against an existing affine durable, so the recovery is entered at all;
2. `$MQTT_out`'s `ConsumerLimits.InactiveThreshold` changes from zero to a
   **positive** value after the recovery has read the stream and before its retry
   is applied — which `validateOutStream` refuses at startup, so it can only be a
   stream mutated afterwards;
3. the retry is applied server-side, arming the durable's deletion timer, but its
   response is lost, so the recovery still reports failure.

If the client then stays disconnected through that threshold, the durable and the
copies it holds are reaped. **This is the same fate an ordinary owner create
already meets under that post-startup mutation** — it is not a new class of
debris. What the window removes is an accidental preservation that the storage
conflict itself was providing, and which came bundled with a session that could
never resume. Closing it is not available: JetStream's consumer create carries no
precondition, so nothing can fence the update against a concurrent stream change.

Three of the contender-side refusals leave debris worth naming. The teardown check
narrows but does not close its race, because consumer
creation has no precondition on the record's sequence, and **nothing reclaims a
recreated affine durable by reference any more**:
[issue #40](https://github.com/nberlee/mqtt-nats-broker/issues/40) course E removed
`deleteOrphanQ2AffConsumers`. A stream update landing
between the inactivity pre-check and the create yields a nonzero effective threshold
that the returned-config arm refuses; a positive one leaves a durable carrying a
deletion timer, which that same limit later reaps, while a **negative** one leaves a
timerless durable that nothing reaps on a threshold, since there is none — ordinary
teardown deletes it, and there is **no sweep fallback behind that**: if the session
never reaches an authorized teardown the durable is retained until an operator removes
it, which is the course-E leak stated above. And restoration can still
keep nothing while `$MQTT_out`'s configured duplicate window has an entry for the
copy's stable `Nats-Msg-Id` from an earlier no-interest store; the validator waives
`Duplicates`, so that bound is operator-configured.

Packet-identifier continuity across a broker restart or failover is **not** a deviation,
here or on any other outbound path: a started delivery's identifier is durable and is
restored before the redelivery. See "Outbound in-flight identifiers" below.

**Scope.** Affinity is enforced by the brokers that consult `$MQTT_qos2assign`, which
is every broker serving the account — they all run this tree (see the Compatibility
boundary). It is stated as scope rather than as a rollout condition: a broker that did
not consult the claims could redistribute a started delivery another broker had
claimed, and there is no runtime capability gate that would stop it. That gate is
noted as a possible follow-up, not as a mixed-fleet accommodation.

**A record whose shared QoS 2 membership carries no affine generation is refused,
and nothing reclaims it.** No writer on this tree can produce that pairing, so it
can only have been written by a pre-release development broker. The same applies to
a persisted shared QoS byte outside 0..2, which the resume would otherwise clamp
into a live QoS 2 membership. Both are refused at
CONNECT, in the startup expiry sweep, at a fired expiry timer, and by the sweep's
shared validator (see "Session-affine shared-subscription QoS 2" in
`docs/ARCHITECTURE.md`). The residual is what the refusal costs, and it is wider
than that one session:

- The record is never resumed, never rewritten, never claimed and never deleted, so
  it and any consumers it names persist. Expiring it would destroy the state an
  assignment owed to a started delivery is arbitrated from, so that is the stated
  recovery rather than an oversight.
- **The affine half of the orphan QoS 2 sweep is suspended account-wide while it is
  present, and only that half.** The record carries qos-2 memberships while naming no
  affine generation, so it contributes no affine reference although the session it
  describes may own an affine consumer and outstanding claims; nothing can then prove
  which affine generations are still referenced, and `reconcileOrphanQ2AffClaims` is
  suppressed for every session in the account. (The retired affine **register** arm is not
  behind the gate.) Since nothing removes the record, that is permanent, and it is logged
  as a warning naming the recovery on every pass. **Inbound QoS 2 holds, outbound
  in-flight registers and PUBREL consumers keep being reclaimed**: the record's identity
  and generation are sound, so the references it contributes to the first two classes are
  complete, and the PUBREL class reads no reference at all (its licence is the name's
  RETIRED ownership). A record whose *identity* cannot be established — undecodable,
  unattributable, or carrying a malformed `Gen` — is the stronger case and still aborts
  the whole pass. Either way the recovery is the same: stop the account's brokers and
  reset the broker-owned `$MQTT_*` streams — all seven, which are one recreation unit.

Plain (non-shared) subscriptions no longer drop an unacknowledged QoS 1/2 PUBLISH
on UNSUBSCRIBE — see the next section.


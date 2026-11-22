## Session-affine shared-subscription QoS 2

A QoS 2 message delivered to an MQTT 5.0 Shared Subscription is pending on the
queue-delivered **group** durable from the moment its PUBLISH is sent until the
client's PUBREC. Left there, a member leaving in that window makes AckWait offer
the started message to a different member — which MQTT 5.0 [4.8.2] forbids. The
broker therefore takes durable ownership of a started delivery and moves it off
the group durable entirely. Implementation and its invariants are in
`internal/mqtt/qos2_shared_affine.go`.

Two durable pieces:

| what | where | written by |
|---|---|---|
| assignment claim, one per `(group durable, source sequence)` | `$MQTT_qos2assign`, `$MQTT.qos2.assign.<group-durable>.<seq>` | a **create-only** CAS elects the winner; every later transition is a CAS at the record's exact sequence. Seven of the ten transitions also assert the winner's identity, and **four assert the claim's INCARNATION** (below); the transitions that assert neither record owner-independent facts about the source message or the session and rest on the per-subject CAS alone |
| affine copy of the message | `$MQTT_out`, `$MQTT.out.q2.<client-id-hash>.<generation>.<claim-hash>.<incarnation>` | a **create-only** CAS, so exactly one of several legitimate materializers wins |

The claim is the arbitration record and it is honored **indefinitely** — not for
the lifetime of a deduplication window. `Nats-Msg-Id` on the copy store is an
optimization that narrows a duplicate-copy window; ownership never rests on it,
for the same reason the inbound move protocol does not rest on it.

**Session generation.** `<client-id-hash>` is a hash of the client ID, so a later
clean session of the same client reuses it. A random 22-character generation,
persisted with the session record, therefore scopes all three affine names — the
copy subject, the consumer durable `$MQTT_Q2AFF_<hash>_<generation>`, and its
deliver subject `$MQTT.deliver.q2.<hash>.<generation>` — so a leaked consumer from
an earlier generation can neither read a new generation's copies nor inject into
its delivery subscription. On resume the three are validated together and a
mismatch **fails closed**: the consumer that cannot be accounted for may still
hold an in-flight PUBLISH, so it is preserved for diagnosis rather than replaced.

**Claim incarnation, and why the subject is not an identity.** The election is a
create-only CAS, so a claim subject can be won **again** after its record is reaped —
by a group delivery callback that was already dispatched when the reap happened, which
`DeliverNew` on the group durable cannot cancel. `Winner`, `Gen` and `ClaimHash` are
identical across those attempts, and a stream sequence is not an identity — a
`$MQTT_qos2assign` whose sequence space restarts reissues them, which no supported
operation now produces on its own
([issue #70](https://github.com/nberlee/mqtt-nats-broker/issues/70) made the
broker-owned streams one recreation unit, and
a supported reset takes the referenced state with the claims), but administrative
deletion and partial restore still do. So the record carries a `Nonce`, minted
once at the election and never rewritten, and it does three things:

- It scopes the **copy subject**, so a replacement can neither read, adopt nor lose
  the copy of the incarnation it replaced. Without it both incarnations derive one
  subject, and a superseded materializer's withdrawal destroys the replacement's copy.
- It scopes the copy's **`Nats-Msg-Id`**, because a dedupe entry outlives its message:
  an incarnation-blind key would make a replacement's store onto its own fresh subject
  a silent no-op for the whole `Duplicates` window, so that claim would never
  materialize. This is not the attempt-scoped identity
  [issue #67](https://github.com/nberlee/mqtt-nats-broker/issues/67) refuted —
  one incarnation
  has many delivery attempts and every one produces the same key, which is what keeps
  a retry idempotent — so the value is taken from the PERSISTED claim, never from an
  election candidate that may have lost.
- It **fences the transitions that state something about one incarnation's own copy**:
  the `claimed → materialized` phase, `AffineDone`, `Lost`, and the source-gone
  `Discarded`. `advanceQ2AffClaim` checks it after loading the record and **before**
  mutating — deciding afterwards is too late, because the write has already moved the
  successor's record. `SourceAcked` is a fact about the source MESSAGE and the teardown
  discards are facts about the SESSION, so those opt out and apply to whichever
  incarnation holds the subject.

**What the carriers hold is the copy SUBJECT, not the incarnation.** An actor holding a
delivered copy derives the incarnation from that subject. Where no delivered subject is at
hand — the pending entry and the in-flight register, which the PUBREC, expiry and
oversize-discard paths reach holding a packet identifier and nothing else — the pair
`(claim subject, copy subject)` is carried instead, and every use binds the two. A bare
incarnation is not enough: it says which incarnation a claim
reference belongs to but never WHICH COPY, so a carrier naming another live claim's
subject together with that claim's own valid incarnation is internally consistent and
still about a different delivery. Crediting it would record a completion on a claim that
never delivered anything, and the delivery gate's terminal branch then disposes of that
claim's copy — the message is lost, which is
[issue #69](https://github.com/nberlee/mqtt-nats-broker/issues/69)'s failure in
a different disguise.

Three checks make a carried pair usable, and none of them follows from the others:

- **the record's own shape** (`mqttInflightRecordIdentityOK`): a register naming a claim
  whose carried copy yields no incarnation is REFUSED rather than interpreted, because
  `_EMPTY_` is `advanceQ2AffClaim`'s deliberate opt-out and would silently disable the
  fence;
- **the claim must name THIS copy** (`q2AffClaimForCarriedCopy`, the single place a
  carried pair becomes a claim), which is what refuses a reference to a foreign claim. A
  mismatch is treated as a SUPERSEDED INCARNATION, the one mismatch that licenses
  disposing of the copy, only when the mismatching copy is a copy of THAT assignment under
  another incarnation: same owner, same generation, same claim hash, differing in the
  incarnation token and nothing else, which is the only shape a reap-and-re-election
  produces. That is one predicate (`q2AffCopyIsSupersededIncarnationOf`) rather than a
  comparison repeated per site, and **both** disposing paths use it: the retirement route,
  and the delivery gate, which takes its claim subject from the copy's own HEADER and so
  can meet a copy persisted on one assignment's subject under another assignment's header.
  Bare subject inequality is a weaker statement (the assignment whose copy subject it
  actually is may be perfectly live), so acknowledging it away loses that message and
  strands its claim without `AffineDone`. A cross-assignment mismatch is a persisted shape
  this broker does not write, so it is refused, paced, and left for an actor with
  evidence.

  On the retirement route the distinction is load-bearing rather than cosmetic: the
  transition refuses either way, but the retirement it leaves behind outlives it and settles
  on the copy in hand at the next redelivery;
- **on recovery, the register's own SOURCE must PROVE the pair.** For an affine delivery
  the source IS the copy, so a pair is installed only where the source is LIVE and the
  stored message at the register's `Dur`/`Seq` is on the carried copy subject, the one
  fact neither of the other two checks can see. The predicate is positive: an
  indeterminate consumer lookup, an indeterminate message read and an authoritatively
  absent consumer install no pair, because nothing licenses installing an authoritative
  pair on the strength of a source that was never read. A COMPLETE source is outside the
  predicate, because no pair is installed for one: that register is dropped as a delivery
  whose exchange finished. The source is read anyway to classify the register, so the
  check costs no extra request.

  An unproven register is then reserved rather than interpreted, and it joins the
  **duplicate-source grouping as an unowned member** rather than being set aside on its
  own. That difference is the whole protection: an unproven pair does not prove the
  identifier was never transmitted — the client may hold THAT identifier rather than a
  sibling's — so setting it aside would turn a two-member group into a one-member one and
  install the sibling as an authoritative singleton *with* a `cpending` mapping, which the
  source's redelivery then follows to re-send the payload under a second identifier.
  Reserving both identifiers does not prevent that; only withholding the mapping does. As
  an unowned member it poisons every sibling of its source, exactly as a register whose
  claim could not be established does: every identifier reserved, no record installed, no
  source mapping, and new outbound QoS 1/2 allocation withheld for the session. The
  reservation is also marked so no terminal path settles the record — the client's own next
  acknowledgement must not delete the evidence an operator has to look at.

**A refused copy is handed back on an exponential backoff, never on a plain NAK.** Every
refusal on the affine delivery path — an unreadable claim record, an absent one, an
unattributable one, a phase not yet advanced, and the retired settlement's own refusals —
goes through one helper that NAKs *with a delay*. A plain NAK is re-offered immediately, so
a refusal state that PERSISTS becomes a request storm: every delivery a claim
load and a log line. Those states
are not exotic — `docs/CONFORMANCE.md` states three windows in which a copy legitimately
outlives the claim that would authorize it, and an unavailable backend produces the same
shape for as long as it lasts — so the storm is reachable in ordinary degraded operation.

The delay doubles from 100 ms to a 30-second cap, and it is derived from **JetStream's own
delivery count** for that message, so it needs no per-copy state: nothing to grow, nothing
to evict, nothing a restart loses. The first refusal is paced at the base delay, which
keeps the common interleaving fast — a copy delivered before its claim's phase advance is
normal, since the copy is stored before the record is advanced — while a sustained refusal
settles at the cap, which paces its diagnostics with it. A payload nats-server cannot parse
is treated as a plain NAK (`consumer.go`), so the wire form has its own test.

**Claim state.** A claim carries a monotonic phase (`claimed` → `materialized`,
"was a copy provably created at some earlier instant?") plus three independent
completion facts:
`SourceAcked` (the group delivery's ack is proven committed), `AffineDone` (the
copy reached a terminal state) and `Discarded` (the owning session ended). Every
transition preserves facts already proven, and a claim may be deleted only when
`SourceAcked ∧ (AffineDone ∨ (Discarded ∧ the copy is authoritatively absent))`.
`Discarded` deliberately does **not** imply `SourceAcked`: reaping a discarded
claim whose group ack never committed would let the source redelivery elect a
fresh winner. For the same reason the group ack is proven by a JetStream double
ack: `confirmSourceAckAndRecord` records `SourceAcked` only once `submitSourceAck`
reports it confirmed, never on the ordinary fire-and-forget `sendAck`.

A fifth field, `Lost`, records the one outcome that is neither completion nor a
permitted discard: the affine consumer was destroyed out of band, and interest
retention took its pending copies with it, so delivery of a QoS 2 message the
broker accepted can no longer be PROVEN. `Lost` is terminal (no contender waits
on it, and the group delivery is released) but never reapable, because the record
is the only durable evidence of that unproven outcome and a clean reap would
erase it. `Lost` and `AffineDone` are mutually exclusive and are not
independently merged: whichever the durable record already proved stands, unless
`PubRecProven` is present, which outranks both (below).

**`Lost` is not proof that the message failed to reach the client**, and the
distinction is operator-facing. The write order that justifies the inference
holds for the JetStream copy acknowledgement, not for the client's PUBREC, which
is answered before `AffineDone` is recorded — see the write-order paragraph
below. A client may therefore have received and acknowledged the PUBLISH while
the assignment looks lost. Nothing is redistributed and the client is not
deprived.

**A sixth field, `PubRecProven`, records that proof, and it is its own
field rather than a reuse of `AffineDone` for a reason that is not stylistic
(below).** The
stored PUBREL is the durable, account-wide record that the client answered
PUBREC, so it NAMES the assignment it completes — as a bound
`(claim subject, copy subject)` pair, never the claim subject alone, because a
claim subject is reused by a later incarnation and a bare reference would credit
a successor claim with a delivery it never made (the
[issue #69](https://github.com/nberlee/mqtt-nats-broker/issues/69) loss).
`PubRecProven` is set only by the two routes that hold such a
resolved carrier: the owner's resume pass and the PUBCOMP arm below.

`PubRecProven` is the ONLY fact in the record that outranks `Lost`. `Lost` is an
inference from an absent copy — "could not prove", not "never delivered" — and an
inference must never outrank a proof, so `mergeProven` clears `Lost` when
`PubRecProven` is present, in either arrival order, so a `Lost` that
wins a cross-broker race is still corrected.

**Generic `AffineDone` is deliberately NOT given that power.** It means *terminal
copy disposition* and is written by seven routes — the session discarded, a
redelivery under an already-terminal claim, a subscribe denial, expiry, an
oversize discard, retired-source settlement, and the ordinary PUBREC. One of
those is the delivery gate's own `AffineDone || Lost` arm, so if `AffineDone`
outranked `Lost` then "this claim is already `Lost`" would become the reason to
clear `Lost`, confirm the copy acknowledgement and reap — laundering an unproven
outcome into a clean deletion. That path is reachable, not theoretical: a delayed
materializer holding a `claimed` snapshot can store a copy while recovery is
committing `Lost`, and the restored consumer delivers it.

A record asserting `PubRecProven ∧ Lost`, or `PubRecProven ∧ ¬AffineDone`, is one
this broker does not write. Both are REFUSED by the shape validator rather than
normalised by the next merge, and the refusal is checked before the
already-proven short circuit on both proof routes.

**The reference is resolved on resume, before any loss can be inferred.**
`reconcileQ2AffPubRelProofs` runs as the first step of the affine half of
`resendPendingRedelivery`: it walks this incarnation's stored PUBRELs, resolves
each bound reference through the single helper `q2AffClaimForCarriedCopy`, records
`PubRecProven` through the ordinary fenced transition, and **performs the reap
itself**. The reap cannot be discharged by ordering, because the
recovery-and-reap route is skipped whenever affine consumer restoration fails —
which is also why the pass runs before that restoration rather than beside
`recoverQ2AffClaims`. It needs no consumer: it walks `$MQTT_out` by subject and
writes to `$MQTT_qos2assign`. It is *not* serialized against affine deliveries —
the restore gate opens first — so a restored callback may be proving the same
claim concurrently; that is a fenced race, and the fence is the transition's
nonce-and-copy CAS, which both parties take.

The pass reports whether its evidence is COMPLETE, and `recoverQ2AffClaims`
refuses to infer a loss on anything less. An absent copy is only evidence of a
loss once the thing that would refute it has actually been looked for; concluding
one from a search that failed is a guess, not a fail-closed reading. The next
resume simply tries again. The loss diagnostic is also emitted only once its CAS
has landed, so a write that lost its race announces no loss that was
never recorded.

**PUBCOMP will not acknowledge a PUBREL away while the proof it carries is
unrecorded**, and it holds the reservation while it refuses. The obligation is
resolved BEFORE the pending entry is removed, and the entry is untracked only on
the path that will acknowledge: the allocator reads `pendingPubRel`, and
`receiveMaxOccupancyLocked` counts an entry the custody ledger does not own, so an entry
removed and then withheld frees its packet identifier, a later exchange re-mints it
after a wrap, and when the original
redelivers the duplicate branch acknowledges it away — destroying the evidence
the withholding existed to protect. The final re-lock re-validates four things
before removing anything, because the resolution ran without the session lock:
the connection still owns the session, the entry is still present, it still names
the same `(durable, sequence)`, and it still carries an acknowledgement subject.
An AckWait redelivery of the same record is allowed through, which is why the
acknowledgement subject is taken from the untrack rather than from the earlier
copy. A claim that is authoritatively ABSENT acknowledges rather than wedging —
with no record there is nothing for a later resume to report untruthfully, and
withholding would hold the exchange on something that can never reappear — while
an unreadable one, an unsupported shape and a malformed carrier all withhold. A refused
carrier is reported ONCE per RECORD per connection: AckWait re-offers a withheld record
forever, so warning on every attempt is unbounded output about one unchanging fact — and
keying that suppression by anything coarser than the record silences a genuinely different
one, since several PUBREL records legitimately share a packet identifier. The same
discharge guards the **duplicate-record branch** of the PUBREL delivery callback: several
PUBREL records under one packet identifier is a supported stale-broker shape, and the
duplicate may carry the only reference to a *different* assignment, so it is discharged
before it is acknowledged away rather than simply discarded.

The reference's own validation is exact rather than lenient, because a lenient reading
fails OPEN: a value that parses but is not one the broker emits resolves to an absent
claim, and absence is an acknowledging outcome. So each header must appear **exactly
once** — reading the first of two would silently pick one of two assignments — and the
claim subject's sequence must be canonical, the value `strconv.FormatUint` produces, not
merely something `ParseUint` accepts.

The loss report is worded as **PROVISIONAL**, and when a proof CLEARS a `Lost` that was
already recorded the report is RETRACTED in the log. There is deliberately **no ordering
rule** between the two, because the code could not keep one: the record is the authority
and the log is a derived view of it, the two cannot be made transactional, and a concurrent
proof can clear the verdict and reap the claim between recovery's CAS and its own log line.
Wording the report provisionally removes that requirement instead of adding machinery to
meet it, so either interleaving reads truthfully.

A superseded broker's PUBREL store is not CAS-conditioned, so it can
land after this incarnation's scan completed and its verdict was written and logged; the
proof then clears `Lost` and the claim is reaped, so without the retraction the operator is
left with an erroneous report and nothing durable contradicting it.

The loss diagnostic is likewise emitted only for a loss that is ON the record the
transition left behind. A nil error is not the verdict: the transition reports success for
a write `mergeProven` turned into a no-op, which is exactly what a concurrent
`PubRecProven` does, and for a record that vanished between the reading and the write.

**Teardown records the proofs before it destroys them.** Deleting the PUBREL consumer
drops its records with it, and the discard that follows preserves any `Lost` already on the
claim — which `reapable` then refuses forever, leaving an authoritative record calling a
delivered message lost. So `deleteTeardownTargets` reconciles every stored PUBREL's
reference into its assignment BEFORE that delete, and fails closed on a walk it could not
complete or a claim it could not read, since the teardown is re-driven and the cost of
failing closed is a retry. It runs for an ADOPTED teardown too — the broker that deletes
the consumer is the one that owes the reconciliation — and every step is idempotent. The
one case that proceeds rather than failing closed is a reference this broker does not
write: it identifies no assignment, so no retry could succeed and failing closed would
wedge the teardown forever.

What that reconciliation does NOT do is fence the writer: it is not atomic with the
delete, so a broker still serving the retiring generation can store a proof-bearing PUBREL
inside the interval between the scan and the deletion. Closing that needs a durable
mechanism: writer quiescence, a retention handoff, or a claim-side intent. A
store-then-verify read of the generation's standing does not close it, on two independent
counts: the verifying read is not crash-persistent, so a writer that stops between its
store and its read reopens the window; and the arm such a read would take does not clear a
`Lost` already on the claim.

The residuals this leaves are stated in `docs/CONFORMANCE.md`.

**Releasing the group source is authorized by evidence, never by the phase.** The
phase is a record of the past: `$MQTT_out` is interest-retained, so the copy a
`materialized` claim names can be dropped with its consumer afterwards, while the
source ack is irreversible and releases the message from the shared group forever.
So `materializeQ2AffCopy` proves the copy with a PRESENCE CHECK on the copy
subject, and `sourceAckAuthorized` admits the ack on
`copyPresent ∨ AffineDone ∨ Discarded ∨ Lost ∨ SourceAcked` and on nothing else.
`PubRecProven` adds no disjunct, because it implies `AffineDone`.

Three consequences, all deliberate:

- **A store RESPONSE is not evidence, in either direction.** A success can be a
  no-interest store that kept nothing; a rejected create-only CAS means "the
  subject is not empty", not "a copy is there now". Both outcomes therefore
  converge on one presence check rather than only the rejected one.
- **An already-`materialized` claim is re-verified and never re-stored.** An absent
  copy under it is ambiguous — consumed by its own delivery, or dropped with its
  consumer — and a replacement would be a copy no delivery may publish.
- **A failed materialization does not end the attempt.** The claim is re-read and a
  terminal fact still authorizes the release, because `reapable` refuses without
  `SourceAcked`: withholding it would make every discarded claim permanently
  unreapable. `Discarded` is required here, not merely permitted.

Where nothing is authorized the move proves nothing, writes nothing and acks
nothing, leaving the source for AckWait. For a claim that reached `materialized`
that refusal still does not resolve anything, and the delivery waits for its owner
— [issue #68](https://github.com/nberlee/mqtt-nats-broker/issues/68)'s
residual 8. For a claim that never did, the contender now RESTORES the
winner's destroyed consumer and materializes onto it (see "On-behalf restoration"
below), so the stall is closed without the owner. The residual it keeps —
a consumer deleted between the final proof and the ack — is stated in
`docs/CONFORMANCE.md`; `CONSUMER.DELETE` is unconditioned, so no finite check
closes it.

**The retry bound is conditional, and it was measured rather than assumed**
(`TestQ2AffCopyStoreWithNoInterestSequenceAndDedupe`). The create-only expectation
is checked against the current last message on the SUBJECT, so an absent subject
accepts expected `0` however many no-interest stores preceded it — a retry is never
rejected as a CAS conflict. Deduplication is checked afterwards, and its entry
outlives the message it was recorded for, so a retry carrying the copy's stable
`Nats-Msg-Id` stores nothing even with interest present. Once retaining interest
exists and remains, suppression therefore lasts at most the stream's **configured**
duplicate window — the validator WAIVES `Duplicates` rather than fixing it, so an
accepted `$MQTT_out` may carry any window. Where interest never returns there is no
bound at all, and that indefinite stall is
[issue #68](https://github.com/nberlee/mqtt-nats-broker/issues/68)'s. Varying
the msg-id per attempt
is **refused**: expect-0 succeeds on a now-empty subject, so a stale materializer
would store a second copy that NAKs forever once its claim is reaped.

Telling the two apart is a matter of WRITE ORDER, not of observation. `AffineDone`
is recorded **before** the copy is acked, so an absent copy under a claim that
never reached `AffineDone` was never acked **by the JetStream delivery** — it was
dropped with its consumer. Every broker reads that identically, which an "I saw the
consumer disappear" flag could not: the broker that observed it may be gone, or the
consumer may have been recreated, by the time anyone reconciles.

**That inference is about the copy ack, and it does NOT extend to the client's
PUBREC.** `mqttProcessPublishReceived` calls `trackAsPubRel` and stores the
correlated PUBREL *before* it reaches `mqttFinishQ2AffineDelivery`, which is what
records `AffineDone`. So PUBREC, then a broker stop, then an out-of-band consumer
destruction leaves `materialized ∧ ¬AffineDone ∧ copy absent` for a message the
client has already answered. Two decisions rest on the distinction:

- Re-materializing a `materialized` claim is **refused**, precisely because a
  replacement copy there can become a second PUBLISH for an exchange already past
  PUBREC.
- The `Lost` that owner-side recovery would record for this shape on the absent copy alone
  is a **false loss report**. It is not a conformance defect (`Lost` releases the group
  delivery without re-offering the message, so nothing is redistributed), but it is
  untruthful, so the stored PUBREL names the assignment it completes, and
  `reconcileQ2AffPubRelProofs` resolves that reference before any loss can be inferred,
  recording `PubRecProven`, which outranks `Lost`. See the `PubRecProven` paragraphs
  above.

That inference is authoritative **while the owning session record still exists**.
Once it is gone, a legitimate teardown deleting the consumer and an out-of-band
destruction of it are indistinguishable — both leave a materialized claim with no
copy and no `AffineDone` — so orphan reconciliation records `Discarded` rather
than `Lost`. A `Lost` flag already committed is never reaped and is corrected only
by a `PubRecProven` that a surviving PUBREL still licenses; what cannot always be
recovered is a loss that happened before the session record disappeared and was
never observed by the owner. See "Orphan reconciliation". The inverted
window (recorded, not yet acked) is benign and self-correcting: the copy stays
live, a live copy always keeps its claim (`reapable` requires the copy to be
authoritatively absent), and the redelivered copy is disposed of by the delivery
gate's terminal branch.

**A provisioned path with no membership, and what removes it.** The affine path
is provisioned in `mqttProcessSubs`' FIRST filter loop, before any filter is known
to succeed, so it can outlive the subscription it was built for. The variants are
told apart by their REMOVAL POINT, not by their shape:

- A generation this call **minted**, whose provisioning save went AMBIGUOUS, is
  ELIGIBLE for removal at SETTLEMENT. The settlement makes the attempt's own bytes
  durable, so the record names the path, and nothing in the packet can undo that
  because every save is refused while the session is unresolved. What licenses the
  removal is that the PACKET FAILED and no NEW membership became durable — not that
  the generation is provably empty, which it is not in general. A packet carrying a
  SECOND shared QoS 2 filter re-enters provisioning with the consumer already
  present, skips the save and OPENS the readiness gate on a still-unresolved
  session, so a move can transiently claim and copy under the generation before the
  packet's membership rollback. The reclaim therefore RETAINS the path whenever the
  generation still owns an assignment: a failed packet is not an ended session, and
  `Discarded` means the owning session ended, so a delivery already started to a
  session that is still live is one [MQTT-4.8.2-5] requires it to complete — session
  teardown is the event that may end it. The check is not check-then-act, because
  the unwind fences and drains the path first and a detached generation admits no
  new move. (The packet's own two unwinds still discard on a failed packet; see
  `docs/ROADMAP.md`.) The
  pre-affine RESUME shape is different in kind: the restored record already carried
  shared QoS 2 memberships, restore loaded them before the provisioning attempt,
  and they survive the settlement — so the path is owed to a LIVE subscription and
  must not be removed at all. The provisioning save therefore registers a landed
  continuation (`unwindProvisionedQ2AffineOnLanded`) that runs the ordinary
  three-arm unwind under the resolver's token, and `hasSharedQoS2Sub()` is what
  tells those two apart: eligible, never automatic. The guard is mandatory rather
  than defensive. Only a MINTED generation qualifies at all: a resume that
  re-establishes a path the record already named reaches the same save, and its
  generation may owe assignments to a delivery already started to it. After a crash
  inside that window nothing removes the path at settlement, because there is no
  longer a continuation to run: a later shared QoS 2 SUBSCRIBE REUSES it — making
  it useful again without deleting it or releasing its cost — and session teardown
  is what removes it.
  Its unwind is prepared with `disposeNow` FALSE, so ownership is arbitrated before
  anything irreversible: the cleanup record is CASed first, and only once that write
  is confirmed are the generation's assignments discarded, its delivery subscription
  and MaxAckPending charge released, and its consumer deleted. A remote winner that
  took the session over and preserved the
  generation therefore wins the CAS and keeps its started deliveries, and the
  definite arm restores a path whose claims were never touched. This is the order
  `claimTeardown` already uses, and it is safe to dispose late because
  `materializeQ2AffOnBehalf` terminates a claim whose record no longer names its
  generation. The packet's own two unwinds still dispose first; see
  `docs/CONFORMANCE.md` and `docs/ROADMAP.md`.
- The **claim-cleanup-failure abort** and the path retained after UNSUBSCRIBE of
  the last shared QoS 2 filter are deliberately KEPT: the path may still owe
  outstanding assignments or started deliveries. A later SUBSCRIBE reuses them;
  session teardown is the only thing that removes them.

**A persisted qos-2 shared membership implies an affine generation.** No writer
here can separate them: the path is provisioned in the SUBSCRIBE's first filter
loop, before the membership is persisted, and the record builder writes
`SharedSubs`, `Q2Aff` and `Q2AffGen` as one record. A record that does separate
them predates the affine path, so it is **refused** rather than interpreted —
at CONNECT, in the startup expiry sweep, at a fired expiry timer, and in
`mqttValidateRecordAffinePair`, which the reference walk and teardown adoption
share.

Refusing it is not bookkeeping. `Q2AffGen` is what a contender compares a claim
against to conclude its winner is gone, and an **empty** one mismatches every
claim: read rather than refused, such a record turns a malformed shape into proof
of absence and discards an assignment owed to a delivery already started — the
redistribution [MQTT-4.8.2-5] forbids. `materializeQ2AffOnBehalf` therefore
validates the winner's record **before the comparison**, not inside one of its arms,
because the record is used in both directions: a mismatch discards the assignment,
and a match materializes the copy and **acknowledges the group source**, which is
irreversible and would strand the delivery on a session that can never resume. A
record can match a claim's generation and still be uninterpretable. Its sibling
`discardAbsentWinnerClaim` already validated before the same decision.

The rule is deliberately narrow:
shared QoS 0 and QoS 1 memberships provision no affine path, and a generation with
no consumer config — the shape the `minted` gate is built around — is one the
validator deliberately continues to permit.

It is narrow but not literal, and the difference matters. A persisted shared QoS
byte outside 0..2 is **also refused**, because `processSubs` CLAMPS a filter above
QoS 2 down to 2 while restoring and the resume feeds these values in verbatim: a
record carrying 3 becomes a live shared QoS 2 membership, so a rule matching only
the literal 2 would pass it straight through to the destructive readers the refusal
exists to stop. Every writer stores the value after that clamp has already bounded
it, so no record here can carry one. Whether any writer originates that
second shape is a pre-existing question about the affine design; it is not settled
here, and refusing it would be a new refusal of a shape whose non-existence is
unproven.

The four enforcement points call `mqttValidateRecordAffinePair` **whole** rather than the
membership rule alone, so the three malformed pairings it refuses for the sweep (a
consumer config with no generation, a malformed generation, and a config whose names do
not match its generation) refuse a CONNECT and an expiry too, rather than being resumed
and rewritten. Splitting the predicate is the failure the validator's own comment records
("splitting them once let adoption delete a consumer the reference walk would have refused
to interpret"), and a record uninterpretable to the sweep is not one a resume may rewrite.

Sharing the validator also means the refusal reaches `buildSessionRefs`, and there
the consequence is scoped **by resource class**. Such a record contributes no affine
reference while the qos-2 memberships it carries mean the session may own an affine
consumer and outstanding claims. The consequence is **exactly one pass**, and stating it
more broadly would be false: the reference
walk reports the affine half indeterminate and the caller suppresses
`reconcileOrphanQ2AffClaims` for the whole account, permanently, since nothing rewrites
the record and expiry will not remove it either. It is not a gate over "every affine
resource" — the retired affine **register** arm sits outside it and can still mutate
claims, and affine consumer deletion is gone entirely
([issue #40](https://github.com/nberlee/mqtt-nats-broker/issues/40) course E).
Its identity
and generation are sound, so the inbound, in-flight and PUBREL references it
contributes are complete and **those classes keep being reclaimed**.

That partition is the rule the affine claim inventory already follows, for the
reason stated at its own call site: otherwise one bad record disables every other
class account-wide, forever, on evidence about a different resource class. A record
whose *identity* cannot be established is the stronger case — the inbound and PUBREL
references are derived from the id hash and the generation, so nothing about it is
trustworthy — and that still aborts the pass outright. Both are logged as warnings;
only a record-shaped failure carries the recreate-the-streams guidance, because a
scan that failed on a timeout or a leader change resolves itself. The cost is stated
in `docs/CONFORMANCE.md`.

**Stream prerequisites.** `$MQTT_qos2assign` must be `LimitsPolicy` +
`DiscardOld` + `MaxMsgsPer: 1` — permanent retention is as load-bearing as the
per-subject singleton, because claims are read by direct subject lookup and are
never consumed, so interest or work-queue retention would drop them. `$MQTT_out`
must stay `InterestPolicy`: that is how a discarded session's undelivered copies
disappear with its consumer, and it is why a copy must never be stored before its
consumer exists (a store with no interest returns success and keeps nothing). Both
have validators (`validateQoS2AssignStream`, `validateOutStream`) that **fail
broker startup** rather than update a non-conforming stream in place, and the two
lists differ deliberately: each is derived from what that stream's owner actually
does.

**Scope.** Affinity is a property of the brokers that consult `$MQTT_qos2assign`,
which is every broker serving the account — they all run this tree (see the
Compatibility boundary). It is stated as scope rather than as a rollout condition: a
broker serving the same shared group without consulting the claims would redistribute
a started delivery another broker had claimed, and there is no runtime capability gate
that would stop it. See `docs/CONFORMANCE.md` for this and for the residual that does
remain: a consumer deleted between the copy proof and the source ack ([issue #67](https://github.com/nberlee/mqtt-nats-broker/issues/67)).
Packet-identifier continuity is **not** among them — the in-flight register closed it on
every outbound path.

### On-behalf restoration of a destroyed affine consumer

`$MQTT_out` is interest-retained and `CONSUMER.DELETE` carries no precondition, so a
winner's affine durable can be destroyed out of band while it is away, taking every copy
it held. Nothing else owner-independent RESOLVES such an assignment: the dispatcher
rereads the claim on every redelivery, the sweep skips any claim of a referenced
generation, and `recoverQ2AffClaims` runs only from the owner's own resume. Since MQTT
permits a session that never expires, "the owner comes back" is not a reconciler, and the
group consumer sets no `MaxDeliver`, so the source is re-offered forever while holding a
`MaxAckPending` slot.

A contender taking such a redelivery now restores the durable from the winner's
record and materializes onto it. **Presence and authoritative absence are not two
paths**: the same create-or-update runs either way, differing only in which
`MemoryStorage` it carries.

- **Replayability is whole-struct equality, not a field list.** The canonical
  configuration has a single constructor, `buildQ2AffineConsumerConfig`, and the
  record's `Q2Aff` is accepted only when it `reflect.DeepEqual`s what that
  constructor returns for the same names plus the record's own three variable
  fields (`AckWait`, `MaxAckPending`, `MemoryStorage`). A list cannot close a
  struct a dependency bump can extend, and `MaxDeliver` alone — outside every list
  an earlier design wrote — reopens the stall. This is not defensive padding:
  `mqttValidateRecordAffinePair` permits `Q2AffGen` with a nil `Q2Aff`, and
  `restoreQ2AffineUnwind` produces a real names-only record whose zero values are
  actively wrong (`AckPolicy` zero is `AckNone`, `DeliverPolicy` zero is
  `DeliverAll`). The comparison is against the persisted REQUEST, which is what
  the record holds.
- **The three variable fields are bounded** at the provisionable domain: `AckWait`
  positive, `MaxAckPending` within `1..mqttMaxAckTotalLimit` and within
  `$MQTT_out`'s live `ConsumerLimits.MaxAckPending` when that is positive.
- **`ConsumerLimits.InactiveThreshold` is read BEFORE the create and refused when
  it is nonzero**, with no create attempted. nats-server substitutes the stream's
  limit whenever the request field is zero, and this configuration deliberately
  sends zero — so for an already-present durable a create-or-update would apply
  the substitution and restart the deletion timer, and refusing afterwards would
  refuse a durable the refusal itself had just made reapable. The predicate is
  `!= 0`, not `> 0`: the field is a signed duration, and the server's own limit
  rejection fires only for a positive limit, so a negative one would slip past and
  mutate the durable anyway. The returned-config check stays, because the
  pre-check is not atomic with the create.
- **A storage type is immutable, so the contender adopts rather than imposes.** It
  builds with the actual durable's `MemoryStorage` where one exists and the
  record's where none does, never its own local option — the owner will meet this
  durable later. On a create refused for that exact cause it looks up **once** and
  retries; a second conflict refuses. Where the relookup finds the durable
  **authoritatively gone**, the retry is issued even though it carries the same
  value the refused request did: the obstacle has been removed, so the identical
  request is exactly what now succeeds, and stopping on that equality would defer
  restoration to another redelivery for no reason. One attempt is a bounded
  fail-closed policy, not a proof the conflict cannot recur, and it is safe
  because no copy has been stored and no source acknowledged at that point.
- **An indeterminate lookup is not an absence.** Only `JSConsumerNotFoundErr`
  authorizes the absent branch; a transport error, a `nil` `ConsumerInfo` and a
  non-nil one carrying a `nil` `Config` all refuse with no create attempted.

**Every refusal above is on the CONTENDER's path only, and that asymmetry is
deliberate.** A refusal costs different things on the two paths. On the contender
it is free: nothing is stored, no source is acked, and no client is connected to
notice. On the owner it costs a live connection — a refusal while a saved shared
filter is being restored at CONNECT is silently skipped, because there is no SUBACK
on that path, and the only remedy that removes the silence closes the connection,
publishing the client's Will and, at a zero Session Expiry Interval, deleting the
session. `ensureQ2AffineConsumerSubscription` therefore gains **no** new refusal:
its initial create is unchanged and it performs no lookup and no stream preflight.

It gains exactly one thing, and it can only turn a current failure into a success:
**a post-failure recovery on a storage-type conflict**. `MemoryStorage` is
immutable, and the owner rebuilds its request from the CURRENT local option while
the durable keeps whatever it was made with — so an operator who reloads
`consumer_memory_storage` breaks affine resume for every session whose durable
predates the reload, permanently, with no contender involved. On that exact
flattened cause the owner looks the durable up once and retries with the storage it
actually has. On a failed lookup or a failed retry the caller-visible outcome and
the reported error are unchanged from today; the lookup's own error is never
substituted for the create's.

**Why this path has that defect and its siblings do not** — which is also the
route that would remove the residual below, if it is ever worth taking.
`ensurePubRelConsumerSubscription` verifies before it creates: it looks the
durable up, marks it verified and RETURNS when it is there, and reaches its
current-option create only when the durable is confirmed absent. An absent
durable cannot conflict on an immutable field, so a reload never reaches one. The
per-subscription consumers escape for the SAME reason, not because of their
names: a persisted `sess.cons[sid]` is verified by the resume reconciliation
phase and then adopted IN PLACE at CONNECT, with no create-or-update carrying
current options. Their `nuid`-bearing identities are minted only where there is
no present consumer to conflict with — a genuinely new subscription, or repair
after the old durable was found authoritatively absent — so the `nuid` protects
those cases rather than the reload. The affine path is the
deviant: it issues an unconditional create-or-update, deliberately, because that
create doubles as the verification that a persisted config still describes a
consumer which exists and still looks like this. That is what puts the current
local option in front of an existing durable, and it is the whole origin of the
conflict this recovery absorbs.

It first reads the live stream and **declines to retry at all** while
`ConsumerLimits.InactiveThreshold` is nonzero. The refused create mutated nothing,
because JetStream checks convergence before it applies anything; the retry is
accepted and would therefore have the stream's limit substituted into it, arming a
deletion timer on a durable the failure had left alone. A retry whose response is
then lost would report failure while leaving that durable due to be reaped with the
session's interest-retained copies — an unresumable session turned into a losing
one. Monotonicity is about state as well as about the caller's outcome, and this is
where the two could have diverged.

The read is **not atomic** with the retry, so a limit landing between them still
reaches it. That window is stated in `docs/CONFORMANCE.md` with the three
conditions it needs: consumer create carries no
precondition, so nothing here can fence the update against a concurrent stream
change, and the debris it leaves is the same one an ordinary owner create already
produces under the same mutation.

### What the write audit established, and the gaps it found

*[issue #131](https://github.com/nberlee/mqtt-nats-broker/issues/131)
[issue #37](https://github.com/nberlee/mqtt-nats-broker/issues/37),
[issue #67](https://github.com/nberlee/mqtt-nats-broker/issues/67),
[issue #68](https://github.com/nberlee/mqtt-nats-broker/issues/68),
[issue #69](https://github.com/nberlee/mqtt-nats-broker/issues/69) and
[issue #70](https://github.com/nberlee/mqtt-nats-broker/issues/70) are
authoritative for these mechanisms, arms, directions and remedies. This section
summarises and references them, as the compatibility boundary's precedent prescribes; it
is not a second authority.*

[issue #37](https://github.com/nberlee/mqtt-nats-broker/issues/37) audited every
mutation this protocol makes against `test/depproof/`'s route
inventory. **Every claim write carries its per-subject expectation**, because they are all
funnelled through one CAS helper that emits `JSExpectedLastSubjSeq` unconditionally: the
election is create-only (expectation `0`), every later transition CASes at the sequence its
own attempt loaded, and the reap deletes an exact sequence. Seven of the ten transitions
additionally assert the winner's identity. Of the three that do not, the **two
`SourceAcked` writes** rest on the per-subject CAS alone — a fact about the source MESSAGE
applies to whichever incarnation holds the subject — while **`AffineDone` is
owner-independent but incarnation- and copy-fenced**: it states something about ONE
incarnation's own copy, so it asserts the claim's `Nonce` and requires the record to still
name the copy the delivery carried
([issue #69](https://github.com/nberlee/mqtt-nats-broker/issues/69)).
Owner-independent is therefore not the same as
unfenced, and removing that fence would not be consistent with this audit. The server-side
contract for those writes is **inherited from
[issue #34](https://github.com/nberlee/mqtt-nats-broker/issues/34) rather than
re-proved here**, per "Trusting the backend"; no lineage is carried on this stream and none
is needed, because a create has no base to descend from and a transition that CASes at a
base it read already answers "is this record still mine?" more strongly than a parent
pointer would. Nothing purges this stream, and the startup validators refuse every
configuration that would evict a claim with no writer at all.

**The gaps are on the other side of the protocol — the copies, not the claims.** The one
operation that carries no condition is `CONSUMER.DELETE` on `$MQTT_out`: the API has no
precondition field, so it removes whatever consumer holds that name when it applies, and
because the stream is interest-retained that destroys every copy the consumer still held.
Four defects follow, each resting on a premise of its own:

- **[issue #67](https://github.com/nberlee/mqtt-nats-broker/issues/67): the copy is proven
  before its source is released.** A store onto a deleted consumer succeeds and keeps
  nothing, so every route proves the copy with a presence check and releases the source
  only on `copyPresent ∨ AffineDone ∨ Discarded ∨ Lost ∨ SourceAcked`. Because
  `CONSUMER.DELETE` carries no precondition, the guarantee is conditioned on a fresh but
  **non-atomic** observation. The residual spans the final copy lookup through any
  intervening claim load or CAS retry to the confirmed source ack (no bound narrower than
  that is claimed) and is stated in `docs/CONFORMANCE.md`.
- **[issue #68](https://github.com/nberlee/mqtt-nats-broker/issues/68)**: a live
  generation reference makes the sweep skip every claim of that generation. It does so
  deliberately: it carries no payload, so it could only resolve such a claim by asserting
  a fact it cannot prove. The STALL does not wait for the owner: a group redelivery does
  carry the payload, and restores the winner's consumer on its behalf. Two things remain:
  settled claims of a live generation are not reaped
  (**[issue #69](https://github.com/nberlee/mqtt-nats-broker/issues/69)**'s fence), and a
  `materialized` claim whose copy is gone is owner-dependent, which is why the `Lost`
  narrative in `docs/CONFORMANCE.md` holds only for a session that comes back.
- **[issue #69](https://github.com/nberlee/mqtt-nats-broker/issues/69): no claim is reaped
  under a copy it may still authorize.** The reaper takes its copy-absence reading AFTER
  its own last write (its `SourceAcked` transition) and immediately before the delete, so
  a copy stored during that round trip is seen; a materialization attempt WITHDRAWS the
  exact copy sequence it proved present once it proves no claim of that copy's incarnation
  remains; and the claim carries an INCARNATION, so a replacement election can neither
  adopt a superseded copy nor be written to by a superseded actor. A copy whose claim is
  gone is one the delivery gate can only NAK, forever, holding a `MaxAckPending` slot. A
  PUBREC that leaves the affine side unproven additionally RETIRES its source, so the
  register it retains is read as "past PUBREC" rather than as a live PUBLISH, gated on a
  SUCCESSFUL PUBREC, because a rejected delivery stores no PUBREL and therefore has no
  PUBCOMP at which an unlanded durable mark could be retried. The stated guarantee is
  **re-scoped**, as [issue #67](https://github.com/nberlee/mqtt-nats-broker/issues/67)'s
  was: the withdrawal is a compensation rather than an arbitration (claim and copy are on
  separate streams and JetStream cannot commit to both together), so a copy stranded by an
  attempt that crashed, whose delete was unconfirmed, or whose final claim reading was
  indeterminate is bounded by ordinary teardown, or by the gate disposing it once a later
  incarnation holds the subject, and is otherwise retained. See `docs/CONFORMANCE.md`.
- **[issue #70](https://github.com/nberlee/mqtt-nats-broker/issues/70)**: durable records
  persist identities other streams issue, so recreating a proper subset of the
  broker-owned streams loses accepted messages, delivers an OLD payload for a new message,
  or NAK-loops orphaned copies forever. The seven broker-owned streams are therefore one
  recreation unit (see the Compatibility boundary).

Two consequences on this path are
**[issue #40](https://github.com/nberlee/mqtt-nats-broker/issues/40)'s** rather than ours.
The contender's discard arm firing on an absent winner record rests on
[issue #40](https://github.com/nberlee/mqtt-nats-broker/issues/40)'s own falsified
premise; the different-generation reading is settled on the clean-start route, where
teardown marks every assignment of the retiring generation `Discarded` before deleting its
consumer. And the orphan sweep deletes no affine consumer
([issue #40](https://github.com/nberlee/mqtt-nats-broker/issues/40) course E): every
positive authorization for that delete was sought and refused, so the route is gone rather
than guarded, and the accepted price is the correlated leak in `docs/CONFORMANCE.md`.


## UNSUBSCRIBE drain

A drain has **three entry points**: UNSUBSCRIBE, a QoS 1/2 → QoS 0 re-SUBSCRIBE, and a
CONNECT restore (see "A CONNECT restore is the third entry point"); the section is named
for the UNSUBSCRIBE one, which every cross-reference cites.

[MQTT-3.10.4-3] requires the server to complete the delivery of any QoS 1/2
message it has already **started** sending, even after the client unsubscribes.
Since `$MQTT_msgs` is interest-retained, deleting the durable deletes the messages it
still holds, so tearing the plain consumer down at UNSUBSCRIBE would lose the started
PUBLISH.

**A QoS 1/2 → QoS 0 re-SUBSCRIBE owes the same completion**, under a different rule.
[MQTT-3.8.4-3] requires a SUBSCRIBE on an identical topic filter to *replace* the
existing subscription, and [MQTT-3.8.4-4] forbids interrupting the flow of
publications — so the broker may neither refuse the packet nor wait for the exchange,
and the started PUBLISH must still complete, including a QoS 2 one already past
PUBREC. That path converts the consumer into a drain, and the QoS 0 filter is served
by the raw subscription. The two packet entry points differ only in *when* the
conversion happens; see "Where each entry point converts" below.

A **drain** is what that teardown becomes when started deliveries remain
(`internal/mqtt/unsub_drain.go`). The durable and its delivery subscription
survive; already-started deliveries keep being redelivered and completed; fresh
messages on the filter are discarded. The drain is a field on the session record
(`Drains`), so it survives disconnect, restart and failover, and it lives until
every started delivery completes or the session ends. It is deliberately kept
**out** of the record's `Cons` map, because in this tree `Cons` restores straight
into `sess.cons`, and single ownership (I7 below) requires a drained consumer to live
in exactly one place. Drains restore through their own path instead, and a
re-SUBSCRIBE reclaims one by adopting it explicitly.

The invariants, in the order they matter:

- **Persist before ack.** A delivery of a claimed sequence is acked only after a
  *confirmed* save in which the drain no longer claims it. One helper owns every
  such ack; a refused fence or failed save acks nothing and the message is simply
  redelivered.
- **The commit points.** QoS 1 has one phase. For QoS 2 the durable **PUBREL
  intent** — written *before* the PUBREL is stored — commits the exit from the
  PUBLISH phase, and only a **confirmed** PUBREL (stored *and* in delivery)
  authorizes removing and acking the source claim. The phase is three-valued, not
  a boolean, because "a PUBREL exists" and "the store outcome is unknown" must not
  authorize the same actions.
- **Only transmitted deliveries drain.** A message withheld by the in-flight cap
  was never sent, so it is discarded rather than enrolled.
- **Single ownership.** From the moment it is staged, a drained consumer lives
  exclusively in `sess.drains` and its `cons[sid]` entry is gone, so nothing can reach
  it through `cons` and create a second durable on the same filter. A re-SUBSCRIBE
  therefore **adopts** the drain explicitly. For a QoS 0 downgrade the *staging moment*
  is the packet's final-update boundary rather than the filter's own staging, and the
  invariant that keeps the two mechanisms apart there is **temporal**: the downgrade
  holds its `cons` entry for the whole filter loop, the conversion runs after the last
  occurrence, and no revocation can follow it.
- **A live SUBSCRIBE adopts only what can deliver.** A resume can leave a drain with
  no delivery subscription — the blanket QoS 2 withholding when PUBREL setup fails,
  and a restore whose own `processQOS12Sub` failed. Adoption would then move that
  durable into `cons`, and `processJSConsumer`'s existing-consumer arm reads the entry
  as proof a subscription exists: the filter is SUBACKed **successfully** and delivers
  nothing for the rest of the connection. So a live SUBSCRIBE **reclaims** such a drain
  first — installing its delivery subscription and adopting it in one `sess.mu`
  section — or fails the filter with `0x80`. Four things about how:
  - It installs with the **SUBSCRIBE's own** terms, not the drain's. The
    existing-consumer arm's metadata refresh runs after that lock is released, so
    installing the drain's terms leaves a window in which the callback selects with
    them — a drain with No Local set, against a backlog the install just made
    available, acks away a message the client is owed.
  - It **adopts inside the same critical section**, so nothing observes the durable as
    neither a drain nor a consumer.
  - It does **not** register `drainByDur` first, as `restoreDrains` does. That
    registration is right where the drain stays a drain; here it is never observable
    before the adoption removes it, and a mechanism whose presence and absence are
    indistinguishable is one too many.
  - It decides "already delivering" from the **subscription**, never from the reverse
    index. `restoreDrainLocked` registers `drainByDur` when the record is restored,
    before any subscription exists, and the blanket withholding leaves that entry in
    place while installing nothing — so an index-keyed test reads a withheld drain as
    healthy and repairs nothing. The index says a drain is known; only the
    subscription says it can deliver.

  The reclaim is recorded into the packet's restore snapshot, because it is a state a
  rollback must **restore** rather than undo: the drain was entitled to its delivery
  subscription and the resume failed to install one. That is also what keeps
  `rollbackSubscribePacket` unchanged — its adopted-drain exclusion asks whether the
  durable was a drain's before the packet, and after the reclaim the honest answer is
  yes.

  What the reclaim does **not** establish is stated in `docs/CONFORMANCE.md`. The
  **CONNECT restore** route, on a sid a QoS 0 re-SUBSCRIBE already gave a key, has a
  boundary of its own (see "A CONNECT restore is the third entry point"). An
  already-started QoS 2 exchange reclaimed by a QoS 1 re-SUBSCRIBE keeps its QoS (an
  exchange's QoS is carried, not recomputed), and a filter failing *after* adopting does
  not strand the durable (see "An adopted durable is named continuously" below).

### An adopted durable is named continuously (I8)

**The invariant.** *While a durable that was a drain's is held under a sid whose membership
key is absent, every record written names it — in `Cons` where the membership survives, in
`Drains` where it does not.*

It needs no crash and no failure to matter. Between `adoptDrainLocked` and the packet's
final `sess.update` the sid has a consumer and no membership, and the record builder drops
a `cons` entry whose membership key is absent — so without it the record would name the
durable **nowhere**. A later shared filter's early persist inside that window is enough to
write such a record. `sweepOrphanedConsumers` no longer deletes on that absence alone: a
`$MQTT_msgs` consumer no record or resident session references is deleted only when its
name's ownership record is RETIRED, and a LIVE or missing one is withheld (see "The
source consumer's lifecycle: ending release, disposal and retirement (#107 7c-lc)").

The scope of the claim is exact: what is closed is *this omission-induced sweep race*, by
preserving a reference the sweep's own contract already reads. That is **preservation of a
reference, not distributed ownership arbitration**, and it is not a general claim that
concurrent deletion is harmless. Switching a durable between `Cons` and `Drains` inside one
continuously referenced record needs no agreement with the sweep.

- **The adoption retains the drain object** in `sess.adoptedDrains`, keyed by sid. It still
  leaves `drains` and `drainByDur`, so **nothing on the delivery path changes**: the callback
  finds no drain for that durable and the consumer behaves as the ordinary consumer the
  client subscribed to. The map is read by the record builder and by settlement, never by
  delivery.
- **The builder names it where it drops the `cons` entry**, on the **exact consumer
  identity** — a retention whose `cc` is no longer what `cons[sid]` holds describes a
  consumer that has been replaced or deleted. The predicate is **current state, never packet
   history**, which is what makes duplicate occurrences of one filter, the QoS 0
   exclusion and
  fork repair's adoption resolve with no special case.
- **A QoS 0 membership needs nothing.** Its `subs` key survives, so the `cons` entry is
  retained and the durable is already named — two references to one fact would be one too
  many.
- **Release is by SETTLEMENT, never by a cleanup pass.** A retention is released only
  where a
  confirmed outcome accounts for it: the sid gained ordinary membership, responsibility moved
  to an active drain, or the consumer's deletion or replacement is committed. A changed
  pointer alone is **not** evidence that disposal was authorized, and staging legitimately
  removes `cons[sid]` for a while — releasing there is what would let a definite UNSUBSCRIBE
  failure restore the consumer and the membership with the retention already gone. The last
  step is incarnation disposal: a completed `clear()` drops them, an aborted one does not.

#### Omission is owned by the retirement transition

`Drains` omission is authorized by one thing: an owned retirement transition has
**marked** that exact object.

I3 holds: the save that omits the entry is the save the retirement rides on, so the
durable is unreferenced **before** it is deleted. Omission is never read
off the claim count: that would let *any* writer un-name a durable whose obligations were
not yet established, and let an omission land while an unresolved reservation could still
belong to it, which a sibling sweep then acts on.

- **The mark goes on before an EXISTING owned save**, wherever one exists — ordinary
  finalization's claim-clearing save, recovery's pruning save, the PUBREL barrier's
  completion — so one save both clears the last claim and omits the entry, and
  `finishDrainIfEmpty` issues **no save at all**. Adding a second, later save instead would
  destroy a property this tree has: a failed *claim-removal* save keeps the claim and its
  redelivery retry, whereas a save after the source is already acked has no fallback, and
  nothing else revisits the drain for the life of the connection.
- **Marking is gated on retirement ELIGIBILITY, not on emptiness.** The known claim set
  emptying is not the same as nothing being owed. The gate discounts **this attempt's own
  removals** — the transition has already set `unclaimUnconfirmed` on the claim it is
  removing, which the plain predicate rejects, so asking it would never open the gate — and
  keeps every other guard.
- **An already-empty, still-referenced drain gets its own transaction**, because it has no
  claim-clearing save to ride on: a definite failure clears the mark and leaves the reference
  to the next resume; an ambiguous one **keeps** the mark and defers the delete to the landed
  continuation; only a confirmed removal deletes.
- **While marked, the sid refuses through the shared hold.** In the ambiguous window the
  omission may already be durable, so reusing the durable would leave a live consumer no
  record names. The property is that the old durable is never **reused** — deliberately not
  that the record still names it, since after an ambiguous omission it may not.

### A restored drain's claim set is a floor

A persisted `Started` set records what was owed **when it was written**. Absence from it is
not evidence that a delivery never started, and treating it as if it were is a loss with an
identifier leak attached.

After an adoption the consumer is ordinary, so a delivery it starts is tracked by the
ordinary in-flight machinery and nothing adds it to the retained drain's claims. On the next
resume the restored drain does not claim that sequence: the callback's unclaimed arm
acks the
**source** away on an interest-retained stream, while the recovered register is installed
holding its identifier with **no future delivery that could ever discharge it** — released
only by the client's terminal ack, which can never come, or by session destruction.

What licenses adding a claim is
[issue #76](https://github.com/nberlee/mqtt-nats-broker/issues/76)'s durable
discriminator, not an inference. A
possibly-attempted entry may have reached the client, so the delivery is owed; a
proven-unsent one demonstrably was not, and claiming it would make the drain redeliver,
as a
started delivery, a payload the client has never seen. That is the same three-way
classification UNSUBSCRIBE staging applies, and it has **one home**:

- **enrol** — transmitted, or possibly attempted;
- **cancel** — allocated with its register store still in flight, so nothing was transmitted;
- **withdraw** — confirmed and provably never transmitted.

**Eligibility is the caller's, not the classifier's.** No single pending entry can carry the
phase: a recovered PUBREL reserves its **source** under the same `cpending` map while
`pendingPublish` holds nothing for that identifier, and a recovered PUBREL entry may
carry a
nonzero QoS. So each caller first sorts a mapping into a positively identified non-PUBLISH
obligation, which restricts nothing and whose own machinery owns its completion, or an
unresolved one, which fails closed.

**Recovery only READS the classification**; staging and rollback also perform its side
effects. That asymmetry is deliberate — recovery is reconstructing obligations, while the
other two change live delivery ownership.

The floor is keyed on the **installed source mapping**, never on the register scan: a
possibly-attempted register over a *finished* source is deliberately retained with no
mapping, because the payload can never be re-offered while the receiver may still hold the
identifier, and enrolling it would manufacture a claim for a delivery that can never happen.
Walking `cpending` is what keeps those out without a second exclusion rule to keep in step.

It runs at the end of register recovery's apply phase — before any destructive drain
reconciliation, and before any drain can deliver, since a record-restored drain has no
delivery subscription until `restoreDrains` installs one.

#### A SUBSCRIBE rollback completes the same transition

`rollbackSubscribePacket` restores both drain maps from a shallow snapshot, so the
reactivated object is the **pre-adoption** drain and claims nothing started since. Enrolling
is not enough on its own: a callback parked in its register write (the admission ladder
`runInflightAdmission`, behind both `admitInflightPublish` and the affine `storeInflightRegister`)
confirms against the
pending **entry's** identity, not against drain membership, so an allocation merely *skipped*
would confirm and transmit a sequence the reactivated drain does not claim. The cancel half
therefore untracks the entry as well as recording its verdict.

A reactivated drain is not *staged*, so `commitDrains` would never collect its withdrawals
and the rollback's own cancellation list is built from the packet's newly created consumers,
which excludes the adopted ones. Its withdrawn pairs are carried explicitly instead, and
settled on the rollback save's classified outcome: deleted on a confirmed one, kept on a
definite failure because nothing durably says the withdrawal happened, and deferred to the
landed continuation on an ambiguous one.

### Uncertainty is attributed per source

Two readers act on a claim's **absence**, and both are destructive if the view is
incomplete: the delivery callback's unclaimed arm, which acks an interest-retained message
away, and retirement eligibility, which deletes a consumer. They decline while a restriction
covers what they are about.

Everything with **positive per-exchange evidence** is never restricted, whatever else is
uncertain — a recovered PUBREL's own completion, a confirmed PUBREL transition, a client's
terminal acknowledgement, an authorized expiry or packet-size discard, and recovery's
pruning of a claim whose consumer ack floor has advanced or whose message is confirmed
absent. Withholding those blocks progress for no safety gained: an exchange recovery has
fully classified must be allowed to finish.

The restriction itself is **derived, never latched on the drain**:

- an unresolved reservation whose source identity survives — an opaque recovered register
  keeps its durable and sequence even though its `cpending` mapping is gone — restricts
  **its own source**, and retirement aggregates those by durable;
- a **failed or incomplete reconstruction**, or a reservation with no source identity to
  attribute, restricts the **session**.

Missing `cpending` is **not** the discriminator, and one durable's opacity says nothing about
another durable or about a different sequence on its own.

#### The apply-completion provenance

Telling those two rows apart needs a fact `piSpaceIncomplete` cannot carry, because it
is set
in both histories: whether the latest recovery attempt **applied** at all. An enumeration
failure returns before the apply phase and exhausted reclassification never reaches it, so
`inflightApplyCompletedWalk` is stamped only at that boundary — and **unconditionally there,
including when opacity remains**.

Equality with `inflightWalks` means one of exactly two things, and both authorize per-source
attribution: the incarnation's initial baseline, or a completed latest apply. Inequality
means an unknown population may have been missed entirely, so an apparently attributable
reservation proves nothing about the rest.

It is **incarnation-scoped**, and `setIncarnationLocked` rebases it. `clear()` preserves the
walk counter while discarding the pending maps and re-minting the generation, and the fresh
session does not run recovery at all — so without the rebase a failed predecessor's mismatch
would impose its session-wide restriction on an incarnation that never ran a walk, and a new
attributable reservation, which sets `piSpaceIncomplete` without advancing either counter,
would be misread as that same failure. The walk counter is deliberately **not** reset: the
opaque reservations' own walk stamp reads it. An aborted clear never reaches the
re-mint, and
an ordinary resident reconnect never calls it, so both correctly preserve the existing
provenance.

### Staging has a third disposition

`stageDrain` reports "staged" or "nothing owed", and its callers destroy the consumer on the
second. That is only sound when the emptiness is a **fact**: an opaque recovered reservation
loses its `cpending` mapping while keeping its source identity, so an empty mapping set can
equally mean *an obligation exists and recovery could not place it*.

So there is a third answer — **no demonstrated claim, completeness unknown** — and its
disposition adds no mechanism. It installs an **empty** drain through the ordinary
construction, hold check and map installation: the builder already names an empty drain, so
the durable stays referenced and no sibling sweep can take it, and the restriction that made
this path fire already declines to ack its unclaimed sources or retire it. The next resume,
with the identifier space reconstructed, enrols the real claims or retires the drain through
its owned transition. It is reported as staged, which is what stops the destructive teardown,
and the membership removal persists alongside it in one record (I4).

Where the stream forbids draining at all, the existing immediate teardown stands and
says so.

### Where each entry point converts

UNSUBSCRIBE stages its drains **before** its record write and commits them after: the
membership removal and the drain that replaces it are one record (I4).

A QoS 0 downgrade cannot do that, and the reason is the shape of a SUBSCRIBE packet.
`sess.subs` is mutated only inside `update`, which for a SUBSCRIBE runs at the **final**
save — so a downgrade that moved `cons[sid]` into `drains[sid]` at its filter's own
staging would leave any mid-packet write (a later shared filter's early membership
persist) describing a positive-QoS membership with no consumer and a drain, a shape that
does not otherwise exist. Resume reconciliation collects every positive-QoS membership
and mints a fresh durable for one whose `cons` entry is absent, so restarting from such a
record would put a **second** durable on the filter alongside the restored drain.

So the conversion runs at the **final-update boundary**, inside the same `sess.mu`
section that applies the membership and before the save that carries both. Four things
about it, and each is load-bearing:

- **The not-yet-transmitted allocations are cancelled at the filter's staging**, not at
  the conversion. The delivery barrier does not stop a callback that is already past it:
  the send gate tests the pending entry's registration state and never `sub.mqtt.closed`,
  so an allocation whose register store is still in flight would otherwise confirm and
  transmit under a membership the packet has removed.
- **The transmitted registers are NOT voided** for a consumer that will convert. A void
  says "never transmitted", and those exchanges are the ones being preserved — any save
  in the packet would make the lie durable, and unvoiding afterwards cannot retract what
  a save already stored. Where the conversion is refused instead, the void runs at the
  boundary so its verdicts ride the same record.
- **The durable's live withheld markers are transferred around `stageDrain`.** It owns
  `sess.deferred` for its durable: it drops every entry and re-installs only the
  cancellations it discovered itself, so a marker whose sequence the earlier cancellation
  already removed — and a marker for a delivery withheld at the in-flight **cap**, which
  never had a registration at all — would be destroyed. A marker is what lets a freed slot
  NAK that delivery forward instead of leaving it to AckWait (DUP is the exchange's
  transmitted bit, not the marker's), and every live marker names an unmapped source, so
  none of them stands beside a sequence the drain enrols. The boundary snapshots the
  durable's live set before the call and re-installs it after, merging it into the
  drain's own set so a commit retires it and a rollback keeps it. The **live map** is
  the source, never a packet descriptor's history: history is neither complete nor
  attributable to the occurrence that converts, and a marker already consumed is absent
  from the live map and so cannot be wrongly resurrected.
- **A definite save failure un-converts before the rollback enumerates.** The rollback
  discovers the consumers the packet created by walking `sess.cons`, so a converted one
  has left that map; putting it back first is what lets the existing classification see
  it as pre-packet, as packet-created, or as an adopted drain and act correctly for each.

The confirmation is one operation, reached inline or from the resolver: it commits the
drains, reopens the delivery the staging closed — the delivery callback tests
`sub.mqtt.closed` *before* it looks for a drain, so a drain whose subscription stays
closed can never retransmit. These consumers carry no per-consumer inactivity timer
([issue #107](https://github.com/nberlee/mqtt-nats-broker/issues/107)). An ambiguous
write keeps the drain **staged** and its barrier **closed** until those exact bytes are
proven durable, with the operation registered as a landed continuation; a forked verdict
discards it, because a continuation's premise is that its write landed. A **detached**
client at that point reopens nothing and is normal, not an anomaly: an ambiguous write can
stay unresolved while its connection closes, and the surviving drain takes its source
interest from the ordinary resume instead.

**A downgrade that is NOT converted gives up its `cons` entry at the same boundary**, and
for the same reason the conversion is there: the membership and the consumer reference are
one fact, so the record that carries `Subs` at QoS 0 must not still name a durable the same
packet is about to delete. `releaseDowngradedConsumersLocked` runs one step after the
conversion, over the same descriptors, and it deliberately does **not** require
`dd.convert` — a stream inactivity limit stops a descriptor from ever being offered to the
conversion, and that is precisely the route that must be released. It skips a converted,
revoked or replaced descriptor, and a membership that is **absent** rather than zero, which
is UNSUBSCRIBE's path. `dd.cc` already carries the config the teardown needs, so nothing
is re-homed and no third map exists.

Three things make it safe, and each is the counterpart of a conversion rule:

- **A mid-packet write still carries the pre-packet pair.** `sess.subs` moves only inside
  `update`, so a save issued before the final one sees the positive QoS *and* the consumer,
  which is the honest state until the membership changes.
- **The `inLock` hook reports the release**, so the record is written even when the
  membership did not change — a QoS 0 re-SUBSCRIBE over a filter already at QoS 0 that still
  holds a `cons` entry changes nothing else, and without this the entry would leave memory
  while the record kept naming it.
- **A definite save failure un-releases before the rollback enumerates.** The rollback
  restores `sess.cons` wholesale from the pre-packet snapshot, which covers every entry that
  predates the packet; what it cannot recover is a consumer this packet **created** and then
  downgraded, because it finds those by walking `sess.cons`. The un-release fills only an
  absent sid, since recording that we removed an entry does not prove nothing was installed
  there since.

**A released durable's `MaxAckPending` charge comes back at the resolution**, on the one arm
where nothing else gives it: an ambiguous save that proves landed runs a refund-only
continuation for every durable the boundary released. The teardown is what normally refunds,
and that arm never reaches it; the retirement that eventually deletes the durable
(below) is not this packet's and refunds nothing. Refund and nothing else — no `Cons`
entry returns, because re-persisting one under the QoS 0 membership is the defect this
boundary prevents, and the delete stays the retirement owner's because it needs a disposal
decision, a JetStream round trip and a classified result while the refund is memory-only
and idempotent. The charge is honest to give back: the delivery subscription stayed closed
on that arm, so the orphaned durable holds no in-flight budget the client could spend.

**What this gives up is stated in `docs/CONFORMANCE.md`, not claimed away.** Between the
confirmed save and the teardown the durable is named by neither the record nor `sess.cons`,
but its name still stands LIVE: nothing has decided its end. No orphan sweep — on this
broker or on a peer, whose sparing pass cannot see another broker's residents — deletes a
durable whose name is not RETIRED, so the window is withheld rather than raced. The pending
teardown records the disposal decision and the retirement owner retires the name and
deletes the durable; a delayed CREATE after that is a RETIRED-name orphan the sweep reaps.
The safety criterion is a descriptor's **current disposition, not its ancestry** — an
adopted durable downgraded again later reaches the release like any other — and a
*drained* or *adopted* durable must stay NAMED, because a consumer nothing names is what a
later tenure's settlement decides to retire, and its started exchanges would go with it.
That is what keeps `Drains` in the record and why the builder's `Cons` predicate is
membership **presence** rather than positive QoS. A positive-QoS predicate would omit a
durable an adoption has just moved into `cons` while the membership is still at the
pre-packet QoS 0, leaving it named nowhere with a started exchange inside it.

On the ambiguous-landed arm no teardown runs, so nothing decides the consumer's end and its
name stays LIVE: no sweep reaps it. Convergence is the session's **next accepted tenure**,
on any broker (`outbound_tenure_settle.go`): its settlement decides a source consumer
provisioned under a tenure that no longer serves and named by nothing the serving tenure
holds, and the retirement owner retires it. That is demonstrated as far as a broker that is
gone: the cross-broker fixtures stop the owning broker, await its shutdown lifecycle to
completion, and resume on the peer. A session that never resumes keeps the durable until
its end discards the generation. The owner's own shutdown does not delete the durable
either, and the reason is narrow rather than flattering — its drain walks live *clients*
(`drainClients`), and the periodic passes over `as.sessions` stop with `quitCh`, so an
**unbound** session's consumers are reached by nothing in that lifecycle. The assertion
is a regression barrier over that fact, not evidence about the release. An abrupt
process death is not constructible in the harness and nothing is claimed for it.

Recovery is positive, never an inference from absence. Because the phase is
memory-only, a restart would otherwise establish source interest and resend the
payload of an exchange already past PUBREC — before the correlated PUBREL callback
ever ran. So a barrier runs **before any source interest exists**: it reads the
persisted intent, indexes the PUBREL records still on the session's subject (they
are unacked, hence incomplete), and resolves each claim. Intent with a record →
confirmed. Intent without one → recreate it under the *original* identifier,
having first verified the PUBREL durable exists and then checking **presence at
the returned sequence** rather than trusting the store response. A missing record
can never mean "already completed", because the callback removes claim and intent
before forwarding. No intent → the client provably never PUBREC'd durably, so the
payload is redelivered with DUP and the exchange completes. Any failure withholds
that drain's source interest for the connection rather than denying the CONNECT.

A stored PUBREL names its source (`Nmqtt-Q2SrcDur` / `Nmqtt-Q2SrcSeq`), which is
what links it back after a restart — `cpending` is memory-only. A **drained**
PUBREL additionally carries a deduplication identity scoped by an attempt counter,
so a superseded broker's late store collapses into it; the ordinary path
deliberately carries none, because there the only legitimate re-store is the
post-restart one after a redelivery, and a surviving dedupe entry would silently
swallow it.

### A CONNECT restore is the third entry point

A session record can carry `Subs[f]` at **QoS 0** while `Cons[f]` still names a durable
holding unacknowledged QoS 1/2 exchanges — the pair a failed drain adoption leaves behind.
Resume reconciliation collects **positive-QoS** memberships only, so such an entry is never
verified and no phase-owned delivery subscription is installed for it; deleting the
durable **inline** at `processJSConsumer`'s existing-consumer arm would take its started
deliveries with it on an interest-retained stream. Neither of the other
two entry points reaches this: UNSUBSCRIBE and the QoS 0 downgrade both run inside a
SUBSCRIBE-shaped packet, and the restore has no packet transaction, no membership change and
no final update to convert at.

So the restore has a boundary of its own, `settleRestoredDowngrades`, and three things about
it are load-bearing:

- **The deferral is in `processJSConsumer` for both paths.** Its QoS 0 arm does not
  branch on `fromSubProto`; it returns the descriptor and deletes nothing, because there
  is no point inside that function at which the conversion could be made durable first.
  `processSubs`' staging call is path-independent, so the restore inherits the
  whole descriptor machinery — the delivery barrier, the cancellations, the per-packet
  `drainingAllowed` check and the per-filter cancellation — rather than growing a parallel
  one.
- **The save exists solely to move the durable from `Cons` to `Drains`.** The record already
  says QoS 0, so `updateWithDetailConverting` is called with no filters and the `inLock`
  hook's return is the only thing that decides whether anything is written. It writes
  whenever any descriptor reached the boundary: a *destructive* one still needs the record
  to stop naming a durable the restore is about to delete.
- **The conversion is atomic under `sess.mu`, and the record transaction spans the rest.**
  The hook moves the entry between the maps in one critical section, so no reader sees the
  durable in neither; `sess.mu` is then released before the save, but the accept
  transaction is still held, so no other local writer can serialize the session. The
  staging step before it leaves `cons[sid]` in place, so anything serialized there names the
  durable in `Cons`. That continuity is the whole protection against a peer's orphan sweep,
  which spares only sessions resident on the sweeping broker and keys eligibility on the
  consumer's creation time.

The three save outcomes mirror the live path's, with one difference: the confirmed arm does
**not** reopen a delivery, because this path closed none. `restoreDrains` installs the
converted drain's source interest later, after the accept transaction is released, treating
it exactly as it treats a record-restored drain. An ambiguous save keeps the drains
**staged** and registers the completion as a landed continuation — which matters more here
than on the live path, because a refused CONNECT does **not** evict a persistent
session, so the resolver may settle the attempt on the very object that stays resident.

**A conversion already proven durable is never rolled back by a later step's failure.** The
restore can still refuse after this boundary — a cleanup write's CAS rejection, the shared
ownership arbitration, the requested-lifetime save, the CONNACK write, the 3.1.1 forced
leave — and none of them undoes it, because the conversion is a fact about the record rather
than about this connection and the client's exchanges are owed either way. What this does
*not* claim is that the exchange therefore always completes later: a foreign or forked
disposal, ordinary expiry, a granted zero lifetime or a legitimate sibling teardown are all
subsequent authoritative transitions, and none is compensated for here.

The restore also **reads** its own `recordCASRejected`. A rejection says this broker may
no longer speak for the record — not that a successor exists, which neither `10071` nor
`10164` establishes alone — so the disposition is to refuse the resume, not to dispose of
anything.

#### A drain whose membership is QoS 0 still has to retransmit

The converted drain keeps `d.qos == 0`, which is the honest value: it has no subscription,
because its membership is QoS 0. Nothing is derived and nothing invented — a drain-wide
maximum would apply one exchange's QoS to another, and persisting it leaves a value no later
resume revisits. Three per-exchange rules replace it.

- **The first-transmission gate does not apply to a claimed drained sequence.**
  `min(published, granted)` decides whether *this* callback owns a first delivery at
  all; a claimed sequence completes one already on the wire, which [MQTT-3.10.4-3] owes.
  The wire QoS comes from the entry in the send section, as it does for every other
  retransmission.
- **No exchange QoS, no retransmission — refused before allocation.** Where a claimed
  sequence on such a drain has no identity-matched pending entry carrying a nonzero QoS,
  the callback withholds without acknowledging, releasing or unclaiming anything. The send
  section's existing zero-QoS arm would refuse it anyway; refusing earlier costs no packet
  identifier and stores no QoS-0 register. It is confined to `qos == 0`: a positive-QoS
  drain reaching the same state has its own grant to register at, and withholding there
  would strand a claim nothing can rebuild.
- **No Local does not suppress a claimed drained sequence.** That arm *acknowledges the
  source*, so applying a grant the exchange did not start under destroys the message and
  leaves the claim standing. Two grants can differ: a converted drain has no original value,
  and a live re-SUBSCRIBE can turn the option on before a later UNSUBSCRIBE stages a drain
  over exchanges started without it.

Missing evidence is deliberately **not** read as proof that the exchange completed. Two
states produce it with no client acknowledgement at all — the window in which PUBREC has
removed the PUBLISH entry but not yet recorded the drain intent, and a marker-opaque
reservation recovery installed without a `cpending` mapping — so settling there would
destroy an unfinished exchange. The retention this leaves is stated in `docs/CONFORMANCE.md`
and has no automatic repair.

**A drain's `subject` is its durable's filter subject, not its delivery inbox.** All three
stagers derive it from `cc.FilterSubject`, never from `sub.subject`, which for a QoS 1/2
delivery subscription is the `$MQTT.sub.<nuid>` inbox: `isMQTTReservedSubscription`
computed over an inbox would lose a resumed drain of a `#`, `*` or `*.>` filter its
reserved marking ([MQTT-4.7.2-1]). The restore's conversion has no subscription to copy
from at all.

### Retirement and disposal

Retirement is what ends a drain once it claims nothing, and it is deliberately two
halves: a critical section that issues nothing, and a request that is *classified*
rather than assumed.

**One critical section, and the delivery barrier goes on WITH the map drop.** Under a
single `sess.mu` hold, `retireDrainLocked` proves the drain still owns its sid, marks
the object retired, sets `sub.mqtt.closed` on its delivery subscription, and drops
both drain maps. The ordering is the repair, not decoration: a delivery callback
dispatched before retirement re-checks `closed` and only *then* looks its drain up,
both under one acquisition of that same lock, so no interleaving can observe
`closed == false` together with an absent drain. Unsubscribing alone does not reach
such a callback — it removes the subscription from `c.subs` while the `*subscription`
the callback already holds stays valid — which is why the deferred consumer delete
and the shared-group teardown both set that flag *in addition to* unsubscribing.
Without the barrier the callback falls through to ordinary PUBLISH processing and
retransmits a past-PUBREC source under a fresh packet identifier.

**A terminal per-object flag, at the insertion boundaries.** `retired` is never
cleared: clearing it once a delete looked slow is the design in which a late delete
destroys a consumer that has come back into service. Three routes could otherwise
hand the same `*mqttDrain` back to the session, and each consults the flag under
`sess.mu`: the SUBSCRIBE rollback (which restores from a **shallow** snapshot, so a
flag set after the snapshot is visible through it — the property a post-hoc ownership
check cannot have, because the resurrection arrives through a snapshot taken
*earlier*), the resume's per-item restore, and the two-map re-insertion helper. The
rollback restores **each map's own entries** and does not
derive one from the other: the two legitimately disagree, because a failed
delivery-subscription restore deletes the reverse entry while the sid mapping
survives, and that absence is a deliberate rollback rather than a gap to fill.
Adoption and the delivery reclaim need no guard — both read `sess.drains[sid]`, which
retirement empties under the same lock — and a fresh SUBSCRIBE mints a new nuid
durable, so it can never name a retired one.

**A disposal decision, not a delete
([issue #107](https://github.com/nberlee/mqtt-nats-broker/issues/107) 7c-lc).**
The drain is out of both maps, out
of the record and terminally retired, and its confirmed omission is the decision that its
consumer is ended. It does not delete the consumer: an obligation it no longer claims
may still hold it, and the drain hands the decision to the session's retirement owner
(see "The source consumer's lifecycle" in the outbound obligation authority chapter),
which retires the name and performs the classified delete once nothing holds it. The
decision is recorded under the entitlement of the connection whose transaction set the
removal mark, carried on the drain beside the mark; a decision with no accepted
entitlement is not recorded and the consumer is left for recovery, never deleted raw. A
crash anywhere after the omission leaves an unreferenced durable whose resource the
recovery executor retires once its generation is discarded (7d), and which a still-serving
generation's next accepted tenure decides `tenure-superseded` (7f) — the plain orphan sweep
does not delete a consumer on the strength of no record naming it.

**Where the hand-off runs.** The hand-off issues no request, but the retained
continuations, which run under the uncertain-write resolver's open transaction, still
queue it, carrying `{durable, entitlement}`, so the order of decisions and the release
boundary stay what they were. The queue is **detached
inside** `endRecordTxLocked`'s critical section and executed after the unlock, on the
releasing goroutine — detaching after the unlock would let one releaser issue a later
transaction's work and strand its own. It runs after the void-verdict handoff, so a
persistence attempt a stager is already owed is not delayed by a timeout per queued
drain. A refused release — a stale token, whose epoch or transaction id no longer
names the open transaction — returns before the detach, so the batch is carried to the
next successful release rather than dropped, and `clear()` discards it with the rest of
the generation's state.

**The charge follows the proof.** A drain removed by reconciliation's consumer-absent
arm never reaches retirement, so its local consumer charge is refunded when the
save is *proven landed* — in the immediate arm and in the retained continuation
alike, through one helper. Not at the drop: a definitely failed save restores the
object still charged, so there would be nothing to re-charge.

**What the guarantee covers.** Once retirement has run, this drain **object** can
never again deliver to this session and can never be handed back to it, for the
lifetime of this **resident session object**. Not "one incarnation": a record restore
builds a new session object while preserving the generation, so a fork sibling's
record that still names the drain can rebuild it on a fresh object, which no
per-object flag reaches. `docs/CONFORMANCE.md` states that residual.


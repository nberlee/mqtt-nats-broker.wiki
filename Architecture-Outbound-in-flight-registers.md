## Outbound in-flight registers

[MQTT-4.4.0-1] requires both sides to re-send unacknowledged PUBLISH *and* PUBREL
packets under their **original** identifiers, for QoS 1 as much as QoS 2, and across a
broker restart, a failover or a resume on another broker as much as a same-process
reconnect. `pendingPublish`, `pendingPubRel`, `cpending` and the packet-identifier
allocator are memory-only; without a durable fact the tracking maps come back empty, the
delivery looks unstarted, and the redelivery goes out with DUP set under a **freshly
allocated** identifier, which a client is entitled to read as a new message.

An **in-flight register** supplies the missing durable fact
(`internal/mqtt/inflight_register.go`): one small record per started PUBLISH-phase
delivery in `$MQTT.inflight.`, at `$MQTT.inflight.<idHash>.<gen>.<PI>`, naming the
source durable and stream sequence it came from.

The register records that an identifier is ALLOCATED; whether a PUBLISH was ever put
on the client's socket is a second fact, and the **outgoing DUP flag** is derived from
it and nothing else ([MQTT-3.3.1-1] requires DUP=0 on a first delivery; it is never
derived from the JetStream delivery count, because a copy offered and refused before
tracking raises that count without any PUBLISH reaching the client,
[issue #76](https://github.com/nberlee/mqtt-nats-broker/issues/76)).
The register is created BEFORE its PUBLISH, so it cannot itself carry that fact. So the
PUBLISH phase is a **pair**: the same atomic batch that creates the register also
creates a sibling **unsent marker** on `$MQTT.inflight.<idHash>.<gen>.<PI>.unsent`,
whose body names the register's nonce (`inflight_marker.go`). The marker is consumed —
deleted at its exact stream sequence, **with confirmation** — as the durable record of
**send intent**, issued after the frame is admitted and BEFORE the first byte is written;
nothing rewrites either record, and nothing durable happens after the write. That order is
the whole mechanism, and it exists because no protocol can commit a storage write and a
socket write atomically: a record made AFTER the write is exactly the one a crash in
between loses, and the same identifier then retransmits with DUP=0.

The pair therefore has two durable states and the DUP flag follows them. **Proven-unsent**
— register and marker both present, the marker naming the register's nonce, and no output
token outstanding on the register (since
[issue #90](https://github.com/nberlee/mqtt-nats-broker/issues/90) a recovered
`ActionToken` beside a standing marker reads possibly attempted, with the marker kept as
deletion debt; see "A late acknowledgement is bound before it arrives") — means no
transmission was ever attempted: a resumed entry is a first transmission, sends DUP=0, and
may be discarded as never sent by Message Expiry or an UNSUBSCRIBE drain's withdrawal.
**Possibly-attempted** — register present, marker authoritatively absent (or standing
beside a recovered output token) — means a transmission was intended and MAY have
happened; recovery cannot tell "intent recorded, write not begun" from "written, not
acknowledged", because the durable state is identical, so it treats the two as one: DUP=1
on the next send, the identifier HELD, expiry and withdrawal REFUSED
(`provenUnsentReleasableLocked`), and release only by the client's own terminal
acknowledgement or by the session's destruction. The durable record proves intent, never a
physical write, and is never described as proving one. A crash between intent confirmation
and the write is thus answered DUP=1 — the accepted conservative reading: a spurious DUP=1
is harmless to a conforming receiver (§3.3.1.1, DUP is not a receiver-side dedup signal),
while DUP=0 on a genuine retransmission is the wire-visible error the pair prevents. The
binding acceptance seam (a crash after the pair confirms and before the send, T2) sits
BEFORE intent and still yields DUP=0.

Three consequences follow. **Admission precedes intent**: the sender frames and size-checks
the PUBLISH first (`mqttPreparePublishMsgTo`), after the Sparkplug and Subscription
Identifier rewrites and against the Topic Alias table — an established alias can make a
packet fit where the full-topic frame would not — and only an admitted frame records
intent, so a Maximum Packet Size refusal never leaves a transmitted-looking register for a
PUBLISH that never left. The verdict is monotone (a binding is never reassigned, a fresh
binding frame is always larger than plain), which is what lets the alias commit and the
`queueOutbound` stay atomic under `cc.mu` at transmission (`mqttEnqueuePreparedPublishMsgTo`)
without holding that lock across the JetStream round-trip between them. **An intent delete
is classified, never read back**: confirmed (including already-gone) proceeds; a definite
refusal writes nothing and leaves the entry proven-unsent; an ambiguous result writes
nothing, releases nothing, and holds the entry **unresolved** with its captured sequence
until the next offer re-attempts the same exact delete (`intentUnresolved`). The
classification is of the WHOLE confirmed operation, and ambiguity dominates within it: an
attempt that got no answer may have landed, and no later attempt's definite refusal proves
it did not, so "lost, refused, refused" is ambiguous, never definite. And "definite" is
narrow by construction (`mqttDeleteRefusedBeforeMutation`): only an explicit refusal the
server makes before touching the store — no JetStream, no such stream, a malformed request
— proves the delete changed nothing. A generic delete failure does not, because the file
store can record the deletion and then fail (a compaction error persists as its write error
and is reported on every later attempt too), so `JSStreamMsgDeleteFailedF` is ambiguous.
**Six routes release an outbound identifier as never transmitted, and all six ask the
same `provenUnsentReleasableLocked`**: Message Expiry on the plain callback, Message Expiry
on the shared-QoS 2 affine callback, an UNSUBSCRIBE drain's withdrawal, the **resume reap**
([issue #102](https://github.com/nberlee/mqtt-nats-broker/issues/102)), and —
since [issue #103](https://github.com/nberlee/mqtt-nats-broker/issues/103) — a
consumer teardown's **purge** and the **void staging** that
runs before it. A teardown establishes what the TEARDOWN owes; it never establishes that
the client completed, so `purgeConsumerPendingLocked` RESERVES a possibly-attempted entry
rather than deleting it: identifier and Receive Maximum slot held, its register left
uncollected so the ladder cannot destroy the owner slot the exchange still needs, and no
settle parked, because every parked continuation frees the identifier. Only the source
mapping goes, with the consumer being destroyed — the `regForeign` arm's shape, and
deliberately unlike the resume reap, which keeps its mapping because a live callback may
still hold the payload. `voidRegistrationsLocked` records its never-transmitted verdict
only for a register that is actually proven unsent.

**A staged verdict FENCES its own register**, which is what makes it true rather than
merely recorded first. `beginSendLocked` refuses a send under a register whose nonce carries
one. Staging decides before a send, so without the refusal a delivery callback already past
the subscription barrier could open a section, delete the marker and transmit — leaving the
membership-removal save carrying a known-false verdict for an exchange the client now holds,
and recovery reads such a verdict as licence to free the identifier. It is keyed on the
NONCE, so a verdict restored from the record cannot fence a fresh allocation, and a
rollback's existing `unvoidRegNonces` restores admission in the same step that withdraws
the verdict — which is why the fence is keyed on the verdict rather than on the
subscription's closure. The fence is unconditional; what lifts it for a register recovery
restores as possibly attempted is the verdict's retirement on that restoration
([issue #90](https://github.com/nberlee/mqtt-nats-broker/issues/90),
"A late acknowledgement is bound before it arrives"), never an exception in the fence.

**A retained send is released where its non-transmission is PROVEN, and nowhere else.** It
has no source to redeliver it, so the ordinary proven-unsent door does not serve it; it
has its own. Before its admission lands it is an allocation with no register, and the
release is an abandonment: `releaseRetainedSendAbandonedLocked` releases the pending
entry when no admission was attempted under the allocation or every attempt was proven
never landed — including a frame detached with its subscription, per
[issue #93](https://github.com/nberlee/mqtt-nats-broker/issues/93)'s
departure property. It is keyed on the frame's ALLOCATION nonce rather than its
identifier, because a disposition can arrive after a `clear()` has re-minted that
identifier under another exchange. Once admitted it is register-backed and its unsent
marker decides: a copy refused or departed while the marker proves it unsent is
WITHDRAWN (`withdrawRetainedUnsent`), the entry kept until its register's delete settles
and the identifier excluded first, while a refused copy that may have been sent is not
released but abandoned durably, its entry replaced by an ACK-only binding for its late
acknowledgement, or its connection closed when nothing can name the abandonment
(`disposeUnservableRetained`). Resume never drops a retained entry: having
no way to redeliver is a fact about this broker, never evidence that the client
completed, and a QoS 2 receiver could still be holding the identifier awaiting PUBREL
([issue #103](https://github.com/nberlee/mqtt-nats-broker/issues/103)).
**Recovery applies the same
distinction to a source that can never be re-offered**, which is TWO classifications and
not one: *Complete* — acknowledged, or authoritatively absent while its consumer still
holds interest, including a message reaped by its own Message Expiry TTL — and *Lost*,
the consumer authoritatively gone, which on an interest-retained stream took the messages
it held with it. Neither is thereby finished on the receiver's side, so both are routed
through the marker phase rather than dropped on the source alone: proven-unsent (marker
present, no recovered output token) is consumed as the lost-delete register it is, while
possibly-attempted (marker absent, or standing beside a recovered output token and kept
as deletion debt) is RESERVED — installed transmitted, its identifier held — until the
client's acknowledgement or the session's end releases it.

**The marker is the license, and the classification is not.** A confirmed marker delete
strictly precedes any write, so a marker still naming a register that carries no output
token proves the PUBLISH never went out (a holder whose token is still outstanding can
delete it and write after the read, which is why recovery's arm asks
`mqttRecoveredProvenUnsent`,
[issue #90](https://github.com/nberlee/mqtt-nats-broker/issues/90)); the client holds
nothing under that identifier, and identifier continuity is owed only to an exchange the
client may be holding. The source classification answers the weaker question of whether
anything can re-offer the delivery, and a wrong answer to *that* costs nothing for an
exchange that stays never-transmitted — a later re-offer simply allocates a fresh
identifier with DUP=0, which is what a message that never went out is owed. It confers no
authority over a concurrent sender; that fence does not exist within a generation, and
this arm neither claims nor needs one. The arm covers Lost as well as Complete because a
proven-unsent pair whose consumer has gone has **no ack subject**, and the resume reap
only scans entries that have one: this arm is that reservation's release edge
([issue #104](https://github.com/nberlee/mqtt-nats-broker/issues/104)).

**Only *Complete* drops the source mapping.** A finished source is re-offered by nothing,
so a mapping for it would only mislead the drain and finalization paths that read
`cpending`. *Lost* is a fact about one completed consumer lookup, and a payload already
dispatched to a callback is not retracted by the consumer's deletion — with no mapping,
that callback reaches `trackPublish`, takes the new-delivery branch and mints a SECOND
identifier for one source. So a Lost reservation keeps its mapping, exactly as the live
resume reap's does and for the same reason, at the stated cost that drain enrolment can
see it. The consume arm and the mapping install therefore key on deliberately different
tests, and neither is a restatement of the other.

**The routing decision is taken at ONE site, and its position is the mechanism.** A
register is routed for source cleanup only after every exclusion above has had its chance
to divert it — a pure cancellation, an affine register its own source does not prove, a
drain-AMBIGUOUS source, a drain-OWNED record and a retirement each leave the loop first.
The recovered register therefore carries a *routed* verdict whose zero value means "not
routed", and the consume arm reads that verdict rather than re-asking the source cache.
Re-asking would preserve every ordinary case and silently delete all five exclusions —
most visibly the drain-owned one, which is excluded by nothing else.

**The resume reap is the live counterpart of that recovery arm.**
`resendPendingRedelivery` reconciles the resume snapshot against `$MQTT_msgs`, and an
entry whose message is below the stream's first sequence or confirmed absent by an exact
lookup has nothing left to redeliver. It is not untracked outright, which would release
the identifier **and the Receive Maximum slot**: the source vanishing is a fact about what
this broker can still do, never evidence about what the client holds. Durable
per-identifier occupancy does not protect that slot: a later allocation of a DIFFERENT
identifier transmits. The candidate is decided under one uninterrupted `sess.mu`, in three
arms. **Identity first**: an entry whose `(durable, sequence)` no longer matches what the
scan classified belongs to a delivery this pass never looked at and is left alone, because
a packet identifier is not a delivery identity. Then the predicate: proven-unsent is
released, and everything else is RESERVED — identifier and slot held, out of the NAK set,
nothing written. No durable write is issued in any arm, and nothing is condemned: the
predicate refuses an open send section under that same lock, so no continuation can be
owed.

**Unlike recovery's reservation, the live one KEEPS its `cpending` source mapping**, and
the difference is the premise rather than the classification. Recovery runs pre-CONNACK,
before any source interest exists, so nothing can offer that source again. The reap runs
after restoration, where a callback may already hold the payload — source absence does not
retract a dispatch already in flight — and with the mapping gone `trackPublish` would take
its new-delivery branch and hand that callback a **second identifier for one source**. With
the mapping intact it takes the redelivery branch and reuses the identifier the client
already holds, carrying whatever DUP the entry's own state says. The cost is that the
retained mapping is visible to drain enrolment: the claim floor runs before `recoverDrains`
and so gets a pruning *opportunity* in the same resume, while a claim staged by a live
UNSUBSCRIBE after the reap gets none before the next one. Neither is a guarantee —
`recoverDrains` skips a barrier-unresolved durable, retains a claim on an indeterminate
lookup, and restores what it staged on a definite save failure.

**A drain's consumer lookup that answers nothing keeps its claims.** A consumer lookup
answered with neither information nor an error is indeterminate, as the batched classifier
(`mqttClassifyConsumerInfoResponse`) reads it, and the drain keeps its claims. An answer
that carries nothing is not evidence of absence; only an authoritative not-found is.

**The pass's redelivery budget is read where it is used, not where the pass starts.** A
reserved entry leaves the NAK set while still holding its slot, and a PUBREC arriving
during the scan replaces a PUBLISH with a PUBREL, so `maxAck`, the not-NAK'd count and the
in-flight PUBREL count are all observed under one lock immediately before the arithmetic —
refreshing one against a stale other is worse than refreshing none. The NAK set is filtered
there too, on the same `(durable, sequence)` identity, so an entry acknowledged since the
scan is neither NAK'd as that old delivery nor charged as one. That is coherent accounting
at the capture point, not atomic admission through the sends that follow. **An oversize
refusal of a possibly-attempted exchange RETAINS it** — entry, register, source and
identifier — because refusing this attempt proves nothing about earlier ones and the
receiver may hold the identifier; it is re-offered and refused at AckWait cadence until the
client's acknowledgement or the session's end, a stuck identifier being the price of never
re-minting a held one (`oversizeDisposalAllowed`). Which observation licenses which action
is decided in exactly one operation-aware boundary, `mqttDecideMarker`, keyed by whether
the caller is deriving send state, replacing an occupant, recording intent, cleaning after
protocol evidence, or reaping — the marker's counterpart to `mqttValidateInflightShape`. On
resume the register enumeration runs first and the marker enumeration second: a marker
whose register the snapshot did not yet see loads its sibling authoritatively rather
than being read as an orphan, and an absent marker is never interpreted against the
cached register snapshot — the register's own subject is reread and that reread decides
(rows 5-9 of the marker decision table `mqttDecideMarker` implements, numbered by the
[issue #76](https://github.com/nberlee/mqtt-nats-broker/issues/76) contract). A pass that
ends in Reclassify is re-run, and the custody rewrites it landed are
not lost to the re-run: each pass's rewrite chain is seeded from every earlier pass of the
same invocation (`resumeLineage`), so a live entry left at a sequence the discarded pass
moved through is still advanced to the current one rather than aimed at a dead sequence its
own cleanup would then preserve as a stranger's. An identifier whose marker cannot be read
as present-and-ours or as authoritatively absent is held **marker-opaque**: reserved,
unsendable, its source mapping dropped and the identifier space marked incomplete until a
resume reads the pair whole. The generation teardown reaps registers then markers under one
watermark, and the orphan sweep parses marker subjects and reaps each against an
authoritative read of its sibling. Terminal cleanup removes the register **first and
provably**, then the marker: because the reap reads the register's own subject to classify
the sibling, a fire-and-forget register delete that has not yet landed is still present at
that read, classifies as a live same-exchange sibling and *preserves* the marker. So that
one delete is CONFIRMED before the reap, and a delete that cannot be confirmed reaps no
marker at all: both halves are left to the sweep rather than acted on without proof.
Recovery's drop loop is deliberately different — it keeps a fire-and-forget delete for an
unverdicted nonce and reaps opportunistically, so its marker is removed only where the
sibling reads authoritatively absent. `$MQTT_sess` therefore requires
`AllowAtomicPublish` (the pair
is one batch), refused at startup if absent — the seven broker-owned streams are one
recreation unit
([issue #70](https://github.com/nberlee/mqtt-nats-broker/issues/70)), never
migrated. Keyed by the identifier, so the
create-only CAS is an allocation arbitration as well as a record, and so one
incarnation is bounded at 65 535 subjects — the same bound, for the same paging
reason, as the inbound hold walk. The record carries an immutable nonce, because the
subject is reused by later exchanges on the same identifier and a stream sequence is
therefore not an identity.

It is a subject space of its own (`$MQTT.inflight.` on `$MQTT_sess`, a stream of its own
until 2026-11-09) for two reasons that are not preferences: `$MQTT_out` is
interest-retained, so a store with no consumer succeeds and keeps nothing, and a
register has no consumer by design; and a per-delivery write to the session record
would put every outbound QoS 1/2 message behind the record CAS and the record fence.

**A PHASE AND AN ACTION ARE TWO COLUMNS, NOT ONE**
([issue #100](https://github.com/nberlee/mqtt-nats-broker/issues/100)). The
phase says how far the
exchange has got; the **action token** says whether a transmission is live, and it is
legal in every phase, which is what gives a PUBLISH transmission a durable fence. A
persisted record carrying a composite phase-and-action state (`pubrel_sending`,
`pubrel_terminal_draining`) is an unsupported shape and is refused.

| phase | what it means | action token |
|---|---|---|
| `publish` | PUBLISH sent or about to be, not yet acknowledged | present while a PUBLISH write is out |
| `publish_terminal` | the PUBLISH phase ENDED without a PUBREL exchange: PUBACK, or a FAILED PUBREC | may survive the acknowledgement; the release waits for it |
| `pubrel_intended` | past PUBREC, canonical record **owed**. Written BEFORE the store | none — materialization needs custody, not an action |
| `pubrel_ready` | past PUBREC, the canonical record exists and the slot names it | present while a PUBREL write is out |
| `pubrel_terminal` | PUBCOMP observed; what remains is idempotent cleanup and the exact deletion | may survive PUBCOMP; the release waits for it |

`publish_terminal` exists so that **terminal authority is a fact on the record rather than
an inference from a missing PUBREL**. Without it an acknowledged QoS 1 exchange left an
ordinary `publish` slot that no peer, and no restart, had anything positive to release on
— so it would reserve its identifier forever, and at Receive Maximum 1 that stops the
session receiving anything at all.

`pubrel_intended` exists because **JetStream batches are per stream**, so the PUBREL record
on `$MQTT_out` and the slot in `$MQTT.inflight.` can never be written atomically. What can
be made safe is the ORDER: the phase is written first, so a crash between them leaves a
slot that says "past PUBREC, canonical record owed" instead of a `publish` slot a peer may
legitimately reap. It is a **monotone phase, never a holder-exclusive action** — a
holder-exclusive intent would be permanently pinned by a crash between the CAS and the
store, with no other broker able to advance it.

**`Acq`, the transmission identity.** The record carries a counter incremented by every
action acquisition and **never reset** — not by a drain, not by a phase advance. An
exchange's authority identity is the triple **(slot subject, `Nonce`, `Acq`)**, and every
release, deletion and capacity free CASes on the whole triple. Nothing else could play the
role: `Nonce` is per-allocation, `Lin` per-obligation, the send nonce is process-local,
the action token is erased by a drain, and the slot's stream sequence also moves for
custody writes and retirement marks. The binding rule is what makes it sound: an
acknowledgement is stamped with the identity **already bound to that handler's exchange**,
never by fetching the slot's current counter after the packet arrives — otherwise A
receives an old acknowledgement, pauses, and stamps it with B's newer counter. A retry may
refresh the CAS *sequence*; it may never refresh the evidence identity. The acquisition
that advances the counter is fenced on the base it READ, inside the CAS: that helper
refreshes its base on every internal attempt, and a peer's acquire-and-drain in between
leaves custody unchanged and the token clear — so without the fence the write lands at a
counter the caller never saw, and its entry records an identity the slot never carried. An
acquisition ADOPTED after a lost response carries the same binding rule as a seen one: it
reconciles the landed counter into the section and its entry, because an entry left at the
pre-acquisition counter makes its own acknowledgement read as a successor's — and the
terminal cleanup it owes is then dropped rather than performed. Write-backs into the entry
are MONOTONIC and token-scoped: successive transmissions of one allocation share nonce and
subject, so an older drain resuming after a newer one completed would otherwise put the
earlier counter back.

**ONE record owns the identifier for the exchange's whole life.** Its authority does not
move at the PUBREC handoff to the correlated PUBREL record on `$MQTT_out`: two
independently changing durable sets read by two non-transactional scans leave nothing
able to arbitrate between them, and a stale record meeting an identifier a later exchange
now owns
([issue #94](https://github.com/nberlee/mqtt-nats-broker/issues/94)) is excluded only
because there is only ever one claimant.

**Why a re-read is not a fence.** Broker A reads the slot, pauses before transmitting;
broker B performs the peer terminal release; a later exchange installs a new slot under
that identifier; A resumes and transmits the stale PUBREL. `sendsInFlight` is
process-local and fences nothing across brokers, so moving the read closer to the write
only narrows the window. A successful CAS is different in kind: it establishes an
invariant that REMAINS TRUE THROUGH the action. While an action is live, custody
transfer, slot replacement, ordinary deletion, identifier release and terminal deletion
all refuse, and only the action's own holder may drain it.

**ONE RELEASE AUTHORITY, AND IT IS A TOTAL FUNCTION**
([issue #100](https://github.com/nberlee/mqtt-nats-broker/issues/100)'s C-IV).
`mqttSlotReleaseAuthority` is the single answer to "may this caller dispose of, or free
capacity at, this slot, under the identity it is acting for?" for recovery, the drain and
every release. It is not an enumeration of slot shapes: a total function with a
**reserving default** sends a shape nobody enumerated to the last arm, which holds the
identifier.

The precedence is fixed:

1. **Withhold** — unreadable, an unsupported state, any indeterminate evidence, or a
   caller acting for an identity the slot no longer carries.

2. **Withhold** — **any live action token, including the caller's own.** Not symmetry: a
   broker owning a PUBLISH action whose socket write is still running could otherwise
   observe terminal evidence, disregard the token because it is "ours", and free the
   identifier while the writer can still transmit. A holder ending its own action uses the
   drain disposition, which is a different operation from a release.

3. **Terminal** — a durable terminal phase this broker WROTE, `publish_terminal` or
   `pubrel_terminal`, identity-bound. Which disposition applies is the phase's business,
   and the two owe different follow-on obligations.

4. **Proven-unsent** — a `publish` slot whose unsent marker naming THIS allocation stands
   **and no contradicting retirement**. The marker is the ONLY non-transmission evidence
   ([issue #90](https://github.com/nberlee/mqtt-nats-broker/issues/90)): neither
   the register's `Cancelled` bit nor the session's persisted void
   verdict is, because a verdict says what a teardown decided, not what reached the
   socket, and it is written over transmitted deliveries too. `Retired` dominates: a
   PUBLISH can reach the client and be successfully PUBREC'd while the slot still says
   `publish`, and retirement is backed by the client's own PUBREC, so treating it as
   unsent authority frees an outstanding exchange. Checked ABOVE this arm and separate from
   it, a positively identified pending cancellation fence (`cancel_origin:
   pending-create`, the sparse form) yields `mqttSlotPendingFenceAuthority`, which licenses
   only the fence's own disposal and says nothing about any exchange (see "One door").

5. **Reserved** — otherwise. The identifier and its Receive Maximum capacity are held.

**`Reserved` means "no release authority", not "no protocol progress".** Owed
materialization, legitimate PUBREL transmission, custody transfer and phase advance are
separate permissions and are not gated on this function; conflating them would turn a
safety default into a liveness bug.

Evidence is assembled by one loader from ONE observation — the record and the marker
(compared by nonce, so a predecessor's marker on the same subject is never borrowed) — or
it is indeterminate. The questions the
function deliberately does not answer, because they are different questions: source
classification, marker validation, affine cleanup obligations, and generation-discard
authority. None of those may independently conclude that a live incarnation's client
obligation has ended — **with one enumerated exception, stated below, which is the
experimental affine disposer.**

**THE VERDICT IS NOT RELEASE EVIDENCE**
([issue #90](https://github.com/nberlee/mqtt-nats-broker/issues/90)). The loader reads
no void verdict at all, saved or staged. The verdict keeps its other readers (recovery's
genuine-cancellation arm, which acts on it only while the allocation's marker stands and
no output token is outstanding on the register, and the cancelled-reservation release
paths).

**THE AUTHORITY IS SPENT, NOT MERELY CONSULTED.** Each release-class disposition names the
authority that licenses it — `mqttSlotAuthorityPermitsRelease`, total over both enums with
a refusing default — and the authority travels as a value bound to the observation that
produced it: the subject, the exchange identity and the sequence it was computed against.
A caller whose record moved beneath it therefore cannot spend an authority computed for a
different observation. That table is narrower than "destructive": replacing a PUBLISH is
bound to the transmission identity but installs a **successor** rather than freeing an
identifier, so no authority licenses it as a release. The invariant is *Reserved permits no
RELEASE*, never *Reserved permits no destructive disposition*.

**AND A DELETE THAT REMOVED NOTHING IS NOT A RELEASE**
([issue #106](https://github.com/nberlee/mqtt-nats-broker/issues/106)). An
exact-sequence delete
reports success for an ALREADY-ABSENT sequence, so a same-identity rewrite landing between
a caller's load and its delete is indistinguishable from a removal. One extracted
confirmation re-reads the subject afterwards and partitions it four ways: **absent** (the
one answer that frees an identifier), **another occupant** (this caller's own obligation is
discharged, but the successor's identifier is not its to free), **our own record,
rewritten** (the release is unconfirmed), and **unreadable or indeterminate** (an absence
is never guessed). On this release path the void verdict is retired only against
a proven absence: a retained verdict is re-derivable evidence, a forgotten one is
unrecoverable, and forgetting it over a survivor left that register permanently
unreleasable. (Recovery's acting restoration of the same allocation as possibly attempted
also retires it, as superseded rather than released:
[issue #90](https://github.com/nberlee/mqtt-nats-broker/issues/90), "A late
acknowledgement is
bound before it arrives".)

**AND EACH ENDING NAMES ITS OWN LICENCE**
([issue #106](https://github.com/nberlee/mqtt-nats-broker/issues/106)'s reclamation half).
`markInflightRegisterCancelled` ends five ways, and "the tombstone is on the register
itself" is true of exactly two. `mqttRegCancelOutcome` names them, with a **refusing zero
value** so an arm added without classifying itself inherits no licence, and the two
questions are kept apart because they diverge:

| Outcome | Retires the verdict | Frees the identifier | Because |
|---|---|---|---|
| `Stored` | yes | no | the tombstone is on the record and survives a restart |
| `AlreadySet` | yes | no | the same tombstone, from an earlier attempt |
| `Absent` | yes | no | the register is gone, so the verdict describes nothing |
| `Superseded` | yes | no | `matchesRecord` compares identity, so a mismatch is a different exchange and ours is provably gone; the successor's identifier is not ours |
| `Refused` | no | no | fails closed; the caller keeps the nonce verdict |

**NO outcome frees an identifier.** That needs a captured exclusion instance and an all-bind
absence proof, which this function has neither of; it belongs to the reclamation pass.

**NO OUTCOME TURNS ON A CLAIM STAMP
([issue #107](https://github.com/nberlee/mqtt-nats-broker/issues/107) 7b).**
Shared registers are ordinary, and ownership is not a register claim's to decide: a
cancellation is an owner-dependent decision whose tombstone is
written under the deciding connection's entitlement (see "Resume restores from the
inventory, and ownership is the entitlement's"), so a displaced connection's cancellation
is refused before it writes.

**IDENTIFIER EXCLUSION IS NOT ENTRY RETENTION.** Preserving the identifier and preserving
the actionable, capacity-charging entry are different operations, and conflating them
breaks three contracts: the drain's cancellation handoff needs its entry REMOVED (the
cancellation records only a nonce verdict, so a retained entry lets the returning store's
confirmation admit a delivery the drain does not claim), the staged recovery release is a
real release with no replacement, and a registerless retained frame can never obtain a
durable confirmation and would hold its Receive Maximum charge forever.

So every removal site removes exactly what it removed before — actionability, source
identity, admission and capacity all unchanged — and hands the IDENTIFIER's exclusion to
`slotOwed`, the sixth liveness term on the send hold. It reserves the identifier and
charges no capacity, exactly as the acknowledged exchange's terminal hold does, and because
all six hold-deletion sites already ask the shared liveness predicate, an exclusion makes
the hold undeletable at every one of them by construction. `bumpPI` and the retained
allocator both consult that registry and never the durable register, which is why the
exclusion is effective against the allocation route that touches no durable state at all.

The exclusion is a **conjunction of binds**, each naming an exact subject — which carries
the generation, so an absence in the current generation cannot discharge one retained for
an older — and an exchange, or EMPTY where the site cannot name the occupant (a staged
recovery release, `commitRecoveryReleaseLocked`, is exactly that shape). A merge ADDS a
bind and never rewrites one, in both directions: adoption requires a unanimous,
non-empty, matching identity, so
any empty bind or two differing nonces makes the exclusion permanently un-adoptable, and a
lift requires a proven absence for EVERY bound subject at the instance the observation was
taken. Binds are a set, so an equivalent restriction is not duplicated; distinct
restrictions still accumulate, and that residual is disclosed rather than bounded away.
A recovered exchange ADOPTS its own exclusion atomically with its entry install, or it
would be refused its own transmission by a reservation it owns.

**WHAT LIFTS ONE, exhaustively.** Four routes, and only four. Terminal cleanup lifts an
exclusion whose subject it has proven EMPTY — the PUBLISH side in
`recoverPublishTerminalSlot` and the PUBREL side in `finalizeTerminalSlot`. Recovery's
drop loops lift through `settleRecoveryDropExclusion`, which is the same proof applied to
a candidate whose staged delete has just run, and which the proven-unsent disposal shares.
Recovery's adoption above is the third. **The reclamation pass is the fourth**, and it is
the subject of the section below. Every one of them captures the exclusion instance BEFORE
its confirming read, so a restriction installed or strengthened while that read was out is
not cleared by an absence that never observed it — and because a REASSERTION of an
identical bind advances that instance too, an absence observed before one cannot discharge
it. A successor occupying the subject deliberately lifts NOTHING: that is precisely the
case the exclusion exists for.

**PROMPT RECLAMATION: THE FOURTH ROUTE IS A TRIGGER, NOT A NEW PROOF.** The first three
routes are each an edge some *other* operation happens to cross, so an exclusion no such
edge reaches again would never be re-examined — and because `bumpPI` skips a reserved
identifier, accumulated exclusions eventually cover the identifier space and stop QoS 1/2
delivery to the session outright. `exclusion_reclaim.go` re-attempts **the same proof** on
a bounded cycle while connected: `confirmSlotReleased` on each bound subject, a lift only
on `mqttReleaseEstablishedAbsent`, through the same `liftIdentifierExclusionLocked` with
the same capture-before-read instance protocol. It writes nothing durable and acquires no
authority.

**The install is the arm.** `excludeIdentifierLocked` schedules the continuation at its
single exit, so every install site is covered by construction rather than site by site —
the same reasoning that makes `slotExclusionHeldLocked` effective at all six hold-deletion
sites. One continuation per session, never one per identifier. Under `sess.mu` the arming
touches timer state only: the server lookup and `admitWillWorker` take other locks and
happen inside the callback.

**What the absence licenses, and what it does not.** The read-to-lift window is **not**
fenced against a peer, and no claim here says otherwise. The instance counter advances only
inside this session object, and `confirmSlotReleased` observes without locking the subject
against a later creation. Two writers can create on an absent subject —
`markInflightRegisterCancelledPending`'s create-only tombstone CAS, and the allocation pair
— and neither needs to own the connection when it lands. The argument is therefore not
about **who can create** but about **what a post-absence create can describe**: a record's
existence does not put a packet identifier in the client's hands, a **transmission** does.
The tombstone is `Cancelled` by construction, so it describes a delivery that was never
transmitted; the allocation create is untransmitted at create time, and `beginSendLocked`
requires local pending state and connection ownership before anything reaches the wire.
Neither establishes an outstanding client exchange. The three routes above inherit the
identical window and are sound for the identical reason.

**Pacing, and no convergence guarantee.** A pass is bounded in **subject reads**, not in
identifiers, because distinct restrictions accumulate within one identifier. Whole entries
only — partial evidence is invalid once the instance can move — so a final entry of `k`
binds overruns the budget by at most `k-1`, and `k` itself is unbounded. The cursor is a
**packet-identifier value** with strict-successor selection and wrap, never an index into
the sorted set: an index is not stable under mutation, and churn can then starve a
persistent entry by shifting its rank away from the cursor. A pass that met its budget
re-arms at the short delay instead of the cap. The pass **polls**: it terminates when
nothing is held, when this object is no longer the live session, or when shutdown closes
the dispatch gate, and otherwise retries indefinitely with **no eventual-success proof**.
Stopping after N attempts would strand an exclusion a later outside event makes
reclaimable, which is the residual this exists to shrink.

**Nonresidency is not terminal.** A self-rescheduling timer holds the session object, so a
pass that finds `as.sessions[sess.id] != sess` disarms and stops. But the same object comes
back — the expiry fire restores it on a drain timeout, and so do the clean-disconnect and
refused-discard paths — and a restoration installs no new exclusion. `addSession`, the one
function every restoration funnels through, therefore re-enrols the continuation when
anything is still held. The predicate prevents *indefinite* self-rescheduling of a removed
object; it does not promise no timer outlives residency, since removal can happen after the
check.

Three of the five disclosed classes are reached by this route. The withheld PUBREL and the
retired source-completed register are not, and that is the correct direction in both cases:
the record stands, so no absence is provable. `docs/CONFORMANCE.md` carries what is promised
and what is not.

**A SOURCE'S COMPLETION NEVER DISCHARGES THE CLIENT'S HALF**, and recovery's retired arm
is where that bites hardest. A retired register whose source is provably complete
CONVERGES — the retirement is not re-established, or every resume would rebuild it forever
— but the register is **preserved**, not dropped. `Retired` is written on the strength of
the client's own PUBREC, so the PUBLISH provably reached the client; no proof of
non-transmission can be true of such a record, and a complete-delete staged for it would
leave the delete refused, the durable record standing, and nothing reserving its
identifier. The occupancy obligation is therefore carried into the apply phase
**independently of any resident entry**, because a cold resume has none.

**A LOCAL DISPOSAL OF A PROVEN-UNSENT EXCHANGE HANDS OFF TOO.** Message Expiry may drop a
PUBLISH proven never transmitted, and a Maximum Packet Size refusal may discard one; both
exist on the plain delivery path and on the affine one, and all four are the same operation.
The delete each performs is licensed — the exchange provably never went out — but each
ignores the delete's return, because the source acknowledgement must not wait on it. So the
untrack is not the moment the identifier becomes free: the delete can be refused by the
freshness fence when a peer acquired or rewrote the slot, or it can fail. The four sites
therefore share ONE removal, `dropProvenUnsentPublishEntry`, which installs the exclusion
under the same lock as the untrack for a register-backed entry and discharges it only on a
confirmed absence. The population that arrives holding a register is the RECOVERED
never-transmitted entry, restored as a live source and disposed of on a later delivery —
which recovery's own exclusions cannot cover, because at recovery time nothing was removed.

**A DEFERRED SETTLEMENT HANDS OFF BEFORE IT UNTRACKS.** When a removal path condemns an
entry whose send section is still open, `endSendWith` performs the untrack later. For the
settlements whose durable delete may be refused by a freshness fence, fail, or never have
been issued — a subscribe denial, a recovery drop, and the retained purge-teardown arm — the
untrack would otherwise be the moment the identifier became allocatable over a slot nobody
had confirmed gone, so the exclusion is installed under the same lock first. The two
acknowledgement kinds are deliberately excluded: each already holds the identifier through
its own terminal cleanup, which is a stronger claim and carries the cleanup obligation with
it, and adding an exclusion would install a second owner for one identifier. The test is
the entry's durable backing (its source coordinates or a validated slot) rather than its
nonce: a register-backed retained exchange qualifies through its slot, and a retained
allocation whose admission has not landed carries a nonce with no register behind it.

**THE EXPERIMENTAL AFFINE DISPOSER IS THE ONE ENUMERATED EXCEPTION**, and it is currently
only its NON-RESIDENT arm: that arm applies the phase, counter and live-action guards and
mints no release authority. The RESIDENT arm still routes through the consolidated reaper,
so the exception is not uniform across the two, and any claim that both decide their own
release would be false of this tree. The claim above that no other decision may conclude a
client obligation has ended is qualified by exactly this one arm. It is confined to a
population the supported build cannot create: the sweep selects only retired affine
registers, the affine pair is written only with the experimental gate on, and the
production command fixes that gate off. Its consolidation and its fallout belong to
`docs/ROADMAP.md` section P, which owns session-affine shared-subscription QoS 2. Naming
the exception does not make its release sound; it makes the supported-boundary claim auditable.

**THE DRAIN'S RELEASE IS A POSITIVE, IDENTITY-BOUND REQUEST**
([issue #100](https://github.com/nberlee/mqtt-nats-broker/issues/100)'s L4). A
persisted claim *removal* is an **omission** — the serializer skips unclaimed sequences,
so the identifier and exchange metadata vanish with the entry, and recovery would be left
inferring authority from an absence. So the drain's persisted entry carries a `Rel`
member naming `(subject, nonce, acq)`, written and confirmed BEFORE the delete and
captured from the record the release has already loaded and matched. Its absence means no
release is pending; it never means one happened. It is a **request, not evidence** — the
authority function must still authorize the disposition — and it is an obligation of the
drain in four places: it is not pruned with a lost source, it is serialized even when the
claim is already gone, it refuses drain retirement ahead of the save's own removal
discount, and it withholds the dependent acknowledgement. A target whose counter has moved
is **retired as superseded**, never retargeted at the newer counter.

**AN EXCLUSION OWES A CONTINUATION**
([issue #100](https://github.com/nberlee/mqtt-nats-broker/issues/100)). A stored
PUBREL refused because a PUBLISH is
live on its slot is correctly refused — nothing may transmit a PUBREL under an identifier
whose PUBLISH is still being transmitted — but a refusal with no continuation is
indistinguishable from a stall: JetStream's AckWait is the only thing left, 30 s by
default, where a client gives up in 10. The schedule reaching it is ordinary, not exotic:
the bytes reach the client, the client answers PUBREC at once, the PUBREC handler stores
the PUBREL, and that record's own delivery callback — an independent goroutine — finds the
transmission still in progress.

So a refusal REGISTERS A WAITER and the transmission's end wakes it, by NAKing the exact
delivery that was refused. Nothing is transmitted, nothing is acknowledged and no state is
stolen: the refusal stands, only its retry clock changes, and the re-offer repeats every
admission check from the beginning.

*A transmission has two halves and admission refuses on either.* The durable half is the
slot's action token; the LOCAL half is `pubIdent`, installed on the send hold when a
PUBLISH section opens and cleared in `endSendWith` behind its exact-token match — a stale
closer clears neither, or it would report a PUBLISH still on the wire as finished. A PUBREL
opener never installs it, which is what stops "a PUBREL is going out" refusing the next
PUBREL. `pubIdent` is NOT a second reservation: `sendReservedLocked` remains the one answer
to whether an identifier is held, and this answers which KIND of transmission holds it.

*The waiter is keyed by the STORED RECORD* — its PUBREL consumer durable and its own stream
sequence — inside the identifier's bucket, with the newest delivery's reply as the value.
Several PUBREL records under one identifier is a supported stale-broker shape, so two
distinct records refused in the same window must each keep a continuation; but a record
AckWait re-offers while the blocker still stands is the SAME waiter at a new address, and
appending it would grow the set for the life of a blocked slot. Only a delivery sequence
that is not older may replace an address, so a slow callback cannot reinstate a stale one.

*Three events end a transmission and each wakes*: the end of a PUBLISH send section, after
BOTH the durable drain and the local release; the drain reconciler, which is the ONLY
remaining event when a drain could not be confirmed and the section has already ended; and
the proven-completion arms of a PUBREL action's own drain, since admission registers
against any live token and a PUBREL action outlives the section that acquired it. Every
wake is CONDITIONED on the combined check — nothing standing on either half — because a
waiter is one-shot: consuming it on a still-blocked identifier spends the very wake the
refusal was promised. The check answers "stands" on any UNPROVEN read, and only the stored
message distinguishes a present-but-unreadable record from the proven absence that has no
durable half.

**A GRACEFUL SHUTDOWN LETS EVERY RECORDED HOLDER FINISH ITS OWN DRAIN**
([issue #100](https://github.com/nberlee/mqtt-nats-broker/issues/100)). A PUBLISH
send section's durable action is ended by a JetStream write, and one still open when the
JSA teardown runs leaves a live token that no later start can attribute — nothing durable
says the holder's process is gone, and inferring it is the steal this design refuses. So
an ordinary restart would strand the identifier, its Receive Maximum capacity and the
session's whole outbound flow. Two mechanisms close it, both inside the window where
requests still work (after Phase 3's worker wait, before `quitCh` closes): The final pass
covers BOTH action families: a PUBREL action whose drain could not resolve after worker
admission closed is handed to the same shutdown registry as a PUBLISH one, because the
alternative is a token the next incarnation cannot tell from a peer's and may not steal.

- *A send barrier.* Both PUBLISH send sections are admitted through
  `admitPublishSend` before anything durable is taken, and release it in a defer registered
  BEFORE the section's own end, so it unwinds AFTER the drain. Shutdown closes the gate and
  joins every admitted section. A refused admission costs a redelivery.
- *An owed-drain registry.* A drain that exhausts its bounded attempts is recorded on the
  server by subject and exact token, independently of the entry maps and of the retry timer
  — the timer's admission closes at Phase 2, and an entry can change phase or vanish. After
  the barrier, shutdown makes one final attempt at each, through the ordinary identity-bound
  drain: it re-reads and re-proves the exact token, preserves phase and `Acq`, and clears
  nothing a peer holds.

The residual below still covers abrupt termination and storage that stays unavailable
until the process ends. An acquisition whose CAS lands but whose response is lost is
covered too: the section is armed as the token's holder BEFORE the CAS, and a reread
adopts the exact identity for cleanup, so the section's drain and the registry see it.
Terminal cleanups owed at shutdown are finished in the same phase, after the drains.

**EVERY DESTRUCTIVE EDGE GOES THROUGH ONE ADMISSION RULE** ([issue #100](https://github.com/nberlee/mqtt-nats-broker/issues/100)).
`mqttSlotDestructionAdmitted` is the single definition of what licenses removing a slot:
the phase must permit the disposition, a destructive disposition must name the
transmission the record carries (C-I), and ANY live action withholds it, ours included
(C-IV arm 2). Two doors apply it: the loading gate, for a caller holding only a remembered
reference, and `reapLoadedRegister`, for a caller holding the record it just read — an
exact-sequence delete is already fenced against any rewrite, which lands at a new
sequence. The gate reports a CLASSIFIED outcome, because deleted, absent and
preserved-under-another-owner are different facts and none of them means the identifier
may be freed. It applies off-session too, to the orphan sweep's non-resident arm: the
absence of a LOCAL session does not prove the absence of an exchange, and a `publish` slot
carrying a live token belongs to a broker that may still be writing it.

**AN ACKNOWLEDGEMENT'S DURABLE HALF IS NEVER DROPPED**
([issue #100](https://github.com/nberlee/mqtt-nats-broker/issues/100)). The
client's PUBACK — or a
failed PUBREC — frees the exchange's Receive Maximum capacity at once, but not its
IDENTIFIER: a send-hold term reserves it, from the untrack's own critical section, until
`publish -> publish_terminal -> delete` is confirmed. A step that cannot be confirmed is
handed to a continuation bound to that transmission's identity, which terminalizes an
ordinary `publish` slot only with the acknowledgement's evidence, waits out a live action,
and discharges on a successor without touching it. Recovery reserves a `publish_terminal`
record whose delete it cannot confirm with the same identity-bound hold, never an opaque
entry: an opaque entry makes the whole identifier space incomplete, and the confirmed
delete would have nothing to lift it with. The `publish -> publish_terminal` arrow an
acknowledgement drives is the one phase arrow bound to the FULL transmission identity,
checked on every CAS retry rather than only at the caller's read: a successor acquired in
between carries the same identifier, nonce and source, so an unbound arrow would record
terminal authority — and license the delete that authority permits — for a transmission
the client never answered. The identity that cleanup uses comes from ONE monotone cell per
exchange, shared by the send section and the pending entry and created before any
acquisition can resolve. An acquisition attempt marks the cell pending; only a proof
carried by our own token — a confirmed acquisition, an adopted one, or our own drain's CAS
— publishes an identity, while an absence or a foreign token resolves the attempt and
leaves the standing binding alone. The acknowledgement registers against that same cell
under the session lock, so whichever of the two completes the pair runs the continuation,
exactly once, and an acknowledgement arriving after the section closed is no different
from one parked inside it. A confirmed release also re-reads its subject, because an
exact-sequence delete reads an already-absent sequence as success and a same-identity
rewrite looks exactly like that. The drain publishes at the moment it OBSERVES our token,
before its own clearing CAS: a CAS that lands and loses its response leaves a cleared
token behind, which is indistinguishable from a foreign one, so a publication that waited
for it would throw away proof the read already had. An unreadable or indeterminate read
publishes nothing and leaves the cell pending, and only the attempt that marked it pending
may settle it.

**A DRAINED ACKNOWLEDGEMENT WAITS FOR ITS SECTION**
([issue #100](https://github.com/nberlee/mqtt-nats-broker/issues/100)). A client
can acknowledge a
drain's redelivery while the section that wrote it is still open. The drain's finalize
releases the same register the ordinary delete would, so it is parked on the same event
and the section's settlement runs it: run at the acknowledgement, it would first persist a
release request for a register the writer still owns — a durable obligation the
live-action veto is certain to refuse. The identifier hold is released when the handler
returns, since a drained source never runs the terminal completion that otherwise releases
it. A finalize that loses the record fence retries promptly rather than waiting for a
redelivery that the client's single acknowledgement never causes, and a persisted release
request naming another register is settled against its own identity first, then retired —
never ignored and never re-aimed. A request that survives a restart is enrolled at resume,
in its own identity-bound settlement: every other event that drives a finalize is
source-side — a redelivery, a PUBREL correlation, an in-memory retry — so an expired
source or a deleted consumer would leave the obligation with no clock at all. That
settlement finds its drain by DURABLE rather than through the delivery index, which a
restore drops when it cannot install a subscription. A settled request is consumed by the
SAME save that removes the claim and restored by that save's rollback, because a release
that retires it earlier leaves a retry whose removal was refused with nothing to bind to:
it would take whatever occupies the subject — the successor the release just preserved —
and delete it. A claim removal that DEFINITELY failed schedules its own retry once the
fence is released: "the message stays pending and is redelivered" is only true while the
source can still be delivered, and the register is already gone by then.

**A PUBREC'S INTENT OUTCOME IS CLASSIFIED**
([issue #100](https://github.com/nberlee/mqtt-nats-broker/issues/100)). A
definitely unrecorded intent rolls
the PUBREC back to PUBLISH; a confirmed one — including a CAS that landed with its
response lost — keeps the placeholder and enrols L1's materialization; an unresolved one
takes neither continuation and leaves an identity-bound resolver. Recovery enrols a
recovered `pubrel_intended` slot after taking custody, so an owed record never waits for
traffic.

**There is no lease, no TTL and no steal**, and that is not conservatism. A broker can
pause AFTER its own expiry check, let a lease lapse, and resume into the same stale write;
and an MQTT client cannot validate a fencing token, so the external effect is not
fenceable downstream. An abandoned action therefore holds its identifier until its own
holder drains it, the generation is discarded, or an operator intervenes — stated as a
real availability cost in `docs/CONFORMANCE.md` rather than disguised as bounded failover.

The slot is the one authoritative owner; the PUBREL record is evidence and payload, not
a second identifier claimant. At terminal, cleanup performs a complete scan of the
incarnation's PUBREL subject, discharges affine proof before disposing every valid
same-nonce canonical or duplicate record, rereads the slot's freshness fence, and only
then exact-deletes it. It also requires the named source to be non-reofferable for every
terminal slot, not only one whose `Retired` bit is already set. The phase itself is durable
evidence that the payload is past PUBREC; a crash may have landed that phase but not the
later retirement mark, and deleting the slot in that window would let a live source be
sent again. `Complete` and `Lost` are distinct—the latter never licenses reaping a
POSSIBLY-ATTEMPTED PUBLISH-phase exchange, though a PROVEN-UNSENT one it does, on the
marker's evidence rather than the source's—but after PUBCOMP both mean no source can be
re-offered. A live or
unknown source, incomplete scan or failed disposal keeps `pubrel_terminal`.

**Every mutation of a slot goes through one gated path.** `casInflightSlot` loads the
record, proves the occupant is still this exchange, applies the phase gate, mutates
only the caller's own fields and CASes at the sequence the load returned. Rebuilding a
record from remembered arguments would silently drop every field the rebuilder did not
know about, and once a register carries a phase and a canonical record identity that is a
defect rather than a shortcut.

The destructive gate is phase-aware. `Retired` remains what the schema says it is: a fact
about source suppression, not a second encoding of the slot phase. An exact stored PUBREL
is what lets recovery complete `publish → pubrel_ready`; once that explicit phase lands,
delete-complete, delete-never-transmitted and same-source replacement all refuse it.
Cancellation writers load first and may set only their own bit while the current slot is
still PUBLISH; a create-only pending cancellation that loses its first CAS likewise rereads
and refuses to retarget past PUBREC. Consumer teardown uses that cancellation disposition
so a same-exchange rewrite is tombstoned rather than mistaken for another owner's completed
work. The no-resident-session affine sweep applies the same phase rule—absence of a local
object does not make an explicitly past-PUBREC owner disposable.

Deletion is **subject-addressed, identity-authorized and freshness-fenced**, and those
are three separate requirements. The subject is the address
([issue #38](https://github.com/nberlee/mqtt-nats-broker/issues/38)); the exchange nonce
and source authorize; and the observed sequence is a CAS-version check asking whether
the record has moved since the caller decided. A rewrite means a concurrent operation
re-targeted this exchange and reinstalled memory around it, so a stale terminal
continuation **preserves** the record — deleting it would remove the only durable
evidence needed to reconcile that memory once the source completes.

A DUPLICATE PUBREC — the client retransmitting because it never received the PUBREL
([MQTT-4.3.3]) — is recognised by the absence of a `pendingPublish` entry beside a live
`pendingPubRel` one, and it is ANSWERED with a NAK on that stored PUBREL's own delivery.
Two failure modes bound the handling. Calling `trackAsPubRel` again overwrites the live
entry with an empty placeholder, leaving the handler with no source and no exchange
identity, refusing the store and terminating the connection on a legitimate duplicate.
Returning silently instead leaves the client waiting for `AckWait` — a configurable
interval, and at a Receive Maximum of 1 the session's whole outbound QoS 1/2 stream
stalls behind that one exchange. The NAK re-offers the record at once so the ordinary
delivery path retransmits it with its fencing, send holds and acknowledgement debt
intact, which writing a PUBREL from the read loop would bypass; the branch first records
the answer as owed (`owePubRelAnswerLocked`), so that re-offer is not absorbed as a
resend (see "A transmission is not repeated on the connection that may hold it"). In the
window before the first delivery attempt the entry has no ack subject yet, and `sendMsg`
declines an empty subject, so the placeholder needs no special case.

A stored PUBREL's headers are decoded as ONE shape, by `mqttDecodeStoredPubRel`, and no
field of it authorizes anything until every field is legal. That includes CARDINALITY and
exact parsing, because the individual header parsers are deliberately lenient for their own
callers: `mqttParsePubRelNATSHeader` discards `strconv`'s error, so `Nmqtt-PubRel:65536`
came back as 65535 — a plausible identifier that is not the one the record names — and
every one of these headers takes the first occurrence, so a record carrying two identifiers
or two source-correlation pairs was accepted with the reader silently choosing one. Both
are refused here rather than resolved by an arbitrary rule, which is the same answer a
duplicate member gets on the register. The identifier must be present
and nonzero, the exchange owner must be valid, and a source correlation may be absent,
but a PARTIAL one is refused rather than read as uncorrelated.
The affine reference is deliberately not a
clause: a malformed one does not stop the record being transmitted, since the client is
owed the PUBREL, but it does stop the record being acknowledged away, so it travels as the
tri-state it is and the caller that needs it decides.

The identifier clause is load-bearing. Drain recovery indexes the stored PUBRELs by
source and requires the record's identifier to equal the one the intent persisted; a
mismatch is treated as no record, so the exchange recreates its own. Confirming on source
plus owner alone would let a record naming the right source and the right exchange under a
**foreign** identifier confirm the intent, finalize the claim and acknowledge the source
while the client's original exchange had no PUBREL and no evidence left to recreate one
from.

**Both** readers of that question ask it, and the second one is not redundancy. PUBREL
delivery is asynchronous: the restore gate opens before the PUBREL consumer is installed
and before drain recovery runs, so the same record can reach the delivery callback first,
and the delivery-side gate checks the identifier too. The gate is WITHHOLDING, not
refusing-and-acking, because the record may be the only copy of whatever it does prove
and `AckWait` re-offers it.

**The resume scans the PUBREL records AFTER every batch of its initial register
enumeration, never before
([issue #101](https://github.com/nberlee/mqtt-nats-broker/issues/101)).** A
stored PUBREL is evidence ABOUT a register, so an absence of one may only be read against
a register the pass observed EARLIER than the scan. Read first, the scan answers "is there
a record for this exchange" from a moment before that exchange's own register was looked
at, and three consumers act on the answer: route B (a `publish` slot plus a present exact
record), the completion verdict for a `pubrel_ready` slot, and the retired-ready custody
test. Read early, the completion verdict would reason away a PUBREL a peer stored in
between and delete it before the client received it, route B would retransmit a payload
the client has already answered, and the custody test would leave predecessor custody
standing, which admission refuses forever.

This is the ordering the marker phase already states for its own evidence — the register
enumeration runs first and the per-exchange evidence second, never the other way round
(N-5.6).

What the ordering does NOT establish, because a stronger reading of it is false. The scan
is a forward cursor over PRESENTLY RETAINED records, not history, so a record created and
deleted before the cursor reached it is absent from it — which is exactly the supported cut
the completion verdict exists to reap. And it excludes no FUTURE store: a body the pass
adopts LATER, from a custody contest's authoritative reread, is newer than the scan and
therefore takes no verdict from it. Positive terminal authority — a phase this broker
durably wrote — remains
[issue #100](https://github.com/nberlee/mqtt-nats-broker/issues/100)'s
obligation, not this one's.

**A contest's OWNED result is routed by the body it ADOPTED, not by the bucket the walk
sorted the record into
([issue #101](https://github.com/nberlee/mqtt-nats-broker/issues/101)).** The
claim contest's moved-and-ours arm adopts the reread
whole, and its withheld arm intercepts only action states and terminal — so a slot a peer
re-phased `publish -> pubrel_ready` between the walk and the landed CAS comes back OWNED
carrying a past-PUBREC body. Routed on the pre-contest bucket it would become an ordinary
PUBLISH register (the apply install does not inspect slot state), and a source still able
to re-offer would have its `cpending` mapping restored too — re-sending the payload of an
exchange the client had already answered with PUBREC.

The rule is a property, not a site list:

> Every recovery operation that replaces a classified register with an authoritative
> returned body determines its subsequent disposition from that body's phase and
> suppression flags before allowing PUBLISH grouping, send-state derivation, or
> installation.

`mqttSplitNewlyRetired` states the retirement half of this; `mqttSplitAdoptedPastPubRec`
supplies the phase half at the two shared contests and the plain-QoS 2 contest, and the
plain-QoS 2 contest applies the retirement half too. What each site actually routes is
established by BEHAVIORAL regression, with targeted mutation kills over the repaired
routing and ordering cases; it is not established by static inspection. Both questions
are asked there because that site selects its candidates on `publish` AND not-Retired AND
not-Cancelled, so either can have moved under the contest; a `Retired`/`publish` body
takes the retirement path — a non-actionable reservation and source suppression — and is
never given an invented `pubrel_ready` transition, while Retired-and-Cancelled goes the
same way because retirement dominates cancellation and the contest's pure-cancellation
branch does not consume it. The two past-PUBREC contests satisfy the rule through their
own retirement refresh and explicit terminal/ready routing; an AST check keeps a reviewed
inventory of the five DIRECT call sites, requires each to name a behavioral test that
exists, and refuses any reference to the contest or a wrapper that appears outside a
direct call — a method value cannot be inventoried, so it fails closed rather than being
resolved. **That check is a review prompt, not a proof**: it does not establish routing
correctness, and it does not discover a route reached through arbitrary indirection,
because "no route can be added unseen" is a dataflow property and Go indirection is not a
syntactically enumerable class.

A split-off adopted body joins the POST-contest past-PUBREC reservations. It keeps its
adopted body, sequence and lineage; it gains source suppression where
`mqttInflightSourceMayReoffer` holds — live and unknown, never merely "not complete", since
a lost source can never be re-offered; it is NOT re-contested, custody being already
established and the contest having no own-claim fast path; and it takes no completion
verdict, because the only evidence available predates its adoption. A body whose record
this pass cannot ask about is OWED. The next resume observes it as `pubrel_ready` in its own
initial register load, where the scan is newer than the observation and the verdict is
legitimate — so a genuinely finished exchange is reaped there, PROVIDED its source proves
complete. A lost or unknown source retains the reservation, which is a held identifier
rather than a lost message, and is the conceding direction.

The **scan does not filter**, and that split is load-bearing. `scanPubRelRecords` returns
every record with its own decode verdict attached, because the dispositions genuinely
differ: a reader that would DERIVE something — register recovery suppressing a source as
past PUBREC, drain recovery confirming an intent — skips an unsupported record, while the
affine-proof walk and the generation teardown must SEE it, since their question is what
evidence is about to be destroyed with the consumer that retains it.

**Seeing it is not acting on it.** An owner-less record carrying a well-formed affine
reference must not resolve an assignment, record `PubRecProven`/`AffineDone` or reap the
claim, which would suppress or retract a real loss on evidence nothing can attribute. Each
of the four consumers states its own disposition: register recovery and drain recovery
SKIP, the proof walk returns INCOMPLETE (the record may be the very proof it was looking
for, so no loss may be inferred either way), and the teardown reports it and destroys it
with its consumer. A guard requires every consumer of the scan to consult the verdict; it
catches an absent check, and the behavioural tests catch a disabled one. The scan never
drops a refused record, which would make the teardown destroy an affine PUBREC proof
unread while reporting nothing, and the decode fills every field before returning its
verdict: a verdict describes a record, it does not license handing on an undescribed one.

A stored PUBREL carries a **mandatory** `Nmqtt-Q2Owner` header naming its exchange, so
it is evidence about one exchange rather than a claim on an identifier. Absent or
malformed is an unsupported persisted shape and is refused. A retained QoS 2 exchange's
PUBREL is never stored on `$MQTT_out`: it is acquired on the retained register and
written from its canonical record (`emitRetainedPubRelOnce`). A stored PUBREL whose owner
slot is absent is therefore refused and left unacknowledged whatever its shape.

A drain's past-PUBREC intent carries the same identity on the session record, as its
`OwnerNonce`, and it is validated before the intent is saved. An intent restored WITHOUT
one names no exchange, so nothing may act on it and nothing may take its place.

**A drain HOLDS its sid while it carries a past-PUBREC intent at all**, and the two reasons
differ only in how they end. `drainSidHoldLocked` is the one question every path that would
occupy a sid asks:

| hold | when | released by |
|---|---|---|
| unusable identity | a restored intent with no identifier or no owner nonce — a shape this broker cannot write, so it exists for records from elsewhere | an operator removing the record; no resume repairs it |
| past-PUBREC intent | any `st.intent`, unqualified | the drain's own **retirement** |

The intent hold is [issue #96](https://github.com/nberlee/mqtt-nats-broker/issues/96),
and it is unqualified deliberately. Adoption removes the drain from both maps and drops
its whole per-sequence state, after which the delivery callback — which finds a drain
through `drainByDur` — no longer suppresses the still-unacknowledged source, and AckWait
re-offers it as a **fresh PUBLISH of an exchange the client has already answered**, on a
different identifier because PUBREC removed the original `cpending` link. The two narrower
predicates are wrong, and `drainSidHoldLocked`'s comment records both counterexamples:
qualifying the intent with `claimed || unclaimUnconfirmed` misses a finalized intent whose
source acknowledgement was lost, because `finalizeDrainDelivery` clears that guard before
the fire-and-forget ack; hoisting the same test to drain level misses it again at the last
outstanding sequence.

**The hold's release is retirement, so retirement has to be reachable.** A drain is
retired when it is DURABLY empty — no sequence `claimed` and none `unclaimUnconfirmed`,
so a teardown never runs on a removal whose outcome is unknown — and ownership is proven
through `sess.drains[sid]` rather than through `drainByDur`. That last point is what
makes the hold releasable at all: `restoreDrains` deletes the `drainByDur` entry when a
delivery subscription fails to restore and keeps the sid mapping, so a `drainByDur`-keyed
guard could never retire such a drain and its filter would be refused for the life of the
session. Reconciliation sweeps for retirable drains **twice** — once before its early
return, catching one that was already empty on entry and therefore yields no pruning
plan, and once after its save, catching one its own pruning just emptied. Both keep the
barrier `skip` exclusion.

**What the hold does NOT establish, and what retirement adds.** The hold closes the
**adoption** route to the duplicate PUBLISH
([issue #96](https://github.com/nberlee/mqtt-nats-broker/issues/96)); the disposal route
is closed by retirement itself. `retireDrainLocked` sets the delivery subscription's
`closed` flag together with the map drop under one `sess.mu` hold, so a callback
dispatched before retirement cannot pass its checks afterwards and reach ordinary PUBLISH
processing, and the retired drain's consumer is handed to the retirement owner
(`disposeRetiredDrainConsumer`) rather than deleted inline. Its residual is stated in
`docs/CONFORMANCE.md`, "UNSUBSCRIBE completes what it started".

**A hold refuses the whole filter, not the sid, at BOTH callers.** The preflight is in
`processSubs` and in fork repair's `applyGrantChangeLocked`, before repair mutates the
membership and option maps: otherwise a wildcard with a usable main drain and a
quarantined companion would report the filter applied — main adopted, companion refused —
and the accept save would persist a live filter whose drain obligations it no longer
carried. Refusing the whole change is the right disposition, because a half-applied
filter loses obligations PERMANENTLY while a refused one loses only the candidate change.
It is **not** a convergence: `mergeForkedGrantLocked` records the filter as a conflict
and completes, so once the accept save lands the capsule no longer authorizes that merge
and no resume retries it — the client must re-issue the operation. That cost is stated in
`docs/CONFORMANCE.md`.

A wildcard such as `foo/#` owns a main sid and a level-up companion, each with its own
consumer and its own drain, and a per-sid refusal would adopt the usable one before
failing on the other — leaving an adopted drain that the per-filter failure cleanup does
not put back and that the next successful save drops, obligations and durable identity
together. So every sid the filter covers is checked before any of them is touched, and a
SUBSCRIBE naming a held drain is answered with a failure code for that filter.

At fork repair the two holds refuse **different rows**, and the split is the difference
between "nothing may take its place" and "nothing may destroy it". An unusable identity
refuses every row, unchanged. A past-PUBREC intent refuses only the rows that destroy the
drain — `live`, where adoption erases it, and `absent`, where the drop does — while the two
`draining -> draining` rows preserve the survivor's drain either way and are therefore let
THROUGH the preflight — after which each keeps its existing disposition: the equal row
succeeds, and the differing row remains the conflict it already was.
Refusing every row instead would abandon repairs for a drain nothing was going to touch.
The refusal is **not retried**: `mergeForkedGrantLocked` counts it as a conflict and the
merge completes, so once the accept save lands the capsule's anchor no longer authorizes
another merge. That cost is stated in `docs/CONFORMANCE.md` rather than claimed away.

The register's `state` is mandatory and is **never defaulted**: reading an absent state
as `publish` would license a PUBLISH under an identifier already past PUBREC. Legality
is decided by one validator (`mqttValidateInflightShape`) rather than by each reader,
because classifying owner state at the point of use never closes the set of legal shapes.

That validator sits behind **two** boundaries and no other code path reaches a persisted
register without crossing one of them: `storeInflightCAS` for every write, and
`mqttDecodeInflightRecord` for every read. The read boundary also closes the SCHEMA, so a
record carrying any field this broker does not define is unreadable rather than partially
interpreted: naming the keys to reject closes exactly the set someone guessed in advance,
where closing the schema covers the ones nobody thought of.

**`DisallowUnknownFields` is not enough to close it.** `encoding/json` matches member
names case-insensitively and permits duplicates with the last value winning, so
`{"state":"pubrel_ready","state":"publish"}` and
`{"STATE":"pubrel_ready","state":"publish"}` both decode to an ordinary `publish` record
while carrying an unsupported state — the exact reading that licenses a PUBLISH under an
identifier already past PUBREC, and indistinguishable downstream from a legitimate
record. So the decoder walks the object's keys itself: each member name must be a field
this broker defines, spelled EXACTLY, and appear at most once. The permitted set is
derived from the struct's own JSON tags by reflection, never from a hand-maintained list.

Trailing content is refused by `json.Unmarshal`, which is why the typed decode uses it
rather than a `json.Decoder`. `Decoder.More` is the wrong instrument — it answers "is
there another element in this array or object", so it returns false when the next byte is
`]` or `}`, and a record followed by a stray closing delimiter would be accepted. The key
walk carries no second trailing check: two mechanisms stating one fact is how a reader
and a writer come to disagree.

The read boundary is a boundary rather than a check because `mqttSlotAdmitsDisposition`
and the generation teardown authorize irreversible work — a delete, a claim release, a
consumer removal — from a decoded body, and enumerating the destructive readers is the
defect. So there is exactly one decoder and an AST guard
(`TestMQTTInflightRecordsAreDecodedThroughOneAPI`) keeps it the only one. An illegal shape
is UNREADABLE, which every caller already had a conservative path for: retain the record,
reserve the identifier, prove nothing from the body.

PUBREL admission, the durable action claim, route B, the terminal states and the
withheld-action recovery outcome are implemented together. Recovery refreshes custody
for quiescent, live, unretired and uncancelled QoS 2 slots, plus the narrow retired-ready
population for which a present PUBREL record names the exact exchange. The latter is still
actionable—the client is waiting for PUBREL—where a retired flag by itself is not authority.
Active actions retain the custody under which they were acquired, and terminal cleanup is
custody-agnostic.

**Custody withheld at recovery is repaired at admission, not by a background worker.**
A slot that was mid-action when a successor resumed keeps the predecessor's claim after
that action drains: the drain clears the action fields and nothing re-runs the pre-CONNACK
refresh for a connection that is already up. Admission would then refuse the exchange on
every redelivery. So when a stored PUBREL passes every admission condition EXCEPT custody,
the admitting broker moves custody itself, on that delivery, under five conditions: every
other check passed; the standing claim is non-empty and another incarnation's; the slot is
quiescent; this object is provably the current accepted incarnation bound to this
connection; and the standing claim's sequence is strictly older than the proven acceptance.
The CAS carries the exact custody tuple just observed, so a successor that transferred in
between wins. It is attempted at most once per delivery — the retry loop is the consumer's
own re-offer, since a refused PUBREL is never acknowledged and the PUBREL consumer has no
delivery limit.

**A transfer grants custody and never transmission.** The action CAS still has to be
acquired afterwards, and the acceptance fence below still has to pass.

**The transmission fence: `action CAS -> acceptance proof -> send bookkeeping -> socket
write`.** Acquiring an action proves no other holder may act on the exchange; it does not
prove the holder is still the session's current accepted incarnation, because a successor
can commit its acceptance while this broker sits between acquiring and writing. So a proof
runs after the acquisition — the head of `$MQTT_sess` must be this object's own
acknowledged write, by exact stream sequence AND write identity, with no uncertain
sequence and the connection still bound — and a non-current outcome sends nothing and
drains the action. The proof is taken BEFORE the send section, so a refusal opens no send
token, fills no acknowledgement subject and performs no ordered handoff.

That proof is three-valued on purpose. A transient read failure is INDETERMINATE, never
displacement: the fence refuses on anything but current, while the custody repair simply
declines and waits for the next re-offer, so one failed read cannot abandon a repair or
manufacture a takeover. A head record NEWER than ours is also indeterminate rather than
foreign, because a save of ours is committed before its response is adopted and carries a
freshly minted write identity in that window. The window this fence narrows is the
acquisition-to-write interval; it does not close it, and a successor accepting between the
proof and the write still transmits that exchange's own PUBREL under its own identifier,
which the client resolves with PUBCOMP.

**The claim ordering is enforced by every custody writer, before the first write.**
Recovery's contest re-compares only after a CAS fails, which covers two writers racing one
tuple but not two arriving in sequence: a newer owner can take custody, and a paused older
resumer would then overwrite it with a first CAS that meets no conflict. So a record
carrying another incarnation's claim at a strictly newer acceptance sequence is refused
before any write. Strictly newer, because accept saves are what order two owners and the
record CAS makes every accept sequence unique; equality between two different claims is a
state acceptance cannot produce. A claimless record, and a claim whose sequence is zero
(its writer had no confirmed record), are not evidence of a newer owner and are left to
the ordered contest.

**A required terminal advance that cannot be resolved refuses the resume.** Recovery
proves a past-PUBREC slot finished, reserves its identifier and advances it so the delete
becomes legal. The advance's outcome is read back and classified: terminal or provably
absent means it is done; a live action or another exchange means it was never ours; and a
failed, unreadable, unattributable or indeterminate observation is UNRESOLVED, which
returns an error through the pre-CONNACK refusal rather than accepting a connection whose
identifier stays charged with nothing left to retry it, which would turn a finite storage
failure into a permanently consumed Receive Maximum slot on a session that looked healthy.

An acknowledgement that cannot be confirmed needs one more thing. The source may still
be pending, so JetStream will re-offer it — and its payload is past PUBREC, so sending
it again is a duplicate. The source is therefore **retired**: the next delivery attempt
of it is acknowledged (with confirmation, under that attempt's own reply subject) and
discarded rather than delivered, which both suppresses the duplicate and settles the
message.

The fact is recorded against the **source**, not against the packet identifier, and that
distinction is the whole design. Re-establishing the source's link to its identifier
would make the ordinary in-flight guard suppress the redelivery — but only until
PUBCOMP, because PUBCOMP removes the pending-PUBREL entry that guard tests. From then on
the payload of an exchange the client has already *completed* would simply be re-sent. A
fact about the source outlives the identifier's bookkeeping; this is the same shape the
affine path already uses (its claim's `AffineDone`) and for the same reason.

It is recorded in **both** places, in that order: in memory first, because the PUBREL
whose delivery is already in flight can bring a redelivery at any moment and the
suppression has to be in place before this path spends a round trip; then on the
register, as a `Retired` mark written by a CAS at its exact sequence. The durable half is
not optional. Without it the next resume sees an ordinary PUBLISH-phase register over a
still-live source — indistinguishable from a delivery that never reached PUBREC — and
re-sends a payload the client has already completed. Leaving the source deliberately
unacknowledged is precisely what makes that window reachable.

Recovery closes the crash cut before that mark: any slot whose durable phase is already
past PUBREC is itself sufficient to install the in-memory suppression before source
interest opens, and recovery then writes the missing `Retired` mark at the custody-
refreshed sequence. Terminal cleanup retains the slot while the source can still be
re-offered, so neither PUBCOMP nor recovery can erase the last durable proof first.

That mark is not best-effort either, and the reason is worth following. While the
exchange's **PUBREL record** exists a restart is safe whatever the register says, because
recovery reads register-plus-PUBREL as "past PUBREC" — and converts it into the mark it
could not write earlier. So there are two pieces of durable evidence, and the rule is
simply that the second is not destroyed before the first exists: a PUBCOMP does **not**
acknowledge its PUBREL away while the retirement it covers is not durably recorded. The
cost of withholding is a PUBREL redelivery, which [MQTT-4.4.0-1] makes legitimate and
which the client answers with another PUBCOMP — bringing the broker back to retry, paced
by AckWait. Persist before ack, the same rule a drain follows.

The source is left unacknowledged at PUBREC rather than retried best-effort: a retry that
landed would settle the message but strand its retirement, since nothing else would drain
it. One discarded redelivery settles the source, releases the retirement, and deletes the
register.

The invariants, in the order they matter:

- **Persist before send.** A PUBLISH under a new identifier goes on the wire only
  after its register is confirmed at a sequence. Between allocation and confirmation
  the entry is *unsendable by anyone*: a concurrent redelivery declines it, the resume
  NAK path skips it, and a drain does not enrol it. A definite store
  failure releases the identifier and sends nothing, which is safe precisely because
  nothing could have sent it. An ambiguous store is resolved by re-reading the subject
  and matching the nonce, never by the shape of the response. This is also what makes
  a superseded broker's late register write inert: an identifier the client can be
  holding implies a confirmed register, so it implies the next broker's scan sees it.
- **Reserve before interest.** On resume every identifier named by a register or by a
  PUBREL record is reserved *before* any source interest exists — the barrier runs ahead
  of the CONNACK, both because a client may publish the instant its CONNACK lands and
  because the drain barrier stores PUBRELs under recorded identifiers that must already be
  reserved. A fresh allocation therefore cannot mint an identifier an unreplayed PUBREL
  still owns.
- **An incomplete identifier space withholds allocation, not the connection.** The session
  stops *allocating* new identifiers while everything else keeps working: QoS 0 flows,
  reserved exchanges complete, and drained PUBRELs are still recreated under their
  recorded identifiers. Allocation is the only operation an unknown space makes unsafe,
  and a withheld QoS 1/2 delivery is redelivered by AckWait exactly as one withheld at the
  in-flight cap is. Three conditions trigger it, and they are one condition in different
  clothes — the identifier space cannot be fully accounted for: a walk that could not
  complete (identifiers may be in use that were never seen); a register whose body is
  unreadable (the identifier is known, the delivery that owns it is not); and two
  registers naming one source on different identifiers (both identifiers are known, but
  which one the client holds is not, because a stream sequence orders the *writes* and not
  the sends). In each case reserving identifiers is necessary but not sufficient — what
  stays dangerous is issuing a new one, or re-sending a source under a guess. A session
  discard lifts the restriction along with the incarnation whose space it protected.
- **Absence is proven, not inferred.** A register is dropped only on positive evidence,
  of which there are two kinds and neither is an inference from a missing record. The
  SOURCE may be provably finished — acknowledged, or authoritatively absent while the
  consumer that would have delivered it still exists. Or the MARKER may prove the PUBLISH
  never went out (on a register carrying no output token; a recovered token beside it
  makes the register possibly attempted,
  [issue #90](https://github.com/nberlee/mqtt-nats-broker/issues/90)), which
  licenses the drop over a source
  that is merely gone as well as one
  that finished
  ([issue #104](https://github.com/nberlee/mqtt-nats-broker/issues/104)),
  because the client holds nothing under that identifier either
  way. A source whose *consumer* is gone is still not "complete": that delivery was lost
  rather than finished, so a POSSIBLY-ATTEMPTED exchange over it keeps its identifier
  reserved — the client may still hold it. The same rule covers a record
  whose *body* is unreadable: its subject still names an identifier this incarnation
  wrote, so the identifier is reserved and the record kept, rather than deleted as
  uninterpretable. Reading "I cannot interpret this" as "nothing is in flight" is how
  an identifier the client is holding gets handed to a second message — and because
  such a record's *source* cannot be identified either, it additionally makes the
  identifier space incomplete (above).
- **QoS 1 and pre-PUBREC terminal paths delete the register** at its exact sequence:
  PUBACK, a failed PUBREC, Message Expiry, Maximum Packet Size, and a pre-PUBREC consumer
  teardown that abandons a started delivery. A failed delete costs a stale record that the
  store path's reconcile, the next resume scan, or the orphan sweep removes; it never wedges
  an identifier. **A QoS 2 exchange PAST PUBREC is different**: the owner slot lives the
  whole exchange
  ([issue #94](https://github.com/nberlee/mqtt-nats-broker/issues/94)/
  [issue #95](https://github.com/nberlee/mqtt-nats-broker/issues/95)). The
  PUBREL store does not delete the register — it advances
  the slot to `pubrel_ready` — and a past-PUBREC teardown, an active action and an
  indeterminate terminal cleanup all deliberately PRESERVE the slot. Its one delete is at
  terminal cleanup after PUBCOMP (or a proven-finished recovery), addressed through the slot
  the exchange carried; an indeterminate cleanup keeps the identifier reserved and retries.
- **A surviving register is assumed client-held unless it proves otherwise.** Two very
  different things can leave a register behind: a delivery that really went out and
  whose consumer was later destroyed, and one this session gave up — an allocation
  withdrawn before it was ever sent, or a transmitted delivery whose consumer the
  session abandoned. The first must keep both its identifier and its Receive Maximum
  slot: that limit bounds what the *client* is holding unacknowledged, and a consumer
  disappearing proves nothing about the client, so a session stuck this way is a lost
  message being reported honestly, not an accounting bug. The second must keep neither,
  and what tells them apart is durable evidence with two homes. On the register itself:
  a **cancellation tombstone**, written when the record's deletion could not be proven.
  On the session record: a **void-register verdict**, the register's NONCE in
  `VoidedRegs`, staged by the same transaction that removes the consumer's
  membership. The persisted key is `voided_regs`: the set holds verdicts for
  transmitted deliveries as well as cancelled allocations, so it is named for the
  verdict, not for the cancellation.
  Since [issue #90](https://github.com/nberlee/mqtt-nats-broker/issues/90)
  neither is non-transmission evidence on its own: recovery frees
  the identifier of a register either one names only while the allocation's unsent marker
  stands and no output token is outstanding on the register; any other such register is
  possibly attempted and is restored or reserved (and a restoration retires the verdict as
  superseded).
  A THIRD proof reaches the same conclusion by a different route: an unsent
  **marker** still naming a register whose source can never be re-offered. It
  needs no tombstone and no verdict, because the marker's confirmed delete
  precedes any write, and it is what covers the ordinary case of a consumer
  that simply went away ([issue #104](https://github.com/nberlee/mqtt-nats-broker/issues/104)).
- **The verdict is keyed by nonce, because a nonce is minted once and never reused.**
  Every other candidate identity is recycled: a teardown frees the packet identifier for
  immediate reuse, subjects are reused within a generation, and a shared group durable's
  name is reused for as long as its incarnation stays live, so a rejoin under a live
  incarnation returns the same name (a retirement followed by a new join changes it) — a
  verdict scoped by any of those eventually condemns a genuine later delivery, or
  resurrects an abandoned one. The nonce is minted with the ALLOCATION, one step ahead of
  the store that writes it, so a cancellation that lands while the CAS is still on the
  wire has something immutable to name. A verdict is removed only against proof: the
  register's confirmed deletion, its tombstone landing, or a cancellation settled before
  any CAS was ever issued — the one place absence is provable. Since
  [issue #90](https://github.com/nberlee/mqtt-nats-broker/issues/90) there is a fourth:
  recovery's acting restoration of that allocation as possibly attempted, which supersedes
  the verdict's "never transmitted" (`retireSupersededVerdictLocked`). A scan that fails
  to FIND the register deliberately keeps the verdict, because scan-time absence cannot
  rule out a superseded broker's create-only CAS landing late; kept, the verdict is
  self-healing — the scan that finally sees the register deletes it and retires the
  verdict then, including a register found already TOMBSTONED, which is proof in hand
  rather than an absence question. Proof-keyed retirement is also what keeps `VoidedRegs`
  bounded across a client that subscribes and unsubscribes forever; the stated residual is
  one nonce per crash that lands between a register's confirmed deletion and the very next
  session save, since only a fence against a superseded broker's late CAS could license
  retiring that verdict on absence, and a time-based fence would rest a correctness
  invariant on a timing assumption.
- **Its durability is a tracked revision, not an assumed save.** The verdict is often
  recorded by a delivery goroutine while the UNSUBSCRIBE that caused it holds the record
  fence, and that transaction may already have marshalled its record — so the addition
  is refused its own save *and* missed by the save that does happen. A revision counter
  pairs what the set is with what the record provably carries, and every convergence
  point (the packet tail, each register store, each resume, and the settlement of an
  ambiguous save — which re-attempts the very bytes that marshalled the verdict and
  credits the revision they carried) retries until the two agree. Each verdict additionally
  carries the revision of its own insertion, because "the record carries the set" is a
  claim about a MARSHAL: a landed save proves durable exactly the verdicts recorded at
  or before the revision it captured, and a release keyed on membership alone would
  treat a verdict a concurrent teardown added mid-save as proven.
- **A consumer teardown writes the tombstone itself, and holds the identifier while it
  does.** The session record is the wrong home for this fact on the generic teardown
  paths (a QoS downgrade's deferred consumer delete, a forced shared leave, a shared
  release): each runs AFTER its packet's save, so an intent recorded there may not reach
  the record for a while. A tombstone at the register's own subject needs no fence and
  no packet, so it is durable exactly when it has to be — which is before the consumer
  that would classify the register's source is destroyed. The identifier stays RESERVED
  across the in-flight store rather than being freed at once, because a new delivery
  could otherwise take it and write its own register at the same subject, and nothing
  would then tell that record from the tombstone. The write is create-only first and a
  replacement at the exact sequence its own nonce is found at; a foreign occupant is a
  failure, never a success. And because such a tombstone can outlive its owner — where
  the teardown wins the race, the store returns without ever writing — the next
  allocation of that identifier REAPS a cancelled occupant instead of refusing it. A
  record that says "never transmitted" cannot be holding an identifier. (Since
  [issue #90](https://github.com/nberlee/mqtt-nats-broker/issues/90) that
  tombstone is a pending fence reaped by its written provenance, `cancel_origin:
  pending-create`; any other cancelled occupant is decided by its unsent marker. See
  "One door".)
- **The cancellation goes in the write that removes the membership.** Recording it in
  the teardown instead cannot be made equivalent, and keeping the consumer does not
  redeem it: once the membership is gone there is ordinarily no subscription left to
  redeliver through, so a register that lands afterwards holds its identifier and its
  Receive Maximum slot for the life of the session whatever becomes of the durable.
  (A QoS 0 downgrade that converts its consumer into a **drain** is the one case where a
  subscription does survive the membership — the drain's — and the rule still holds
  there, because the cancelled allocations are the ones that were never transmitted and
  the drain is owed only what was. Their tombstones ride the same write either way,
  since the void verdicts are serialized into every record.) — under a
  Receive Maximum of 1, a session that can no longer deliver at all. So every
  transaction that removes a consumer's membership (an UNSUBSCRIBE, a QoS downgrade,
  a 3.1.1 forced shared leave, a SUBSCRIBE rollback) withdraws
  that consumer's in-flight registrations first, and its own save carries both facts.
  The drained sids are exempt because stageDrain already did it and their consumer
  survives. What the teardown's own purge then returns is owed whatever its history: a
  register it may settle (one whose send section was still open at the staging and has
  since ended unsent, for example), or an allocation whose register store is still in
  flight. The latter can postdate the staging only where the staging closed no delivery
  (the forced leave); behind the barrier below it cannot. Its tombstone is attempted, and
  an unsecured one keeps its identifier reserved and leaves the obligation to the
  convergence points. A plain or shared teardown releases the consumer to its retirement
  owner anyway, since keeping an unreferenced durable nothing reaps makes no identifier
  recoverable; the forced leave instead releases no group consumer until its ownership is
  settled and every staged void verdict is durably credited.
- **The delivery barrier comes down before the snapshot.** Staging is only a moment in
  time otherwise: the delivery callback stays live until the packet commits, so a
  message arriving after the snapshot allocates an identifier whose cancellation misses
  the write that was supposed to carry it. Marking the doomed consumer's delivery
  subscription closed first — under the same lock the snapshot is taken with, and the
  same lock the callback tests it under — is what makes the snapshot complete rather
  than current. A rollback lifts the barrier again, because a packet whose write did not
  land leaves those subscriptions the client's. Two details of that reversal are
  load-bearing: it is scoped per FILTER, because one filter of a SUBSCRIBE can fail
  while the packet succeeds and its membership then survives unchanged; and both halves
  of a multi-level filter go through the same staging helper, since the level-up
  companion is a consumer in its own right.
- **A teardown's register removals walk one durable ladder.** Most register deletes may
  be fire-and-forget, because the record left behind names a source that stays live and
  classifiable — the store's reconcile, the next resume, or the orphan sweep removes it.
  A consumer teardown breaks that premise on purpose: it is about to delete the very
  consumer that would classify those sources, after which a surviving register is
  deliberately not read as complete. So its removals run BEFORE the consumer goes and
  walk a ladder whose rungs are ordered by strength: (1) the confirmed delete, (2) the
  cancellation tombstone at the register's exact sequence, (3) the nonce verdict
  persisted with the session record. A proven rung ends the story and forgets the
  verdict; the first two rungs share a storage domain (`$MQTT.inflight.`) and usually
  fail together, which is exactly when the third matters. The one exception is a
  **retired** QoS 2 source: `Retired` proves that the source crossed PUBREC, not that the
  slot reached an explicit past-PUBREC phase or that PUBCOMP arrived. Consumer teardown
  removes the now-unneeded source suppression but does not queue that slot into the raw
  never-transmitted ladder; deleting or tombstoning it would falsely license identifier
  reuse. A present exact PUBREL lets recovery complete the durable phase handoff; without
  one, recovery keeps a known, non-actionable identifier reservation without inventing
  `pubrel_ready`.
- **A withdrawn identifier is released only settled AND proven.** The reservation a
  teardown leaves on a cancelled allocation guards two different hazards, and both
  release conditions are load-bearing. Until the original store SETTLES, the identifier
  is not free even with a durable verdict: a new allocation could take the subject, reap
  what it finds, and then race the old create-only CAS onto the same subject. And until
  some rung is PROVEN, a settled identifier is not free either: released with nothing
  durable calling the register void, a crash resurrects it as an ordinary delivery
  holding a Receive Maximum slot forever. The settle points (the store's confirmation or
  abandonment) release on proof — including proof a rung established EARLIER: a securing
  tombstone retires the nonce while the store is still out, and a settle point that then
  parked the reservation pending a save would park it forever, since a retired nonce has
  nothing left to save. A settled-but-unproven reservation is released by the save that
  finally proves the verdict. Release is checked at EVERY edge with one shared
  predicate, because the proofs and the settlement race in both directions: a verdict
  durable before the settle leaves no later save to release (the settle itself must
  recognise the record's proof), and a stream-rung proof after the settle retires the
  nonce and with it the membership a save-keyed release would need (the retirement
  itself must release the settled reservations — through a small nonce-keyed index,
  since retirement runs once per voided register and a pendingPublish walk per nonce is
  quadratic teardown work). And every one of those touches is keyed by the toucher's OWN
  nonce, read under the lock that allocated it: a store can stall across its
  allocation's cancellation, release and the identifier's reuse, and the reservation it
  then finds belongs to a newer allocation whose own CAS is still on the wire — not the
  stale settler's to release.
- **Rollback withdraws verdicts on transmitted deliveries, and only those.** A packet
  whose save DEFINITELY failed keeps its subscriptions, so its transmitted deliveries are
  live and still owe their identifiers — a standing verdict would have the next restart
  free identifiers the
  client holds, the reverse of the bug and a worse one. A CANCELLED allocation is never
  reinstated: nothing was transmitted, the source simply re-offers under a fresh
  allocation, so its verdict stands on every branch.
- **A drained exchange's release accepts both "already absent" answers.** The drain
  persists no register sequence: its finalizer releases the register its packet
  identifier names, by subject and only for an identity-matched occupant, confirmed
  before the claim removal and the ack; a past-PUBREC exchange's slot is instead kept
  for PUBCOMP terminal cleanup
  ([issue #71](https://github.com/nberlee/mqtt-nats-broker/issues/71)).
  That retry must read BOTH authoritative shapes of "the sequence is already gone" as
  success, or a crash between the delete and the claim save would withhold the
  exchange's completion forever.
- **The drain's release is fenced against its own session being cleared, twice.** The
  finalizer captures its drain and sequence, unlocks, and does JetStream work; `clear()`
  meanwhile nils the drain maps, RE-MINTS the generation, and resets the
  packet-identifier allocator. So the incarnation identity is captured in the same
  critical section that proves the captured drain is still the session's — without that,
  a stale finalizer pairs the retired delivery's identifier with the fresh generation,
  and since the release matches on the subject's identifier plus `(Dur, Seq)`, and a
  group durable's name recurs for as long as its incarnation stays live, the FRESH
  incarnation's register is a full match and is deleted while its client may still hold
  that identifier. A **second** check runs after the release and after the record fence,
  because `clear()` can also finish during the release's own round trips, after which the
  fence opens legitimately against the new epoch while every local still names the
  retired drain: the token is released and the delivery withheld rather than undone,
  since the release itself is irreversible. Neither check arbitrates a genuinely LIVE
  owner of the same register — that stays
  [issue #40](https://github.com/nberlee/mqtt-nats-broker/issues/40)'s predicate.
- **The drain re-reads ambiguity under the fence.** Its first read can predate the
  resume census that marks the delivery ambiguous: a retry can read the flag, stall in the
  release, and take the fence once that resume's accept transaction has ended. So the
  flag is read again after the fence opens, and an ambiguous delivery is withheld there,
  before any claim removal, save or acknowledgement
  ([issue #71](https://github.com/nberlee/mqtt-nats-broker/issues/71)).
- **Ownership transfers explicitly, it is never assumed.** Three teardown paths take a
  register out of the ordinary terminal path's reach, and each takes the delete with it.
  A **drained** QoS 2 exchange holds its source claim until its PUBREL is proven, so
  nothing else reaches the delete: the drain's finalizer releases the register its
  packet identifier names, by subject and identity-conditioned, confirmed before the
  claim removal and the ack, and keeps a past-PUBREC slot for PUBCOMP terminal cleanup.
  A **consumer teardown** releases both the
  registers its `cpending` entries name and those of its *retired* sources, which are not
  in `cpending` at all. And an **UNSUBSCRIBE that races a first-delivery register write**
  cancels that allocation rather than skipping it, so the store's own ownership
  revalidation refuses the send instead of putting a PUBLISH on the wire whose tracking
  the UNSUBSCRIBE has just destroyed. A register left behind by any of them outlives its
  consumer, and a consumer-gone source is deliberately not read as complete — so the next
  resume would reserve that identifier. Recovery's marker-proven drop does not rescue
  these: it releases a register whose unsent MARKER still proves non-transmission (standing,
  with no output token outstanding on the register), and a
  cancelled allocation is exactly the shape where that evidence has been consumed. The
  explicit transfer is still what closes them.
- **A surviving disconnect's shared purge derives its targets from the pending state, not
  from the group membership.** The purge exists to drop this session's pending group
  deliveries without acking them, so a resume does not NAK-steal messages AckWait would
  have redelivered to other members. Neither view of the group can name what it has to
  reach. A session restored from its record has the membership but no configs — shared
  consumer configs are deliberately excluded from the persisted `Cons` and rebuilt only by
  subscription restoration, which runs later in the CONNECT than register recovery (and,
  since [issue #54](https://github.com/nberlee/mqtt-nats-broker/issues/54), still before
  the CONNACK) — while register recovery has already rebuilt its pending entries under the
  incarnation-qualified group durable names the registers carry, so a config walk finds
  nothing. A SUBSCRIBE whose rolled-back save definitely failed restores the shared
  membership beside `cons` (see "A SUBSCRIBE rollback restores the shared state it
  attempted"). And a 3.1.1 forced leave and an UNSUBSCRIBE with no config to tear down
  each strand a TRANSMITTED delivery's entries on purpose — the staging records the
  verdict and leaves the entry "for the teardown's purge" — with NEITHER view left naming
  the durable, which is why even the union of the two is not enough. So the purge takes
  every durable named by the maps it is about to remove from (`cpending`, the withheld
  markers, and the retired sources) whose name carries the shared-group prefix. For
  broker-minted state that name IS the protocol fact "deliveries under this consumer are
  group deliveries": the shared names are minted in one place and no other durable class
  can collide with the prefix (plain consumers are hash-and-nuid, PUBREL and
  session-affine QoS 2 copies carry their own prefixes, and a drained consumer keeps its
  plain name). For state restored from a register the name is trusted rather than
  re-derived, the same trust every other restored identity gets. Re-purging an entry a
  removal already voided is idempotent end to end: a known nonce is not re-voided, the
  delete is at the exact sequence, and both release predicates key on the toucher's own
  nonce.
- **Both surviving closes run the purge, and the DEFERRED one runs it as a single
  classified write.** A close whose own record write was unresolved is parked and applied
  later, and that path cannot simply call the purge: the purge's third rung writes the
  session record, and an independent write of its own can land ambiguously — after which
  every later write on the session is refused, including the disconnect time's, with the
  parked action already consumed and nothing left to retry it. The record would then say
  `DisconnectedAt=0`, i.e. connected, while the deadline existed in memory only: the local
  timer fires, session expiry finds the record bumped past its stale sequence and delegates
  to the record, and the record reads as "connected, nothing due" — leaking it until a
  reconnect that may never come. So the deferred close opens the record transaction BEFORE
  its first mutation, stamps the ORIGINAL disconnect time, runs the purge in a form that
  only STAGES (the register-stream rungs, then the nonce in memory), and makes ONE
  classified save carrying both. An ambiguous save needs no continuation at all: the
  deadline and the verdicts are in the bytes it attempted, and the settlement re-attempts
  exactly those, crediting the revision they marshalled; a definite failure keeps the
  in-memory purge and the armed timer and loses only restart-survival of the deadline,
  which is the ordinary close's posture too. The Will's fate is decided on a FRESH clock
  sample rather than the one taken at entry: the branch's rungs and its save are round
  trips, and a deadline that passes during them would otherwise read as still future.
  An already-due Will enqueued into the outbox is cancellable, so a reconnect arriving
  after the deadline could suppress a Will that was already owed — precisely what the
  direct publication exists to prevent. And because the parked action is CONSUMED
  before the discharge runs, the discharge re-checks that the record state is still
  resolved — once cheaply on entry and again with its own fence held, which is the sound
  test since the fence is what serializes writers — and RE-PARKS the untouched action if
  it is not. Holding the ownership gate does not exclude an off-readLoop writer: a
  register store settling between the resolution and the fence acquisition can leave its
  own write ambiguous, and applying the close anyway would have every write refused with
  nothing left holding the original deadlines. The DEFERRED DISCARD branch cannot hold a
  fence across `clear()` — that call ends the record generation and must own its
  transaction — so `clear` performs the late refusal itself: a re-check WITH THE FENCE
  HELD, before the first deletion, releasing without ending the generation because nothing
  was mutated, and returning a distinct sentinel. The branch re-parks on that sentinel
  alone and never on "is the session uncertain now", because any other failure means a lost
  teardown claim or a half-done teardown, where re-parking would resurrect an obligation
  that is not this broker's to discharge.
- **A parked close un-jails its client ID only where it still owns the session, and takes
  `as.mu` to do it.** The flappers jail (`as.flappers`) is `as.mu` state end to end: CONNECT
  reads it, every displacement writes it, and the account manager's own cleanup timer sweeps
  it. A close whose record write is unresolved parks and then clears its client ID from the
  jail exactly as an ordinary teardown does — but it reaches the park by routes with
  different lock states, and only one of them can say what the entry it would delete IS.
  With the ownership gate held (the `mqttDeferDisconnectOwned` routes; the never-expiring
  one parks only after ending its own record transaction, so it holds no fence either)
  **neither producer can run**: `evictDecideOnce` refuses outright under a held gate, and
  `discardTakenOverClient` sits downstream of a CONNECT that would need the same gate. Any
  entry present is therefore a STALE one from an earlier displacement, and removing it is
  the ordinary teardown's behaviour. On the gate-less route nothing of the sort can be
  proven — `lockSessionForTeardown` releases `as.mu` between attempts and samples ownership
  in a separate critical section, so the holder it lost to can release and let
  `evictDecideOnce` jail this client ID in the interval before the park — so
  `mqttDeferDisconnectUngated` leaves the jail alone. The two entry points exist so the
  precondition is visible at the call: one boolean silently carrying both "must still be
  uncertain" and "may delete a jail entry" is what would let a future ungated caller
  compile into a wrong deletion. Deleting there would cancel a live displacement's jail;
  leaving it
  costs at most one `mqttSessJailDur` of reconnect *enforcement* on an entry that may
  have been stale — CONNECT compares the stored timestamp against that duration, and the
  cleanup timer runs on its own longer interval, so an expired entry can sit in the map
  well past the window in which it jails anything — which is the fail-closed direction.
  The lock is taken at the park rather than
  inherited (the gated callers hold the session gate, not `as.mu`) and taken BARE —
  `sess.mu` is released inside the park's own critical section — so it adds no edge to the
  `as.mu` → `sess.mu` order, and the section holds one map delete and waits on nothing, so
  it has no outward edge that could close a cycle with the gate, the record fence or `c.mu`.
  No `docs/CONFORMANCE.md` entry: the jail is an inherited anti-flap heuristic, not an MQTT
  surface.
- **`clear()` always refuses before its first deletion on an unclassified sequence.** That
  is the delivered invariant, and it is unconditional: both refusals — at entry and with
  the fence held — always carry the sentinel. What each caller then does is NOT uniform,
  and is enumerated below rather than summarized: the shared recovery can decline, so this
  section deliberately asserts no universal recovery. The refusal alone is not enough:
  "never tear down on an unclassified sequence" would otherwise become "strand the object
  while its record, its consumers and the shared group durables it owed a release all
  survive", because those callers evict before clearing. The ORDINARY CLEAN CLOSE and
  SESSION EXPIRY share one helper (`reparkRefusedDiscard`): it parks a discard-only
  obligation — `expiryInterval` 0, so the discharge takes the deferred discard branch
  above — and then RESTORES RESIDENCY, which is what every resolver needs, since the retry
  pass and CONNECT both scan the resident sessions and the expiry sweep looks at no
  `ExpiryInterval == 0` record at all. Park first, publish second: the obligation must
  exist before the object is reachable. The WILL is deliberately NOT parked — a parked
  Will is memory-only, so a CRASH in that window drops it, regressing a Will the broker
  delivers today — so the close falls through to `mqttHandleWill`, which publishes
  immediately for the expiry-0 session a discard always is; expiry has no Will, its own
  was discharged by the close that started the deadline. The helper ARBITRATES NOTHING
  against an obligation already parked: it accepts only the shape it would have written
  itself (ends at disconnect, no Will), never mutating or replacing it, and declines every
  other shape back to the caller's historical evict-and-log, because a parked action
  carries no owner identity and nothing there can prove whose deadline or whose Will a
  retarget would overwrite. CONNECT's clean start instead REJECTS WITHOUT EVICTING, the
  same answer its early path gives: it has a client waiting for a CONNACK, not an
  obligation, and the retry's own uncertainty check resolves the session. Session expiry
  also stops reading a higher record sequence as a remote owner while its own write is
  unresolved — an ambiguous write that LANDED with its response lost produces exactly that
  shape, and evicting there would discard the only object that can classify it — so the
  decision is deferred to the digest classifier, and it is made inside ONE record
  transaction spanning the load, the `sess.seq` read and the decision, since a mutex
  sample alone is check-then-act and arming uncertainty requires the fence. The two
  callers built from a record just read (the record-based expiry, the restore path's
  overdue discard) cannot reach the sentinel at all: nothing writes through those
  transient objects before the discard, so no save can have armed uncertainty. They keep
  the unconditional refusal as a fail-closed invariant and carry the proof as a comment.
  What the recovery does NOT make durable is stated in `docs/CONFORMANCE.md`: the
  obligation is memory-only, so a CRASH in that window drops it. **A remote takeover does
  not drop it**: since [issue #86](https://github.com/nberlee/mqtt-nats-broker/issues/86)
  a record-observation eviction EXTRACTS the action and discharges its Will against the
  original deadline (`dischargeDeferredWill`), so the surviving loss is the crash window
  alone.
- **Every landed record write credits the verdicts it marshalled.** Durability of a
  verdict is a property of the write that carried it, not of the intent of whoever was
  persisting, so the credit lives at the write: `save` samples the void-register revision
  in the same critical section that marshals the record, and a CONFIRMED store advances
  the saved-revision watermark to that sample and releases the reservations it frees. The
  same sample travels with the attempt's identity, so every settlement that PROVES those
  exact bytes durable credits it — a read finding them at a newer sequence, the resolver's
  own re-attempt landing them, and each landed classification of the contention retry —
  none of which passes through the confirmed-store path. Never on an unresolved,
  definitely-failed or FOREIGN outcome: a record that is not ours carries nothing of ours.
  This covers a reconnect's accept save, which inherits the staged verdicts without being
  a verdict path.
- **A lock release is what re-checks a verdict staged behind somebody else's lock.** The
  stager and the writer are not the same thread of control: a register store settling
  off-readLoop stages its nonce and finds its own persistence refused, because at that
  instant the record fence — or the ownership gate a resolver needs — is either held by
  somebody else, or free but RESERVED for an announced blocking writer under waiter
  priority. The second cause needs nobody to hold anything: a blocker announces itself,
  stalls before `sess.mu`, and every non-blocking acquisition refuses meanwhile — with that
  waiter's eventual release as the retry edge. A BOUND session
  converges through its own packet tails; an UNBOUND one has no traffic, and a
  never-expiring one no timer, so the identifier could stay reserved for the life of the
  session. So both canonical releases re-check: the RECORD FENCE release, sampling the
  decision inside its existing critical section (after the fence is cleared, before the
  unlock — a decision made after the unlock does not compose atomically with staging), and
  the OWNERSHIP GATE release, at both forms — `unlockSession` and CONNECT's own inline
  delete, since a CONNECT does not release through the former. The re-check fires only for
  a session that is resident, unbound, not uncertain (the uncertainty machinery owns that
  retry, and its resolver's releases re-check afterwards), not mid-transaction, and whose
  revision is above the HANDOFF WATERMARK. "Not mid-transaction" is also where waiter
  priority applies: an ANNOUNCED blocking writer suppresses the trigger outright, because
  the attempt's own acquisition is a non-blocking one and taking the fence there would be
  exactly the barge waiter priority refuses — while an announce landing after the
  release-time load produces a trigger whose inline re-check then defers instead. Either
  way the deferral is a handoff, not a strand: that waiter's own release re-checks, and
  provided blocking arrivals are finite the chain reaches a release with none announced.
  That watermark advances when an attempt ACQUIRES the fence, never when a release merely
  decides to try: a trigger that lost the fence to a waiter it just signalled stored
  nothing, and burning the watermark on it would strand the very nonce it fired for — the
  fence winner's own release is the next re-check. One attempt per newly staged revision
  makes the sequence of attempts finite; keeping it to one STACK FRAME is a separate
  property, and a LOOP is what provides it. The releases inside an attempt would otherwise
  re-enter the decision in their own frames — once per late staging, each frame holding a
  JetStream round trip, so a session with many outstanding register stores could build a
  stack proportional to them. So an attempt marks the session as having a handoff in
  progress, the releases route work to that loop instead of recursing, and the flag is
  cleared only in the same critical section that finds nothing left pending, which is what
  keeps a staging racing the exit from being dropped between the two. A loop that gives up
  on GATE contention hands that ownership back inside the gate's own critical section, for
  the mirror-image reason: a gate owner deletes its entry under the manager lock and only
  then asks whether a loop is running, so a hand-back made after that lock was released
  could be seen as still running — the owner suppresses itself, the loop exits, and the
  staged revision has no successor at all. **The releases alone are not the whole liveness
  argument**, and the gap is the watermark's own doing: a DEFINITE store failure leaves
  the revision AT the watermark, so no release triggers again, and an unbound
  never-expiring session may never stage another nonce to lift it. So the periodic pass
  carries a BACKSTOP — for a resident, unbound, resolved session with an unsaved revision
  it puts the watermark back below it and runs the ordinary attempt. Re-arming rather than
  bypassing keeps one path to the store, and the sweep interval is the retry cadence,
  which is the right one for a failure that did not look transient. The backstop re-arms
  WITHOUT regard to the waiter count, deliberately: the attempt it drives still refuses
  while a blocking writer is announced, and the re-armed watermark is precisely what lets
  that waiter's own release trigger the store instead of waiting a whole further sweep
  interval. So the backstop is a liveness carrier past a definite failure, not an
  unconditional one: while blocking writers keep arriving, each attempt defers again. The
  attempt itself runs UNDER the ownership gate, taken fail-fast and skipped on contention:
  gated, any ambiguity it creates exists only while the gate is held, so a CONNECT that
  ever holds the gate sees it at its own uncertainty check and resolves it — ungated, an
  ambiguity landing just after that check would have the CONNECT bind, find its accept
  save refused, and evict the object holding the continuation. The unbound scoping is
  equally deliberate: fired at CONNECT's accept-transaction release it could inject
  uncertainty right behind a success CONNACK, with the gate held and no packet tail yet to
  resolve it.
- **A resume claims the shared registers it recovers before installing them.** A
  cross-broker takeover constructs a new session object but preserves the session
  incarnation generation, so that generation correctly finds the durable state but cannot
  distinguish the two owners. Each object therefore has an unpersisted register claim.
  Every register write stamps it, and recovery CAS-rewrites each readable live or retired
  shared register with its claim at the exact sequence it loaded — before the
  duplicate-source grouping, so that even the members of a group that fails closed have
  moved: a reservation protects nothing while the registers behind it still sit at
  sequences a stale close knows, and deleting one would let the next resume install the
  survivor as authoritative, resolving by deletion the ambiguity the group refused to
  guess about. A live member whose claim fails — a concurrent resumer owns it, or it is
  unreadable — keeps its source identity and fails its whole group closed for the same
  reason: installing the sibling as a singleton would resolve the duplicate by the same
  guess through the split-claim door. The single-slot subject
  moves, invalidating every sequence a stale close knows. If the stale close deleted first,
  or its matching-nonce cancellation tombstone won, recovery consumes that durable close
  decision and does not install the identifier. The negative dispositions also reconcile
  a REUSED object's memory, because "in-memory state wins" holds only for records
  recovery would re-install: a consumed close decision retires the live entry it backed,
  and a poisoned group demotes a live member's entry to a bare reservation and removes
  its source mapping — each touch guarded by the record's own nonce, so an entry a newer
  allocation owns is never disturbed. A reservation left by a LOST arbitration is marked
  foreign: its sequence may be the rival's, and no terminal path settles a record this
  object does not own — the completion path's register delete carries no nonce or claim
  check, so the mark is what keeps a stale object's late acknowledgement off the rival's
  only durable identity. The acknowledgement paths decline a foreign reservation before
  any state moves: a successful PUBREC would otherwise store an uncorrelated PUBREL from
  a bodyless entry, and a later resume would then hold an identifier-first record against
  the rival's still-live register. The reservation stands, nothing durable is written,
  and the owner the client ends up bound to answers the retransmission. A READABLE live
  record under an active rival's claim, observed mid-barrier, is stronger than any of
  this: the rival claims only after its own accept save, so it is durable displacement
  proof, and the RESUME IS REFUSED — nothing installs, the CONNECT aborts, and the
  client's retry binds to the authoritative owner. A dead rival's standing claim never
  reaches that re-read (the ordinary CAS at the loaded sequence re-claims it), so
  foreign reservations arise only from unreadable records, which prove nothing and stay
  fail-closed. There is no own-claim fast path: every shared register is rewritten on
  every barrier run, because the moved sequence is what turns a terminal path's paused
  register delete into a no-op — a same-object rebind between an acknowledgement's two
  halves legitimately reinstalls the entry, and the paused durable half must not then
  complete the exchange invisibly. Registers dropped on proof of completion reconcile
  memory exactly as consumed closes do (cancelled reservations exempt), so such an entry
  is released at the next barrier run rather than counting against Receive Maximum
  forever. An own-claim re-read is adopted only when the sequence has MOVED from the
  attempted one: without a fast path the loaded record was own-claimed already, so an
  unmoved re-read proves nothing about the write and is retried — the move is the
  fence — and both exhausting those retries and an INDETERMINATE re-read after a failed
  CAS refuse the resume rather than reserving at an unproven sequence. Every contest
  therefore ends owned-with-a-moved-sequence, consumed as a close decision, opaque from
  an unreadable (and therefore rewritten) record, or refused; no outcome leaves an
  installed entry at a sequence a paused terminal path still holds. Claims are ordered
  by their accept save's record sequence — unique by
  record CAS — so a contest between two live resumers has exactly one newer side: the
  newer takes over an older claim by re-targeting its CAS, the older reads displacement,
  and the mutual-refusal loop two unordered claimants could otherwise enter cannot
  happen. The contest budget is generous and exhausts to displacement, never to an
  opaque reservation: a fixed budget cannot bound unbounded contenders, and the newest
  owner stranded behind a chain of older claims would otherwise complete CONNECT with
  its allocation withheld. Every
  nonce-keyed reconcile on a shared
  durable — ambiguous first store, retirement, cancellation and pending cancellation —
  must also match the current claim before it may adopt a sequence or rewrite the record,
  and so must the store's same-delivery replacement, the one reconcile whose occupant
  carries the OTHER writer's nonce and which no nonce gate can therefore cover. A
  mismatch abandons the stale operation without producing a competing session-record
  verdict. The complete-source reap is deliberately claim-independent: a provably
  complete source means the exchange terminated, and continuity protects only
  incomplete exchanges. Plain registers are not claimed and therefore not claim-gated;
  applying one side without the other would turn a resumed owner's own plain records
  into foreign state.
  The ordinary exact-sequence delete needs no added read: the claim rewrite is the fence,
  and a delete holding the pre-claim sequence removes nothing. Thus each shared register's
  close-versus-resume decision is durable and consumed once at its own subject sequence.
- **A withheld delivery is never registered.** A delivery withheld by the in-flight cap
  was never sent, so it is never registered. A retained QoS 1/2 send is registered like
  any other exchange, so its identifier survives a restart ("Retained delivery through
  the manifest (issue #107 7c)").
- **A retargeted CAS rebuilds from the record it just read.** A writer of `$MQTT.inflight.`
  whose CAS is rejected must not re-read the subject only to learn the SEQUENCE and
  re-target with the original body: that silently erases whatever a concurrent writer
  proved in between (a pre-retirement snapshot re-proposed over a `Retired` mark puts a
  completed exchange back in the live bucket and re-sends its payload after the client's
  PUBCOMP). The rule is one rule over the whole writer set: a re-targeted CAS starts from
  the reread and mutates only the fields the operation OWNS. Monotonic facts (`Retired`,
  `Cancelled`) merge forward; identity facts (nonce, identifier, source, QoS, the affine
  pair) never change under one exchange — the same-delivery takeover replaces them as a
  SET, which is a new exchange identity taking the slot rather than a mutation of the old
  one; and the arbitration fields (`Claim`/`ClaimSeq`) belong to the contest alone. A body
  proposed at the caller's OWN cached sequence is exempt and stays sparse: the CAS is
  itself the proof, because any intervening writer moved the sequence. What those writers
  may not do is re-propose that body after a reread.
- **`Retired` dominates `Cancelled`.** Because a re-targeted CAS rebuilds from the reread,
  the two bits can coexist durably whenever a cancellation races a retirement. One
  precedence rule decides the shape at every reader — recovery's classification, the
  contest's close arm, the store's tombstone reap, and the affine sweep's settle gate: a
  retirement is backed by the client's own PUBREC, so the transmission provably happened,
  while a cancellation over a transmitted delivery is
  [issue #90](https://github.com/nberlee/mqtt-nats-broker/issues/90)'s known-false write.
  Freeing an identifier the client holds is the catastrophic direction; holding one that
  was actually free costs a slot. So a record carrying both is never consumed as a close
  and never frees its identifier: it reinstates the suppression, exactly as a pure
  retirement does.
- **A register delete whose caller can name the NONCE and reach the VERDICT routes through
  one helper.** The boundary is a decision procedure rather than a list: a caller that
  holds or can recover the exchange nonce owes the verdict a proof, so its delete is
  confirmed and the verdict released against that proof, while a caller whose own
  semantics already require confirmation keeps it. THREE shapes are outside it: a site
  that cannot name a nonce at all; a site that runs the SAME discipline through a stronger
  ladder of its own — confirmed delete, else a tombstone on the register, else the nonce
  verdict — which is the full version of what the helper does in one step rather than a
  bypass; and a site that can name the nonce but cannot REACH the verdict, which lives on
  a session. The orphan sweep's affine arm is the third: with no identity-fenced session
  resident it retains a register that CARRIES a cancellation, but a verdict held only in
  that session's persisted `VoidedRegs` is invisible to a walk that reads registers rather
  than records, so such a register is still deleted and its verdict stranded —
  [issue #92](https://github.com/nberlee/mqtt-nats-broker/issues/92), filed under
  `docs/ROADMAP.md` §P, pre-existing, and not an alpha blocker because the stranding arm
  needs a register carrying both an affine claim and its copy subject, which the supported
  default never creates. The residue is one nonce per occurrence and CUMULATIVE over a
  generation, not bounded in aggregate. An AST guard parses every production file in the
  package and fails on any register delete outside that allow-list, so a new site cannot
  silently rejoin the stranding class. The forget's persistence stays opportunistic,
  riding the existing revision machinery — the same standard, and the same one-nonce crash
  window, the committed recovery path already accepts.
- **A sequence is applied to a live entry by LINEAGE, not by base.** A resume's operation
  may legitimately re-target through several sequences, so it carries the chain it
  authoritatively held the record at, and a live entry's register sequence is advanced to
  the chain's end only when it names a link in that chain. Admitting only the base leaves
  an entry aimed at a sequence that no longer exists when memory sits at an intermediate
  link; admitting anything overwrites a fact this operation never saw. A record nothing
  contested carries a one-element chain, which makes the rule exactly "unchanged since
  the walk".
- **A same-delivery takeover disposes of the occupant by what it IS.** When an
  allocation's create-only CAS meets a register naming the same source under another
  writer's nonce, the disposition follows what the occupant records. A RETIRED occupant
  is adopted, not replaced: it proves this identifier's exchange
  for this very source is past PUBREC, so the retirement is reinstated (behind a
  generation fence, since a discard may have re-minted the incarnation while the
  reconcile was outside the lock) and this allocation settles through the post-CAS ladder
  without transmitting. A pure CANCELLED occupant is reaped and the create retried, which
  is why that arm is ordered ABOVE the takeover: our allocation IS the fresh first
  transmission the tombstone's freeing licensed. A LIVE occupant is replaced at its exact
  sequence, and no claim is compared
  ([issue #107](https://github.com/nberlee/mqtt-nats-broker/issues/107) 7b): on
  the authority-backed admission route,
  which every supported QoS 1/2 delivery takes, the replacement batch compares the
  connection's accepted entitlement, while the experimental affine route (chapter P) writes
  with the standalone CAS. Two outcomes other than a landed replacement are distinct. A
  replacement whose write fails or is refused gives the allocation up, and its identifier
  passes to identifier exclusion. A replacement whose occupant marker reads as neither the
  occupant's nor authoritatively absent is WITHHELD: the allocation becomes a marker-opaque
  reservation over the occupant (`docs/CONFORMANCE.md`, "An unaccountable identifier space
  withholds new QoS 1/2 deliveries").
- **The resume's release is STAGED by the walk and COMMITTED once the resume succeeds.**
  What it releases is a RECOVERY reservation — opaque, demoted, marker-opaque or
  placeholder — captured before the walk enumerates. Recovery runs long before the success
  CONNACK, and every refusal after it — the CONNACK write, the lifetime grant, subscription
  restoration, consumer reconciliation, the 3.1.1 forced leave — preserves the session
  object and its maps, so releasing at the walk would free an identifier on a resume that
  never completed. The walk therefore only STAGES a release, and only when the custody
  census and the identifier space are both complete, the identifier is absent from the
  register and the PUBREL observations alike, and the capture is still current. It appends
  to a FRAME-LOCAL list, and the commit runs past every refusal return, immediately before
  the restore verdict opens, re-fencing the whole condition: the same client binding,
  generation, stream epoch and walk, completed-apply provenance, a complete identifier
  space, a custody ledger that is not withholding allocation, no custody or disposal hold
  on the identifier, and the same reservation entries at the same captured register
  sequences with no send section. A committed release hands the identifier to exclusion
  rather than freeing it outright, so its reclaim proves the absence. A fence miss keeps the
  reservation; a later resume can reconsider it and stage an eligible absence. The list is
  frame-local rather than session state because session-resident staging would let an
  aborted resume's decision be committed by a later resume whose own walk never observed
  the absence. Staging is not the only way a recovery reservation ends: recovery may also
  replace or reactivate it into an actionable entry, or hand it to terminal or exclusion
  ownership.
- **A transmission holds its identifier until it is no longer owed.** `queueOutbound`
  is a synchronous socket write, bounded by `mqttWriteDeadline` but not by anything
  shorter, so between the tracking decision and
  its return a teardown, a subscribe denial, a recovery apply, a terminal
  acknowledgement or a session discard could free the identifier and the allocator could
  re-mint it — two packets under one identifier, in order, on one socket. Every
  JETSTREAM-BACKED QoS 1/2 **PUBLISH** transmission and every **PUBREL** transmission
  therefore runs inside a SEND SECTION. A **retained** QoS 1/2 message allocates in
  `serializeRetainedMsgsForSub`, before the replay worker opens its section, so from
  allocation until the replay worker's verdict hands it to a send section or a disposal it
  carries an equivalent reservation in the same registry
  ([issue #93](https://github.com/nberlee/mqtt-nats-broker/issues/93), below).
  The authority is a session-level registry of identifier-to-hold rather than the entry:
  a successful PUBREC replaces the PUBLISH entry with a PUBREL one while the write may
  still be blocked, and a PUBCOMP untracks the PUBREL entry while a duplicate copy is
  still unanswered, so per-entry state alone would strand the identifier. The registry
  deliberately survives a session discard — `clear()` resets the identifier counter to
  zero while the displaced connection's write is still in the socket.
- **A hold has THREE release conditions, and PRESENCE IN THE REGISTRY IS NOT A
  RESERVATION.** A *write that has not returned* is the only fact available on the
  PUBLISH side, because at that point no acknowledgement has been asked for yet. On the
  PUBREL side the real event is available and it is the one [MQTT-2.3.1-4] names: the
  identifier is free once the corresponding acknowledgement has been processed, which
  for a PUBREL is its PUBCOMP. So a hold also counts the PUBRELs transmitted under that
  identifier whose PUBCOMP has not arrived, and releasing on the write's return alone
  leaves the *second-order* case open — the client answers the duplicate later, and that
  stray PUBCOMP acknowledges away a re-minted exchange's PUBREL record, destroying the
  evidence that it is past PUBREC
  ([issue #91](https://github.com/nberlee/mqtt-nats-broker/issues/91), the same
  severity class as [issue #90](https://github.com/nberlee/mqtt-nats-broker/issues/90)).
  The two halves differ across a connection change, which is why one hold carries both:
  the write drains at `endSend` on the transmitting goroutine and survives every
  transition, while a PUBCOMP is only ever processed on the session's CURRENT connection,
  so a debt owed to any other connection can never be answered.
- **A retained send's reservation is the third condition, and it survives a session
  discard.** A retained QoS 1/2 message allocates in `serializeRetainedMsgsForSub`, is
  staged on `sub.mqtt.prm`, and after the SUBACK is transferred to the session's replay
  worker, which admits and transmits it. Across that span its only other reservation is
  the `pendingPublish` entry, and `clear()` destroys exactly that while resetting the
  counter, so without the hold the identifier could be handed straight back out. The
  reservation is therefore taken in the same `sess.mu` acquisition as the allocation —
  under `asm.sessLocked[sess.id]`, so no successor can rebind between the two — and each
  staged frame carries the identifier it was framed under. The replay worker ends it in
  one critical section with its verdict (`handRetainedHoldToSectionLocked`): a servable
  copy's hold passes to the send section, a refused copy's to its disposal (withdrawn if
  proven unsent, abandoned if possibly sent) while its admitted entry keeps the identifier
  reserved, and an indeterminate verdict or a refused section re-takes the hold, the
  PUBLISH still owed; so the identifier is never unreserved in between. Before admission
  the only release is abandonment, and a term whose connection is no longer the session's
  is inert (both below).
  **A subscription leaving `c.subs` must not take an owed retained frame with it**, and the
  two dispositions differ. Its frames are detached while the connection lock is held, and
  then either TRANSFERRED to a reachable replacement or ABANDONED with their reservations
  released. Abandonment is UNFENCED — no bytes reached the client, so there is nothing for
  a re-minted identifier to collide with, and holding on would reserve the identifier against
  reallocation for the session's life while nothing will ever write the frame.
  **The same-sid replacement TRANSFERS rather than abandons**, and that distinction is
  load-bearing: a v5 SUBSCRIBE may legitimately carry one filter twice with the first entry
  asking for the replay, so releasing the displaced frames would silently discard a retained
  delivery the client is owed. Moving them onto the replacement — the entry every later
  transfer to the replay worker and every later teardown finds — also keeps the
  replacement out of the reservation
  vocabulary entirely: the ordinary handover and abandonment paths dispose of the
  supplemental RESERVATION. A handover does not release the identifier, which the send
  section and the `pendingPublish` entry go on reserving; an abandonment also releases the
  `pendingPublish` entry, matched by the allocation's nonce.
  The three direct mutation sites are `processUnsub`'s delete, `processSub`'s replacement
  and `closeConnection`'s map swap; the last is for totality rather than correctness,
  since `mqttHandleClosedClient` nils `sess.c` first.
  A structural test holds those three to a frozen predicate — the mutation must be inside
  the connection lock with an unconsumed detach between the lock and the mutation. That test
  is a bounded regression tripwire, deliberately not a proof: it recognises only direct
  mutations through a signature-declared `*client` identifier, and does not resolve local
  aliases or helper-mediated mutation. The invariant above is universal; only the test's
  reach is bounded, and that boundary is fixed rather than open — see its res-judicata note.
  Once ownership moves the term is inert, and soundly so: no additional identifier-bearing
  PUBLISH *under that identifier* can reach the orphan's socket, because every route that
  could frame one opens a reservation refused on `sess.c != cc`.
  **PUBREL ADMISSION IS A DURABLE GATE.** No SLOT-BACKED PUBREL bytes are transmitted
  without first ATOMICALLY ACQUIRING AN ACTION TOKEN on the slot that owns the identifier,
  and that acquisition is what permits the write — not the nonce, and not the callback
  having been reached. A retained exchange's PUBREL is no exception: it is acquired on its
  retained register and written directly from the canonical record
  (`emitRetainedPubRelOnce`). The stated invariant is deliberately NOT "the slot
  must already say
  `pubrel_ready`": the store is what makes a record deliverable, and JetStream delivers it
  before the PUBREC handler's own phase CAS can run, so requiring `pubrel_ready` would
  refuse the very PUBREL the PUBREC had just created and every exchange would wait out
  AckWait. A
  valid same-nonce record on a `publish` slot is therefore admitted through a **direct
  arrow to `pubrel_ready`** that installs the canonical record identity and the action
  token in ONE CAS. That is sound because a stored PUBREL cannot exist without a
  PUBREC: the ordinary producer stores only on the successful-PUBREC path, the only other
  producer is route-B recreation from a persisted past-PUBREC intent, and the builder
  refuses an absent or invalid owner nonce.

  A **drained** past-PUBREC exchange is NOT slot-less: §10.5 keeps its owner
  slot for the exchange's whole life (the drain does not release the register pre-forward),
  so its PUBREL transmits under an action acquired on that slot like every other slot-backed
  PUBREL. Its
  persisted drain intent is recovery EVIDENCE, not transmission authority — it authorizes
  recreating the record under the exchange's own owner nonce and gates the recovery-time
  reconciliation, but transmission still binds to the slot's durable action. The intent,
  the record and the slot all carry the register's own `regNonce`, so they name one
  exchange; a record whose nonce differs from the slot's is a different exchange, refused.

  `beginPubRelSendLocked` refuses an active transmission token, as it always did, and NOT
  a retained-only hold — so a PUBREL token and PUBCOMP debt may sit beside a retained term
  on one hold, which is coherent because the owner matches and both `endSend` and
  `consumePubRelAckLocked` ask the shared predicate, so each term is discharged only by
  its own event. It refuses none of three further shapes: a retained term; any live
  `pendingPublish` entry, whose refusal would break a drain, which legitimately recreates
  a correlated PUBREL under a recovered entry's identifier; and a source-less entry.
  The stale-PUBREL multiplexing hazard is owned wholly by
  [issue #94](https://github.com/nberlee/mqtt-nats-broker/issues/94), whose fence admits a
  stored slot-backed PUBREL only under an action atomically acquired on the DURABLE OWNER
  SLOT that owns the identifier — never a correlation inferred against whatever in-memory
  entry holds it. A successful PUBREC is ordinary
  successor custody: it replaces the PUBLISH entry with a `pendingPubRel` one, and the
  retained term is untouched by it. That is deliberately not the stronger "every
  transmission passes a send gate" — QoS 0 has no gate — nor "no additional
  identifier-bearing PUBLISH at all", since a multi-frame retained buffer holds several,
  each under its own identifier.
- **The acknowledgement debt is OWNED by a connection identity and read through `sess.c`,
  not dropped at named transition sites.** The identity is the connection's `cid`, a
  monotonic never-reused scalar — deliberately not a client pointer, because an inert hold
  outlives its connection by design and a pointer would keep the departed client's whole
  object graph reachable from a resident session for as long as that session lives, which
  for a never-expiring one is forever. A ZERO identity is refused rather than recorded, so
  no hold can carry one: zero means uninitialized, and two uninitialized connections would
  be indistinguishable to every ownership comparison. The sites cannot be enumerated
  safely: `clear()` never assigns `sess.c` at all, a persistent-session disconnect nils
  `sess.c` and never calls `clear()`, and the clean-start path runs `clear()` while the
  displaced client is still bound. A debt dropped at `clear()` would therefore leak
  forever on a never-expiring session and free an identifier the client still holds on a
  clean start. Read through `sess.c` instead, a debt stops reserving at exactly the moment
  its PUBCOMP stops being processable, at any of the seven `sess.c` writers. A
  retransmission on the next connection RESETS a dead predecessor's count rather than
  adding to it, or the one PUBCOMP the client owes could never clear a count of two.
  Because presence is not a reservation, an *inert* hold — no write out, no debt of ours —
  reserves nothing, and a reader that met one and refused would strand the identifier, its
  register and a Receive Maximum slot for the session's life. Such a hold is TAKEN OVER,
  never refused, and dropping it loses nothing precisely because it reserved nothing. The
  sweep is bounded-memory hygiene on that basis and nothing rests on it; it runs at
  `clear()` and again immediately after the CONNECT rebind assigns `sess.c`, which is the
  only point a hold's owner changes and therefore the only point the predicate turns a
  predecessor's owner-scoped term inert. A live write token is owner-independent and
  survives both. That is not the "dropped at a named transition site" the debt rule
  forbids: the rule is about a LIVE debt, and the sweep deletes only what the predicate
  has already proved reserves nothing. The rule is enforced as an ownership boundary
  rather than a habit: the registry is touched only by the liveness predicate and the
  helpers that mutate a hold, and every other reader asks `sendReservedLocked`. Adding a
  term to that predicate is NOT additive — it changes what every reader and mutator means.
  The ones that ask the predicate adapt for free; the ones that re-spell the condition do
  not — `consumePubRelAckLocked` asks the shared predicate, so a PUBCOMP cannot delete a
  hold carrying a live retained reservation. `beginPubRelSendLocked` must not refuse a
  retained term: see the `beginPubRelSendLocked` paragraph above.
- **An attempt's PUBCOMP unit is kept only for a frame that may have left
  ([issue #118](https://github.com/nberlee/mqtt-nats-broker/issues/118)).**
  `beginPubRelSendLocked` takes the unit BEFORE the write, because the frame can reach the
  client and its PUBCOMP can be consumed before the writer returns; moving the increment
  after the write would race exactly that. The section's end gives the unit back when, and
  only when, the attempt's frame was provably not emitted. That is stated as a property of
  both PUBREL routes (`mqttDeliverPubRelCb`, `emitRetainedPubRelOnce`) rather than at each
  refusal: a `possiblyEmitted` flag turns true on the line before a writer is called and
  back to false only on the writer's own `mqttOutputPrevented`, which
  `mqttWriteAuthorizedPubRel` also returns for a client Maximum Packet Size refusal (the
  frame is never handed to the writer). Every return before a writer gives the unit back,
  including any added later; a torn write (`mqttOutputFailed`), a completed one, and a
  panic after the flip keep it. The cancellation runs in `endSendCore` behind the
  exact-token match that ends the section, so it happens once, and it removes only this
  attempt's unit: a debt still standing for an earlier written copy is the PUBCOMP the
  client really owes. The chapter-P raw emitter reports no result and keeps its unit, the
  conservative side. The count therefore means open attempts plus possibly emitted
  PUBRELs, less consumed PUBCOMPs, and the client, which answers exactly the PUBRELs it
  received, can always bring it to zero.

  The lineage release reads the same distinction. It converts a delivered PUBREL into a
  released delivery only for a PUBREL POSSIBLY EMITTED on its owner
  (`pubCompEmittableOwnerLocked`): the open attempt's unit is discounted while that attempt
  has not entered its write (`relEntered`, set where write entry succeeds while the token
  is still that attempt's, cleared with the token, reset by the next opener). Release and
  write entry both run under `sess.mu`, and write entry refuses the converted or untracked
  entry, so an attempt unentered at the release never emits. An attempt that entered and
  was then prevented may already have been converted; when its cancellation brings the
  debt to zero, the released delivery awaiting this owner is retired on the spot by the
  same disposition owner-death retirement uses (`retireReleasedDeliveryLocked`), since no
  PUBCOMP will answer it and owner liveness would keep it for the connection's life.
  Liveness (`pubCompHeldLocked`) still counts the open unit: the identifier stays reserved
  until the section ends.
- **A removal path that meets an active section CONDEMNS the entry** instead of deleting
  it, parking the continuation it owes; the first parked disposition wins, because every
  continuation is idempotent against another remover's durable work, with ONE exception
  ([issue #99](https://github.com/nberlee/mqtt-nats-broker/issues/99) D4, witnessed by
  W6b): the client's ANSWER replaces a parked non-answer. An acknowledgement kind
  (`AckComplete`, `PubRecFailed`; `mqttSendSettleIsAnswer`) parked after a teardown, deny
  or recovery drop takes the section's end, because that acknowledgement was already
  consumed from the wire and the client never sends it again; left behind a deny's
  `DenyRelease` it completed nothing and the exchange stayed at `Publish`. The reverse
  never happens: once an answer is parked, no later non-answer replaces it. Terminal
  acknowledgements park their identifier-freeing half (their protocol answer is
  unaffected), while a successful PUBREC needs no transfer machinery at all, the registry
  holding the identifier however the entries move. Since
  [issue #94](https://github.com/nberlee/mqtt-nats-broker/issues/94) the same slot
  survives through the PUBREL states, PUBCOMP terminalizes it, and terminal cleanup
  disposes the matching PUBREL records before deleting the slot.

A session discard removes the retiring incarnation's registers with a **bounded reap**
rather than arbitrating each one as the inbound hold walk does: on the discarding broker
nothing is competing for a register — no claim record, no marker — though a resuming
session does read one as durable authority and rewrite it to take ownership. Its
enumeration filter names a generation `clear()` has already re-minted, so it cannot reach
the next incarnation. That is the extent of the claim. A resume preserves the generation,
so a peer may still be serving this incarnation; whether removing a register costs
anything there is `$MQTT.inflight.`'s own consequence question, answered by the bounded
reap below ([issue #38](https://github.com/nberlee/mqtt-nats-broker/issues/38)).

`reapIncarnationRegisters` enumerates, loads, classifies and deletes only at or below the
sequence its own enumeration returned, and only a record whose identity and subject agree,
so the reap is bounded to a proven cutoff as every hold purge is
([issue #66](https://github.com/nberlee/mqtt-nats-broker/issues/66)). **No filter purge of
this stream remains anywhere in the broker**, which is also why `DenyPurge` moved from a
fatal prerequisite to a waiver in the table above.

**Cost, stated plainly.** One create-only CAS round trip per *first* transmission of
every outbound QoS 1/2 message, one delete per completion, and on QoS 2 a confirmed
rather than fire-and-forget source ack. Redeliveries and recovered deliveries pay
nothing. Batching the *writes* was rejected because it would delay first transmissions
behind a batch, and registering *after* sending is not a cheaper version of this design
but a reintroduction of the deviation as a narrower window.

**Resume reads are batched, and that is a correctness-adjacent property.** The barrier
runs before the CONNACK, and a session may legitimately hold up to 65 535 in-flight
identifiers, so one request per record would put tens of thousands of serial round trips
in front of every reconnect — pushing restart recovery past ordinary client timeouts and
making failover impractical for exactly the sessions that need it most. Instead the
registers are enumerated by subject in one request (the identifier's 16 bits bound the
filter below JetStream's subject-detail truncation point, which is why this enumeration is
safe here although the account-wide orphan sweep refuses it) and loaded in bounded
batches; sources are then classified once per *source*, with one consumer lookup per
durable and batched message reads. Shared-register claim writes are likewise pipelined in
a bounded concurrent window; their subjects are distinct and carry no ordering dependency,
so serializing them would restore the same pre-CONNACK latency problem. Batching preserves
every uncertainty: a missing response, an unreadable consumer and a consumer that is gone
are all "unknown", never "complete".

An unreadable register cannot participate in claim arbitration: its body cannot be
rewritten while preserving the allocation identity, so a stale object may still know its
sequence. It remains in the existing loud, fail-closed opaque state — the identifier is
reserved and new allocation is withheld — rather than being guessed owned or closed.

### An acknowledged PUBLISH is not sent again (issue #117)

Tracked in [issue #117](https://github.com/nberlee/mqtt-nats-broker/issues/117).

A source re-offer — an AckWait expiry, a NAK, or a redelivery JetStream dispatched before
it processed the source acknowledgement (`processAckMsgLocked` does not recall a dispatched
redelivery) — can race the client's acknowledgement of the very exchange it belongs to. Two
properties keep it from reaching the wire, one per ordering.

**An answered PUBLISH section does not write.** A re-offer that maps to the existing
identifier opens a send section, and the section spends JetStream round trips before its
write. The client's PUBREC, PUBACK or refused PUBREC is processed meanwhile on the read loop.
The send hold names the open PUBLISH section's output (`mqttSendHold.pubOut`, set and cleared
with `pubIdent`), and the acknowledgement marks it `answered`
(`answerOpenPublishLocked`) in the same `sess.mu` section that consumes the acknowledgement,
before the entry is replaced or untracked — the last moment anything names which section it
answered. `mqttPublishOutput.enterWrite` refuses an answered output, so the write is
Prevented and the section ends through its ordinary drain; the PUBLISH side carries no
acknowledgement debt, so nothing leaks. The read at write entry is the commit point: an
execution that entered before the acknowledgement completes, as the retransmission of a
PUBLISH not yet acknowledged when it began. A successful PUBREC remains exempt from
`condemnSendLocked`; being answered changes what the section may write, not who owns the
identifier.

**A source represented by an in-memory PUBREL-phase entry is not admitted again.** The PUBREC
handoff removes the source's `cpending` link and installs the PUBREL successor
(`trackAsPubRel`, which copies the PUBLISH entry's slot) in one `sess.mu` section, and a
rollback restores the link. On `trackPublish`'s unmapped path,
`sourcePendingPubRelLocked` asks whether any `pendingPubRel` entry's exchange source
(`mqttPendingExchangeSource`: the captured slot's `(dur, sseq)` for the PUBREC successor,
the promoted PUBREL action entry and PUBCOMP's terminal reservation; the placeholder's own
coordinates for a recovered PUBREL) is the offered delivery, and declines exactly as the
mapped `usedForPubRel` guard does: nothing allocated, nothing acknowledged, nothing deferred.
The source's acknowledgement always belongs to someone else — the PUBREC handler, the
`srcAckOwed` retirement it installs when the acknowledgement is unproven (consulted before
`trackPublish`), the drain, the intent resolver, or recovery. The slot-only (experimental
affine) class is excluded by the source's own durable and keeps its existing order.

**A re-offer of a source this session acknowledged is declined before allocation.**
Under a backlog queued longer than AckWait, JetStream re-offers messages whose first
offer is still queued on the delivery callback; the first offer is then delivered and
acknowledged, and the re-offer arrives after both. Every positive source acknowledgement
passes one gate (`submitSourceAckLocked` / `submitSourceAck`), which records the
(durable, stream sequence) it SUBMITS — before the send, and kept whatever the
confirmation reports — in a bounded per-session set (`mqttAckedSources`: 1024 sequences
per durable, 64 durables, oldest evicted; a source durable's name is never reused). At
the ordinary allocation point, after every earlier guard and only for an offer JetStream
counts as delivered more than once on a durable with no drain state, a recorded source
is declined: nothing is allocated or sent, and the acknowledgement is re-submitted on
the re-offer's own reply through the same gate (positive acknowledgement is idempotent
at the server), so a lost one cannot leave the sequence re-offered forever. The record
is the session's decision about that source's fate — completed, finalized, withdrawn,
disposed, or handed to another obligation — never the consumer's acknowledgement floor,
which the server also advances when a pending message disappears without any
acknowledgement. A hand-back records nothing. A sequence another session or broker
acknowledged, or one evicted from the set, is not covered (`docs/CONFORMANCE.md`).

These guards are scoped protections, not an end-to-end guarantee that an acknowledged
PUBLISH is never sent again; what remains is stated in `docs/CONFORMANCE.md`.

This is the live route's half of "one source delivery has at most one un-ended exchange"
(see "An admission that may have landed keeps its source"); recovery's half is
`installPubRelLocked`'s `reserveSource`. It lasts exactly as long as the entry: PUBCOMP
carries it in its terminal reservation, released at confirmed terminal cleanup or, in the
local-action and retained-reoffer arms, at PUBCOMP itself. What lies past that release is
a stated residual in `docs/CONFORMANCE.md`.

### A PUBREL exchange decided complete is not admitted again

The PUBREL twin of the property above. The client's PUBCOMP reaches the handler while the
slot still reads `pubrel_ready`: the handler converts the delivered entry into its
terminal reservation first and only then spends the JetStream round trips that advance the
slot to `pubrel_terminal`. An AckWait redelivery of the canonical PUBREL landing in that
window must not be admitted on the durable slot alone: it would acquire a fresh action,
bind over the terminal reservation (which carries the same exchange nonce) and write a
PUBREL the client had already answered [MQTT-4.3.3], and its acquisition would contend
with the terminalization, leaving the cleanup to the completion worker and inviting more
redeliveries.

**The predicate.** `mqttNewTerminalReservation` marks the Hold it builds
(`pubCompAnswered`), and `answeredByPubComp(nonce)` reads it, nonce-matched. Every
installer has decided the exchange complete and owns its advance to `pubrel_terminal`: the
PUBCOMP handler's conversion (`pubCompConvertLocked`), an owed or recorded completion
(`enrolPubCompOwed`, `retireReleasedDeliveryLocked` with a `pubCompOwed` record),
`retainAndReconcileTerminal` (its callers are the PUBCOMP handler's arms, the drain that
observed `pubrel_terminal`, recovery's unsettled cleanup of a finished slot, and its own
retry), and recovery's `pastPubRecFinished` (a slot already `pubrel_terminal`, an ordinary
`pubrel_ready` slot beside a durably Terminal exchange, or the slot-only class's own
completion rule, under which no exact canonical record exists to withhold). It is a
positive fact about THIS exchange, not a classification of a record from whatever entry
holds the identifier
([issue #94](https://github.com/nberlee/mqtt-nats-broker/issues/94)), and it
only withholds.

**Three sites.** `mqttDeliverPubRelCb` withholds a stored PUBREL whose owner nonce the
reservation answers, in the same critical section as `recoveryPIHeldLocked` and before the
drain correlation and admission, so no action is acquired. `bindActionToPubRelLocked`
refuses the same reservation as its resident, for a PUBCOMP converting after the
callback's check but before the bind; the drain armed at admission gives the action back.
And when the PUBCOMP (or the completion worker) finds the slot carrying a LIVE token of
this process's own action and hands that action the cleanup (`mqttTerminalHeldByAction`),
it marks the action that holds exactly the token finalize observed answered
(`answerLocalActionLocked`, `mqttSendAction.pubCompAnswered`; a successor holding the
identifier under another token still owes its PUBREL and is never marked) in the critical
section that decides the delegation, before it releases the reservation: a redelivery that
acquired that token and has not bound yet would otherwise find no reservation to refuse
it. The bind and write entry (`pubRelWriteKindLocked`) refuse an answered action; it still
drains and finishes the cleanup. A conversion after the bind is refused at write entry
too, which refuses a Hold. Only a PUBREL whose write had already entered reaches the wire,
a retransmission the client answers with a PUBCOMP that finds the reservation or the
answered action and settles nothing.

**The withheld record is never acknowledged here.** Its acknowledgement belongs to the
PUBCOMP path: sent once the completion is recorded, or carried by the completion worker
(`pubCompOwed`); a slot-only unrecorded completion acknowledges at once, as before.
AckWait re-offers it until then. Once the advance lands, admission refuses the
`pubrel_terminal` slot on its own, and once the slot is gone, the absent slot. A lineage
release that removes a PUBCOMP-converted reservation whose captured phase is still
`pubrel_ready` (`removeLineageProjectionsLocked`) follows the exchange's durable ending —
the advance and the slot's re-phase are one atomic batch — so it never opens the window
early. A takeover or clean start has no reservation; its connection admits on the durable
slot, where a retransmission on reconnect is what [MQTT-4.4.0-1] asks for.

### A transmission is not repeated on the connection that may hold it

JetStream re-offers an unacknowledged source at AckWait (30 s by default), and a stored
PUBREL whose PUBCOMP has not arrived the same way. MQTT 5.0 [MQTT-4.4.0-1] resends PUBLISH
and PUBREL only when a client reconnects with a session, and forbids it at any other time.
On a connection that negotiated **MQTT 5.0**, a re-offer to the connection that may hold
the packet is **absorbed**: nothing is written, acknowledged or NAKed, the source stays
pending on its consumer (no `MaxDeliver`), and the client's acknowledgement settles it as
before. A reconnect is a new connection (`c.cid`, never reused), so every resend route on
it (the resume's NAK, AckWait, a drain) writes, with DUP from `transmitted` as before.

**MQTT 3.1.1 keeps the retry, by decision.** 3.1.1 §4.4 requires the same reconnect resend
and does not forbid more, and the inherited nats-server behavior is a resend every AckWait
on the live connection. That retry is also the one-connection route by which several
mechanisms here are reached and exercised: an answered PUBLISH section
([issue #117](https://github.com/nberlee/mqtt-nats-broker/issues/117)), PUBCOMP
units per written PUBREL copy
([issue #118](https://github.com/nberlee/mqtt-nats-broker/issues/118)), an
UNSUBSCRIBE drain completing its started
exchange, and an exchange's QoS carried across a re-SUBSCRIBE. The transmission evidence
below is recorded on every connection; only the two refusals read the delivering
connection's negotiated protocol (`c.mqtt.proto`, fixed at CONNECT). On 5.0 those
mechanisms are reached through a reconnect's resend instead.

**PUBLISH: the entry records the connection a write reached.** `mqttPending.transmittedOn`
is the cid of the connection a write of the entry possibly reached, set in
`endPublishSend` when `wrote` is true, and in `retrackPublishLocked` from the PUBREC that
a rollback answers (the client proved receipt there, and the PUBREC can remove the entry
before its section's end stamps it). For the same reason the rollback keeps the entry's
section token only while the send hold still names it: a section that ended while the entry
was removed cleared nothing on it, and a reinstalled dead token would refuse every later
offer of the delivery as one already being written. It is a different fact from
`transmitted`, the DUP fact: an intent confirmed without a write sets `transmitted` and
leaves the connection without the PUBLISH, so its next offer there is written (DUP=1), and
recovery's
`transmitted` names a write by an earlier process. Recovery and promotions build entries
before any write in this process, so a takeover or restart resends by construction. The
refusal is in `beginSendLocked`, the one opener every offer of a JetStream-backed entry
reaches, not in `trackPublish`: two offers can both pass tracking before the first one's
write ends. It applies only when the opening connection negotiated 5.0. A retained replay
names no source and is never a re-offer.

**PUBREL: the send hold already records it.** `mqttSendHold.pubCompOwed` with `owner` is a
PUBREL possibly emitted on that connection and unanswered (units for provably unemitted
frames are given back,
[issue #118](https://github.com/nberlee/mqtt-nats-broker/issues/118); the
identifier cannot change exchange while the debt
stands), stated as `pubRelHeldOnLocked`. Only the stored-PUBREL callback
(`mqttDeliverPubRelCb`) is timer-driven, so only it judges the re-offer
(`pubRelResendLocked`, which answers "not a resend" for a 3.1.1 connection), before its
opener, whose own unit would make every debt look standing; the acquired action drains
through the existing defer. The retained PUBREL emitter has no consumer and is never
re-offered, so the shared opener `beginPubRelSendLocked` is unchanged. A predecessor's
debt is not the successor's, which is what keeps a reconnect's PUBREL resend going out
even where no sweep has retired the old hold.

**A duplicate PUBREC is answered, once.** The client's successful PUBREC sent again owes
one PUBREL in answer ([MQTT-4.3.3]), and that answer is produced by NAKing the stored
PUBREL so the delivery path re-sends it. The duplicate-PUBREC branch records `answerOwed`
on the hold first (`owePubRelAnswerLocked`, only on the owner connection), and the
callback that proceeds on it binds the answer to the token it opens (`answering`). It is
consumed by emission, not by admission: an attempt whose frame provably never left
restores it at the section's end, behind the exact-token match; a duplicate PUBREC during
the section sets it independently and survives; the PUBCOMP that ends the debt clears it,
and a reconnect's fresh hold never has it.

The cost on 5.0 is that an absorbed PUBLISH or PUBREL waits for the client's
acknowledgement or its reconnect; a stored PUBREL re-offer still performs its admission
(slot load, action CAS, drain) before it is absorbed. The asynchronous PUBREL intent
rollback (`pubrel_intent_resolution.go`) reinstates the PUBLISH as held by the PUBREC's
connection, which does not end; on 5.0 that exchange waits for a reconnect
(`docs/CONFORMANCE.md`).

### An exchange's LINEAGE is carried, where its nonce is deliberately re-minted

A register's `Nonce` identifies the **allocation**. The same-delivery replacement arm
re-mints it on purpose — "take the slot over at its exact sequence so the record carries
OUR nonce" — so that the previous writer's cleanup is fenced off the new record and
cannot tear what this writer just installed.

That same arm can **inherit a client-facing obligation**, and it says so in its own
terms. When the occupant's unsent marker is authoritatively **absent**, the register
alone is rewritten, "with no marker minted for an exchange the client may already hold",
and the occupant's QoS is preserved because it "is evidence about what the CLIENT may
already be holding". After that write the record is a **new allocation for an old
obligation**.

`Lin` names it. It is **mandatory**, and it is a second identity beside the nonce rather
than a reuse of it, because the two answer different questions: *whose write is this*
and *whose message is this*.

**The value is decided by each attempt's WRITE MODE**, never once per call:

| Write mode | `Lin` |
|---|---|
| create-only pair — a fresh allocation, and every retry that falls back to one | this attempt's own `Nonce` |
| replacement, marker present and naming the occupant (**proven-unsent**) | a fresh `Nonce` |
| replacement, marker authoritatively absent (**possibly-attempted**) | the occupant's `Lin` — **inherited** |
| cancellation tombstone, create-only body | its own allocation's nonce |
| every whole-record rebuild — custody rewrite, phase CAS, `Retired`/`Cancelled` mark, action install | carried by the copy |

The write-mode rule is not a stylistic choice. The admission ladder
(`runInflightAdmission`, behind both `admitInflightPublish` and the affine
`storeInflightRegister`) builds its record once and its retry loop resets the mode to a
create-only pair **without rebuilding that record**, so a lineage chosen for a
replacement and then carried into the retry would durably stamp a genuinely new exchange
with an obligation the client had already discharged. The reset therefore lives beside
the mode reset, and the two replacement arms assign it where the marker boundary has just
partitioned the occupant.

**One derivation, frozen once per attempt.** The table's first three rows are ONE
function, `mqttLineageForWrite(mode, occupant, nonce)` (`outbound_replace_compose.go`):
a create or a pair replacement yields `(nonce, 0)`, a register-only replacement the
occupant's `(Lin, Acq)`, and anything else an empty lineage every caller refuses. The
ladder applies its `Lin` before each attempt (the reset arm with no occupant, since the
previous attempt's read is stale there); the orchestrator hands that same value to
custody as the attempt's charge, the ambiguous-attempt record stores it, and the landed
settlement installs it. The ladder applies the `Lin` only: nothing on the ladder or
settlement path reads `Acq`, and the affine writer stores the ladder's record verbatim,
so its bytes are unchanged. The writers that build the batch derive it AGAIN and refuse
on disagreement rather than correct it: the replacement composer
(`mqttReplacePublishTransition`) refuses a displacing register whose `Lin` is not the
derived one and then applies both `Lin` and `Acq`, and refuses a pair replacement's
fresh exchange unless `opReplacePublish` named it by the derived lineage;
`opAdmitPublish` refuses a create whose register's `Lin` is not its own `Nonce`. So a
batch that would write one obligation while custody charges another is never submitted.

"Marker absent" is deliberately **not** read as "transmitted": send intent deletes the
marker **before** the bytes leave, so absence means *possibly-attempted*. That is
precisely the state that carries an obligation forward, which is why it is the
inheriting arm.

A custody rewrite preserves the lineage with **no code of its own**: every rewrite
rebuilds from the record it read, and `casInflightSlot` copies the loaded record before
mutating selected fields. `TestMQTTLineageWriterCensus` holds that closed — it **scans
the source** for every call that persists a register body and requires a disposition for
each discovered site, with no restriction to functions already named, so a writer added
later fails it rather than escaping it.

In memory the lineage rides beside `qos` on the pending entry, installed from the
**landed** record at confirmation for the same reason `qos` is: the replacement arm may
have inherited the occupant's, so the value an attempt proposed is not authoritative.

A register with no lineage, or a malformed one, is an **unsupported persisted shape and
is refused** — never defaulted to the nonce, which is the value a *fresh* exchange gets
and would read an inherited obligation as a new one. Refusal is what the compatibility
boundary requires; such a record means the development store predates this design and
must be recreated.

The lineage is what custody charges and releases ("Capacity and identifier custody
belong to the exchange"), what an exchange is named by, and the identity [issue #99](https://github.com/nberlee/mqtt-nats-broker/issues/99)'s
terminal-completion evidence is keyed on.

### An exchange's QoS is carried, not recomputed

**Shipping scope, stated first because the rule below is stated universally.** What ships
is **QoS 1 ↔ QoS 2**. A QoS 1/2 → **QoS 0** re-SUBSCRIBE is a different mechanism —
teardown rather than transmission — and is **not** covered by this rule; it is covered
instead by converting the consumer into a drain, under "UNSUBSCRIBE drain", with its own
residuals for a stream-imposed inactivity limit and the CONNECT restore path. The
**shared-affine** route is not covered either: an
effective-QoS-2 shared delivery branches into the affine move before the identifier is
allocated, and shared subscriptions are capped at granted QoS 1 for the alpha.

A subscription's maximum QoS is an input to a message's **first** transmission and to
nothing else. `sub.mqtt.qos` is mutable — the existing-consumer refresh arm writes the
new granted QoS onto the live delivery subscription on any re-SUBSCRIBE — while
[MQTT-3.8.4-3] requires the replacement to be accepted *without interrupting the flow of
publications*. Recomputing the wire QoS per delivery would therefore re-derive a started
exchange's QoS from whatever the subscription said at that instant.

So the exchange's QoS lives on its pending entry, and the delivery callback reads it
there:

- **Sourced only from per-exchange evidence, and the list is exhaustive:** the QoS the
  register actually landed holding, or the register's own QoS on recovery
  (`mqttRecoveredPending`). A retained send's is its landed register's
  (`mqttPromoteRetainedLanded`), the same value its frame carries from the allocation.
- **Subscription- and drain-level QoS are not evidence about an individual exchange.**
  Delivery QoS is `min(published, granted)`, so a QoS 1 publication through a QoS 2
  subscription is transmitted at QoS 1: one drain routinely holds both, and a drain's
  own `qos` is a copy of whatever the subscription said at staging time.
- **The read is in the send section**, under the same `sess.mu` acquisition that admits
  the send, and it is **unconditional** — there is no branch on whether the delivery is a
  retransmission. It has to be after any register store has settled, because a
  replacement can make the record adopt a QoS the caller never supplied; and the
  no-evidence case is tested *before* the send is reserved, so the fail-closed return
  leaks no reservation.
- **Zero means no evidence, and is a withhold rather than a default.** It is not a phase
  or history discriminator: some PUBREL reservations are built through the same recovery
  helper and carry a non-zero value. And it is not a claim that a transmission happened —
  an admitted replacement donates its occupant's QoS to an allocation that may never have
  been transmitted. The broker's durable transmission fact
  ([issue #76](https://github.com/nberlee/mqtt-nats-broker/issues/76)) — the register's
  `unsent` marker, present for proven-unsent and absent for possibly-attempted (or present
  beside a recovered output token,
  [issue #90](https://github.com/nberlee/mqtt-nats-broker/issues/90)) — is not
  the source of this field, which still asserts nothing about transmission.

**The same-source replacement preserves the occupant's QoS.** Where a register for this
exact delivery already exists, written elsewhere, the replacing writer takes the slot
over at its exact sequence so the record carries its own nonce — but it cannot prove the
occupant was never transmitted, because a cancellation may live only as a nonce in the
session record rather than in the record body. A live PUBLISH-phase occupant is therefore
evidence about what the client may already be holding, and its QoS is the only durable
trace of it. The replacement is assigned in the arm rather than at the store's argument,
because the record is built once before the retry loop. Successful confirmation then
threads the QoS **as landed** back onto the pending entry, on both the successful-CAS and
the lost-response reconciliation path, so the wire and the register cannot disagree; the
reconciliation path reads the record that actually exists, since a nonce identifies the
*allocation* and never an immutable body.

**What this does not do is serve the inherited exchange on this connection.** A
cancellation is not evidence of non-transmission; the register's unsent marker is. A
cancellation that meets a landed register-only replacement therefore destroys and
tombstones nothing: the cancelled placeholder goes, the identifier stays excluded and the
custody ledger keeps the exchange's charge. A store that fails after adoption reaches
`abandonInflightRegister`. With the allocation still uncancelled it keeps the identifier
excluded until a confirmed absence settles it and, where the attempt may have landed,
installs admission continuity ("An admission that may have landed keeps its source"); an
allocation cancelled while its store was in flight is settled by the cancellation's own
durable rung. Either way no live entry is rebuilt
on this connection, and the next resume restores the register as a possibly-attempted
delivery ([issue #90](https://github.com/nberlee/mqtt-nats-broker/issues/90),
[issue #99](https://github.com/nberlee/mqtt-nats-broker/issues/99)). The
acknowledgement guard that declines a PUBACK/PUBREC for an unconfirmed allocation stays
in place, because the handler below it cannot advance such an entry safely, though for
an inherited allocation the client's acknowledgement may be entirely legitimate, and
nothing replays a discarded one.

**A drain owes PUBREL handling on per-exchange evidence, not on its own QoS.** Because a
re-SUBSCRIBE can lower a drain's `qos` below the QoS of exchanges already started under
it, gating PUBREL recreation, PUBREL-delivery establishment and the withhold-on-failure
set on `d.qos` alone would leave a QoS 2 exchange past PUBREC inside a QoS 1 drain without
its PUBREL recreated — loss, not a wrong header byte. One predicate answers all three:
the drain's own QoS, **or** a persisted past-PUBREC intent on any sequence (only a QoS 2
exchange can be past PUBREC), **or** a recovered PUBLISH entry whose register says QoS 2,
identity-matched on durable and sequence. The third term is what covers an exchange
transmitted but not yet past PUBREC, which carries no intent; it is sourceable because
register recovery runs, and aborts CONNECT on failure, before any of the three gates.


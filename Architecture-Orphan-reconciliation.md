## Orphan reconciliation

A broker that dies in the wrong window leaves durable state nothing else ever
revisits: an inbound QoS 2 hold and its release claim on `$MQTT_qos2in`, a
assignment claim on
`$MQTT_qos2assign`, an orphaned `$MQTT_PUBREL_*` consumer, and the teardown marker that
pins them in place. A session-affine `$MQTT_Q2AFF_*` consumer on `$MQTT_out` accumulates
too and is deliberately **not** converged — see the affine subsection below. None of
them loses a message BY ACCUMULATING — a stalled claim is honored, never released (nor is
a stale `discarded` marker among them a counterexample any longer: it records the fence its
writer was entitled to destroy, so a later exchange above that fence reaps it and proceeds
— [issue #66](https://github.com/nberlee/mqtt-nats-broker/issues/66)
mechanism 2) — but all of them accumulate. A periodic per-account sweep converges
them
(`internal/mqtt/orphan_qos2_sweep.go`), beside the existing session-expiry and
orphaned-consumer sweeps.

**Shared group consumers are classified by their group record, and shared release
verdicts are executed on stable observation.** The orphaned-consumer sweep's record walk
still decides PLAIN durables by reference; for a `$MQTT_SHARED_` consumer it reads the
group record instead and classifies the consumer's ordinal — live (retain), retiring
(finish the delete and clear the entry), derived retired (delete: the delayed create that
landed after retirement), old shape without an ordinal or no readable group record
(retain, warn) — so no enumeration's exhaustion licenses a group deletion. A pass over the
group records finishes any `retiring` entry a leaver's crash left, and a pass of its own
over the session records executes the release verdicts they carry once the same verdicts
have been seen on two consecutive passes, connected or not, never
writing the record. Neither pass is an arm of the consumer sweep, whose "no candidates"
early exit must not suppress them. See "A group durable is held by arbitration, not counted
by a scan".

**Teardown markers are adopted first.** A marked record deliberately reads as a
reference to everything it names, so until it is finished none of that session's
QoS 2 state can become eligible. Once the marker has been *stably observed* for the
grace — keyed by the record's sequence and teardown nonce, so a resave or a peer's
teardown restarts the wait — the sweep re-reads it, requires that same sequence and
nonce, and runs `finishAdoptedTeardown`. No stored timestamp participates: neither
the record's store time nor `Teardown.StartedAt`. A young marker, an unreadable
record or a failed adoption leaves everything referenced.

**There is no survivor condemnation.** A generation becomes noncurrent only in a batch that
marks or replaces its record (the teardown claim, a Clean Start's handoff), every later
record write is a CAS on the record's sequence or an acceptance fenced by the authority
and the registry, and a lifecycle is purged only after its release observed the record
absent. So no broker writer leaves an unmarked record of a noncurrent generation for a
sweep to condemn; the one producer of that shape is the store's revival defect, and the
restore deletes such a record when its client next connects (see "Where a generation
stands").

**Every destructive arm additionally requires a RETIREMENT PROOF, and that is
[issue #40](https://github.com/nberlee/mqtt-nats-broker/issues/40) unit
2.** The walk below establishes that no record and no local resident names a generation.
It cannot distinguish that from a session live on ANOTHER broker whose record is absent —
a resume preserves the generation, so such a session still uses these very names — and
destroying its state is payload LOSS rather than leakage. So:

> Any arm of this pass that can still destroy live session-generation state requires the
> candidate generation to read NONCURRENT in its client's authority: outstanding, or
> retired (`retirementProvenFor`, `internal/mqtt/orphan_retire_proof.go`). Without that
> proof, RETAIN.

**The proof names the generation exactly, by its lifecycle and ordinal**, and no stream
sequence takes part: the candidate generation is a REMOTE party's, and a sequence of its
records is not comparable with a `$MQTT_qos2in` or consumer sequence. A generation is
noncurrent only once a closing batch discarded it, and no transition makes it current
again, so no broker serves these names. The classification holds for every generation the
authority's lifecycle allocated and, once the registry records an earlier lifecycle
retired, for that lifecycle's generations too, so a generation stays reclaimable after any
number of later teardowns. The sweep holds the client-ID hash, not the ID, so its reader
(`genStandingByHash`) takes the authority's own client ID, requires it to hash back to the
subject token, and decodes with the full authority validation; an unreadable authority
proves nothing.

One arm meets this differently since
[issue #107](https://github.com/nberlee/mqtt-nats-broker/issues/107) 7c-lc: the
PUBREL consumer delete's licence is
the
name's RETIRED ownership, which is reached only through a deletion authorization — every
hold released, a route's disposal decision standing, the resource authorized in the same
batch. That is strictly stronger evidence that no live generation depends on the consumer
than the generation's standing, so it alone licenses that delete.

Everything below is KEPT as well; the proof is an ADDITIONAL licence and replaces
none of it. A noncurrent observation is remembered in a bounded positive-only memo,
because it is monotone; losing it to a restart or the bound costs a cleanup OPPORTUNITY and
never a licence, which is what makes caching sound here and unsound for every negative
outcome. The memo holds ONE generation per client; that bounds it, and a replaced entry
costs a read on its next sighting, never a licence.

**Today's census of arms that mutate from this false-absence premise**, recorded as the
current enumeration rather than as a claim that it stays complete: the `discarded` claim
creation and the nonterminal hold purge in `reconcileOneInboundQoS2`; the
absent-generation register delete in `reconcileOrphanInflight`; the consumer delete in
`deleteOrphanPubRelConsumers`, whose licence is the name's RETIRED ownership (see below);
and `discardAbsentWinnerClaim`, which is **deliberately UNGATED and out of scope** — it is
affine assignment mutation, and
[issue #40](https://github.com/nberlee/mqtt-nats-broker/issues/40)'s supported-scope
ruling accumulates affine-only regressions under ROADMAP chapter P instead. No structural
guard enumerates the arms of this census: a primitive-only AST inventory cannot catch a
new unsafe CALLER of an already-inventoried destructive helper, so it could not honestly
claim a fifth arm cannot appear silently. The behavioral negatives with exact payload
assertions, and their positive controls, are what protect the property.

**What still runs WITHOUT proof is the non-destructive tail**, and it is what keeps the
gate from being a blanket retain. Once the payload is authoritatively ABSENT, removing the
fence that protected it destroys nothing: an unchanged exact-sequence claim is deleted
after the hold is proven gone, and a terminal `Nmqtt-Q2Done` tombstone is reaped — the
exchange it belongs to already delivered onward and committed, and the PUBREL branch that
answers from it answers identically from its absence. The tombstone's order is
exact-sequence CONFIRMED delete, then an authoritative absence read, then the claim
re-read at its exact sequence, then the claim delete; the absence read is the step that
licenses the claim removal, and the confirmation ahead of it is defence in depth that
reports the failure at its own site. The defensible claim about the claim delete is
narrow and stated as such: it cannot destroy a payload and cannot let a NEW releaser
verify the old hold as Held. It does not eliminate the pre-existing post-proof
paused-releaser residual, which stays exactly as `docs/CONFORMANCE.md` records it.

**A permanently retained population must not make the PUBREL arm's per-pass work grow with
it.** The arm therefore takes no `$MQTT_out` consumer listing, and that listing is not
paged either: `CONSUMER.LIST` and `CONSUMER.NAMES` offsets are positions in a name-sorted
set other brokers change between requests, so no cursor over them survives deletions below
it, and the handlers' covered span is not even uniform (standalone skips offline
consumers, clustered returns early without a total, offline placeholders carry no name).

The arm **discovers from its licence**. A PUBREL consumer is deletable by it only when its
name's `own.out` ownership record is RETIRED, so the deletable set is exactly the set of
RETIRED `own.out` records, and those already lie on the in-flight walk's path: it reads
every `$MQTT.inflight.` record under its sequence cursor and record budget. It decodes an
[issue #107](https://github.com/nberlee/mqtt-nats-broker/issues/107) `own.out` record
against the manager's epoch, requires it to be filed under exactly its own name's subject
and to name a PUBREL durable (the parser requires the prefix), and hands a RETIRED one on.
The walk STOPS once it has handed on `mqttPubRelSweepAllowance` (128) names: each costs
the arm a session read and a consumer lookup whatever the outcome, so the allowance is the
arm's per-pass bound, and stopping rather than discarding the overflow is what keeps a
static run of retired names longer than the allowance from losing its tail on every
rotation. A record rewrite lands at a higher sequence and a deletion shifts nothing, so
there is no positional skip: every RETIRED name is revisited once per rotation of that
walk, under the walk's existing qualification — continuing sweeps, successful reads, and
an append rate the pass can serve against both the record budget and the allowance. No
`$MQTT_out` listing is taken, no candidate set is held beyond the allowance, and nothing
is sorted. The arm carries no watermark gate and no memo of negative watermark
observations: its licence is the name's RETIRED ownership, which a later generation's
retirement cannot mask.

**What it costs, stated rather than implied:** a rotation is sized by the whole
`$MQTT.inflight.` record population — the outcomes and closures of every unretired scope,
every ownership record, registers and markers — and every RETIRED `$MQTT_out` name costs
one consumer
lookup per rotation for the life of the epoch, almost always answered NotFound. Both grow
with history rather than with the live consumer population. The complete session-record
walk the other arms need remains its own per-pass cost.

**The accepted price is retention, and it is preferred to a loss**, the same trade course
E already took. A generation that reads current, or whose standing cannot be read, keeps
its nonterminal holds (carrying full application payloads) and its absent-generation
registers. A noncurrent one stays provable for as long as its authority stands and, once
its lifecycle retired, from the registry shard, which is never deleted within the recovery
epoch, so a later teardown never makes an earlier generation unprovable. (Its PUBREL
consumers do not wait on this: the PUBREL arm's licence is the name's RETIRED ownership
alone, and a discarded generation's PUBREL consumer is retired by the recovery executor,
which retires its name.)
Stream limits and `MaxAge` are not a solution, because their bound is implemented by
deleting the acknowledged payload. Stated in `docs/CONFORMANCE.md`.

**Absence is established by a complete walk, never inferred from a partial one — and that
is a narrower claim than "proven".** Candidates are listed *before* a complete walk of
`$MQTT_sess`, so a resource created between the two is never judged against a snapshot
that predates it; local in-memory sessions count as references, covering the
create-before-save window on this broker. What the walk plus this broker's residents
cannot observe is a session live on **another** broker whose record is absent — a resume
preserves the generation, so such a session still uses these names. That is
**[issue #40](https://github.com/nberlee/mqtt-nats-broker/issues/40)**'s false-absence
inference, and it is GATED rather than open: every destructive arm of this pass
additionally requires the candidate generation to read noncurrent in its authority, and
RETAINS without that (see the proof gate above; the PUBREL consumer delete's licence is its
RETIRED ownership instead). What survives is not the inference but its price: the
accepted, unbounded retention leak in `docs/CONFORMANCE.md`. The same bound is stated
once for the code, in `internal/mqtt/orphan_qos2_sweep.go`'s header. Ownership is the
`(client-ID hash, generation)` pair carried in the subject or durable name, never the hash
alone. An incomplete walk, an undecodable record, a client ID that does not hash back to
its subject token, or an unvalidatable generation aborts the whole destructive pass.

Under a live generation reference the pass reaps claims that are already durably TERMINAL,
and collects the retired affine `$MQTT.inflight.` register class with the copy and claim
each names; it skips every NONTERMINAL claim of a live generation, leaving it to an owner
resume that may never come
([issue #68](https://github.com/nberlee/mqtt-nats-broker/issues/68)). That skip is a proof
rather than caution — no fact such a pass could write is both true and terminal for that
population, and writing `Discarded` there makes a concurrent materializer withdraw an
unpublished copy for a session that never ended;
[issue #68](https://github.com/nberlee/mqtt-nats-broker/issues/68) carries the worked
interleaving.

**Two grace policies, and neither is an age.** `mqttOrphanSweepGrace` (five
minutes) covers construction windows — a resource created just before the record
save that references it — and applies to teardown markers, holds, assignments and
in-flight registers. The PUBREL consumer arm has none: a RETIRED name has no construction
window. `mqttQoS2ReleaseOrphanGrace` (one hour) applies to release
claims, which arbitrate against a releaser that may be paused between loading a
payload and delivering it.

**Nothing subtracts two timestamps.** There is no clock to compare against: a
JetStream store time is assigned by whichever server led that stream's Raft group
at that instant, four streams are four groups, and one stream spans several clocks
across a leadership change — so a fast leader's timestamp minus a slow leader's
says nothing about elapsed time. Comparing either against the broker's own
`time.Now()` is worse, for the reason the release claim's self-reported `At` was
rejected: the broker is an external client on its own host.

So a grace is a **stable-observation requirement** measured on this process's
monotonic clock. A candidate becomes eligible only once it has been seen,
unchanged and authoritatively orphaned, across a monotonic span at least as long
as the grace — and **never on the pass that first saw it**: the first valid
observation only records the identity, and a later complete authoritative pass is
what may qualify it. Any identity change restarts the wait (a record's stream
sequence, a consumer's durable plus `Created`, a teardown nonce), as does the
resource becoming referenced again. Stored timestamps are diagnostic only. Failed
or incomplete scans record nothing and authorize nothing, and a mutation is still
revalidated at the moment it happens, separately from that eligibility check.

The observation table is bounded, and when it is full it **refuses new entries
rather than evicting**. Evicting is what a cache does and is exactly wrong here: a
deterministic scan revisits candidates in the same order, so admitting each new key
by evicting the one due next would make every sighting look like a first sighting
and nothing past the cap could ever qualify. Refusing keeps a stable resident
cohort that ages, is acted on, and releases its slot; entries nobody has revisited
in a very long time are pruned so a vanished resource cannot hold a slot forever.
State that is **retained by design** — a `Lost` assignment, or a `Discarded` one
whose source is not yet proven closed — is resolved before any observation and
holds no slot at all: it needs no wait, since it is already durably terminal, and
it is exactly what accumulates. Letting it occupy the table would let one account
fill it and refuse every other candidate permanently.

Two consequences, both erring towards leaving state alone: a broker that restarts
more often than the grace never reaps, because quarantine is in-memory and starts
over; and convergence takes several passes rather than one.

**The hold dies before its fence.** A `discarded` marker is reaped by nobody at
teardown time — it is the only durable proof that a late releaser must lose — and
the sweep may retire an aged one **only** after destroying the hold record and
confirming it gone. (A releaser reaps one only where it can prove the marker never fenced
its exchange; that condition and its evidence are [issue #66](https://github.com/nberlee/mqtt-nats-broker/issues/66)'s.)
A releaser that preloaded the payload and resumes afterwards
then wins a fresh create-only claim against an empty subject, but its mandatory
authoritative re-read returns `mqttQoS2VerifyGone`, so it delivers nothing.
Reversing the two steps returns `mqttQoS2VerifyHeld` and fans the message out
again. An unclaimed hold is fenced by a fresh `discarded` marker before it is
purged, and every claim delete targets the exact sequence just read.

A record that cannot be *read* is still a fence — the claim write is a create-only
CAS, which fails while any record occupies the subject — so an aged unreadable
claim retires by the same route: purge behind it, then delete its exact sequence.
It is deliberately not deleted first and replaced with a fresh marker, because
that empties the subject while the payload is still there.

**One definition of an interpretable record, shared by every path that reads one.**
The reference walk fails closed on a record it cannot interpret, but the
post-snapshot re-reads are what actually authorize a mutation — so they apply the
same validation, not a subset of it. A record written after the walk whose client
ID does not hash back to its subject, whose generation is malformed, or whose
affine pair is inconsistent is **indeterminate**, never proof of absence: reading
it as "a valid record for a different generation" would discard a live assignment
or delete a referenced consumer along with its interest-retained copies.

**Every deletion target is validated against the record that names it.** A teardown
adoption deletes the `Cons`, `Drains`, `PubRel` and `Q2Aff` durables a marked record
carries, all copied verbatim, so a record naming another session's durable would have that
consumer deleted and its interest-retained messages with it. Each name is bound to its
session — a plain durable is `<idHash>_<nuid>`, the PUBREL and affine ones are fully
derived — and adoption checks all four.

**PUBREL durables under a RETIRED name are reaped, and they are the only consumer class
this pass reclaims.** (Not the only affine-consumer delete reachable from a sweep pass:
teardown-marker adoption still reaches `deleteTeardownTargets`, as above.)
`sweepOrphanedConsumers` lists `$MQTT_msgs` only and this pass reclaims no affine consumer
by absence since course E, so nothing else revisits a `$MQTT_PUBREL_<idHash>_<gen>`
consumer that a delayed CREATE resurrected under a spent name, or that a crash left
standing between its deletion's authorization and the delete; it would hold its
interest-retained PUBRELs forever.

The licence is the name's RETIRED ownership record and nothing else, and the same record
is how the candidate is found (above). RETIRED is reached solely through
`opAuthorizeDeletion`'s atomic batch, which in the same commit authorizes the resource's
deletion — every hold released, a disposal decision standing — and it is irreversible for
the epoch: admission is refused against a spent name, nothing may adopt a consumer
standing under it, and no successor reuses it. That is why the arm carries **no
quarantine, no reference gate and no instance fingerprint**: all three protected a
construction window — a consumer provisioned before the record that names it — which a
spent name does not have. A consumer resurrected under it is deleted the first time a pass
reaches the name, and a later resurrection on a later rotation. The record is not re-read
before the delete, since no supported transition revokes it.

Two checks remain per candidate. The session record is re-read as a conservative VETO: a
record that still names the generation or the durable, or one that is unreadable or
malformed, retains. Then the consumer is looked up: NotFound means nothing to do (the
usual answer for a long-retired name), any other failure retries on the next rotation,
and a consumer whose config does not match all three names the identity derives —
durable, filter subject and delivery subject — cannot be attributed and is retained.
LIVE-owned and ownerless PUBREL consumers are never candidates: LIVE means an obligation
may still depend on the name
([issue #40](https://github.com/nberlee/mqtt-nats-broker/issues/40) lets a
previous owner keep serving), and a MISSING
record is withheld, never read as permission. The class shares nothing with the affine
inventory and is deliberately not gated on it: an unreadable assignment claim suppresses
the affine CLAIM pass, and only that. It reads no reference either, but it runs after the
reference walk, so a walk that fails ends the pass before it (the conservative direction).

**The affine side is not a mirror image: the sweep's candidate-reclamation route no longer
infers affine-consumer deletion from ABSENCE.** That is course E's invariant, and the
wording is deliberate — it is not "nothing reachable from the sweep deletes an affine
consumer", which would be false. The sweep adopts abandoned teardown markers and finishes
them, and `deleteTeardownTargets` deletes `t.q2AffDur`; see the structural guard below for
what that route is and is not licensed to claim. What was removed is the inference from
absence, and the reason is that no positive fact can authorize it: a generation's standing
is about the **session** generation while the consumer is keyed by an **affine**
generation that outlives incarnations, so
`refs.hasInbound(idHash, ps.Gen)` and `refs.hasAffine(idHash, ps.Q2AffGen)` are different
keys and neither licenses the other. Consumer metadata has the same mismatch;
`NumPending == 0` is an instantaneous observation rather than a fence; and a record
re-read cannot tell "no session" from "a live session whose record is absent", which is
[issue #40](https://github.com/nberlee/mqtt-nats-broker/issues/40)'s own
premise. `$MQTT_out` is interest-retained, so a wrong delete destroys
acknowledged QoS 2 payloads — and the guards that read as defenses were not: a resuming
session ADOPTS the consumer through a create-or-update, which leaves
`ConsumerInfo.Created` unchanged, so the instance fingerprint cannot see it.

Assignments are still reconciled: an absent winner's claim is committed `Discarded`, and
claims are deleted only through `reapQ2AffClaim`, whose predicate refuses a claim marked
`Lost` and requires **both** `SourceAcked` and the copy to be absent. That two-sided
requirement is what makes the removal a leak rather than a no-op: with the consumer
retained the copy stays present, so such a claim is revisited every pass and reaped only
once another authorized actor removes or acknowledges the copy — a completed delivery
after an adoption, `settleRetiredAffineRegister`, or a lifecycle deletion (teardown,
rollback, a successful unwind). The accepted price is stated in `docs/CONFORMANCE.md`:
an unbounded correlated leak of the consumer, its copies and those claims, with no
automatic backstop, since the affine consumer's `InactiveThreshold` is deliberately zero
and `$MQTT_out` refuses `ConsumerLimits.InactiveThreshold`.

**The acceptance condition is behavioral**:
`TestOrphanSweepDoesNotReclaimAnAffineConsumerByAbsence` drives the real pass through every
state that used to authorize the delete and asserts the consumer AND its exact retained
copies survive, so a reintroduction fails it whatever syntax carries it.

Beside it, `TestQ2AffineConsumerDeletesAreInventoried` is a **drift alarm and an enforced
licence inventory**. It holds an exact, multiplicity-checked inventory of every
`$MQTT_out` consumer delete **in the package** — five sites — each with the reason it is
allowed to exist, plus the one call that routes a delete through a stream-generic
ephemeral helper. It has no reachability phase. Anything uninventoried fails, a duplicate
fails, and a stream that cannot be resolved to a named constant, a delete taken as a
method value, or a package-level function literal all fail CLOSED.

**Its claim is bounded to match its reach**, and this is deliberate: it detects direct and
common-indirect reintroduction, and is **not** a soundness proof, because AST analysis cannot
resolve Go function values, interface dispatch or reflection. Making it sound would need
closed-world type-checked SSA, which is disproportionate for an alarm the behavioral test
above does not depend on.

Of the five inventoried sites, `deleteOrphanPubRelConsumers` judges only `$MQTT_PUBREL_*`;
`ensureQ2AffineConsumerSubscription` and `finishQ2AffineUnwind` are session-fenced lifecycle
routes whose failure has no retry anchor; and `deleteTeardownTargets` (both its PUBREL and
its affine durable) is reached through teardown-marker adoption, and is carried as a
**known pre-existing call site with no claim that it is race-free**: a won `claimTeardown`
authorizes proceeding with lifecycle teardown relative to the claimed record, but it does
not fence a stale same-affine-generation peer's `beginQ2AffOp` and create-only claim CAS,
so `discardQ2AffClaimsFor`'s scan can be outrun. It is outside course E's change and it is
**outside [issue #40](https://github.com/nberlee/mqtt-nats-broker/issues/40)'s
closure too**, deliberately: this is AFFINE state, and
[issue #40](https://github.com/nberlee/mqtt-nats-broker/issues/40)'s licence
names the SESSION generation while the affine one outlives incarnations, so no retirement
proof can gate it. Under
[issue #40](https://github.com/nberlee/mqtt-nats-broker/issues/40)'s
supported-scope ruling that work is accumulated under
`docs/ROADMAP.md` chapter P rather than held against this finding, with [issue #67](https://github.com/nberlee/mqtt-nats-broker/issues/67)'s
proof-to-ack residual behind its second half.

**Two abort-capable siblings carry every refusal this pass makes about a claim.**
`advanceQ2AffClaimChecked` and `reapQ2AffClaimChecked` take a caller-supplied precheck;
`advanceQ2AffClaim` and `reapQ2AffClaim` are thin wrappers passing nil, so their existing
callers are unaffected. The precheck runs on EVERY attempt, against the record that
attempt will actually CAS, after the load and the existing identity fences and **before
`next := *cur`, before `mutate`, and before `mergeProven`** — the only placement that
vetoes. Carrying the same condition inside `mutate` cannot veto at all: `mergeProven`
runs after it unconditionally, and on an `AffineDone ∧ Lost` record `mergeProven` clears
`Lost` by itself, so the CAS lands with the closure having mutated nothing, normalising
the very shape the condition existed to refuse. The checked reaper applies its precheck
at TWO points — its own initial load, and inside the conditional `SourceAcked` advance —
and deliberately not a third after that advance returns, because the precheck is an
invariant that transition preserves and a post-return call is not a fresh load.

`reapQ2AffClaimChecked` also returns a typed outcome, `reaped` / `retained` /
`indeterminate`, because a caller that deletes an in-flight register only once the claim
it references is provably gone cannot distinguish those three from a function that
returns nothing. An authoritatively absent claim and a not-found delete are both
`reaped`; a refused precheck is `indeterminate`, never `retained`, since a refusal proves
nothing about the record and must not license a dependent deletion.

**The retired affine register class is collected with its copy and its claim.** A live
record protects such a register through the INBOUND session key, a different key from the
claim's affine one, so it needs its own arm. `settleRetiredAffineRegister` acts on what
the register's own source proves — and for an affine delivery the source IS the copy.
Where that source is `Complete` the exchange is over and the triple is resolved; a
nonterminal claim of the same assignment there is a CONTRADICTION and everything is
retained rather than trusted to the record-before-ack ordering. Where the source is
`Live` and the message at the register's own sequence sits on the copy the register
names, the register is durable evidence of a successful PUBREC, which licenses recording
`AffineDone` — deleting the copy at its exact sequence with a CONFIRMED delete, reaping,
and deleting the register LAST because it is the only proof of that licence. `Unknown`
and `Lost` settle nothing: an unreadable source is not an absent one, and a knowably gone
consumer means the delivery was lost rather than finished.

No stream gains a `MaxAge`: JetStream age eviction cannot perform this ordering or
these cross-stream proofs, so protocol state stays explicitly reconciled (every
stream's startup validator now rejects a global `MaxAge` — see "Stream
prerequisites"). The
inbound walk is bounded per tick by both a record count and a byte budget (the
message-get API returns whole records, so scanning a hold transfers its payload),
with a cursor seeded pseudo-randomly once per process and advanced sequentially
from there — random so a restart loop does not rescan the same prefix forever,
sequential so coverage inside one process is linear. The cursor is scheduling
state only.


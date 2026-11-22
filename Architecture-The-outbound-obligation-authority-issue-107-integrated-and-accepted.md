## The outbound obligation authority (issue #107, integrated and accepted)

**Status: integrated, and accepted with
[issue #108](https://github.com/nberlee/mqtt-nats-broker/issues/108).** Labels such as
row 5, 7a-7f, 8a-8c and the numbered cutover steps, here and in `docs/CONFORMANCE.md`,
name units of [issue #107](https://github.com/nberlee/mqtt-nats-broker/issues/107)'s
cutover plan, which that issue defines: rows 1-5 the ordinary QoS 2 slice (row 5 custody
and capacity release), 7a the shared QoS 1 conversion, 7b restoration and recovery, 7c
retained sends, 7c-lc, 7d and 7f retirement and deletion, 7e the shared acquisition
release fence, and 8a-8c the CONNECT ownership lifecycle. The record
classes, transitions and rules below are implemented, tested and mutation-checked, and the
supported outbound classes - ordinary QoS 1/2, shared-group QoS 1 (7a) and retained QoS
1/2 (7c) - run through the authority in production:

- An accepted CONNECT installs a SERVING authority in ONE batch with its session record
  (`acceptOwnership`; the shapes are under "An acceptance is one batch") and binds it
  before CONNACK. One ownership budget anchored at
  [issue #55](https://github.com/nberlee/mqtt-nats-broker/issues/55)'s stop covers every
  request and re-drive; the connection holds one tenure and one closing driver (8b).
- A QoS 1/2 delivery is ADMITTED (`admitInflightPublish` → `opAdmitPublish`), co-creating
  the register, its unsent marker, the exchange, the resource edges and the obligation's
  duty ordinal in one batch; a same-delivery replacement is composed by the replacement
  composer under the one lineage derivation ("An exchange's LINEAGE is carried").
- A supported obligation's frame leaves only through `writeAuthorizedFrame`, which
  consumes the acquisition for its live holder; the remaining bypass set is the two
  mixed emitter sites under "Boundaries and stated limits".
- The client's PUBACK, PUBREC (refused or successful) and PUBCOMP advance the exchange in
  the batch that re-phases its slot (`opAdvanceExchangeAck`), a drain completion advances
  it (`opCompleteExchangeDrain`), and an obligation destroyed untransmitted is ended
  durably (`opWithdrawUnsent`).
- Capacity and identifier custody are the exchange's (the custody ledger;
  `capacityAvailableLocked`), and a resume restores from the duty inventory (7b).
- A SUBSCRIBE claims its source consumer's name before the create
  (`opProvisionResource`); a name is never reused, use is arbitrated by name, and
  deletion is keyed by incarnation (7c-lc). A discarding teardown transfers its
  consumers to the recovery executor (7d), an acquisition is released only through the
  release fence (7e), a serving generation settles its displaced tenures (7f), and a
  closure certificate outlives its process and clears a dead holder's token (8c).

Only the experimental **affine** route stays on the
pre-[issue #107](https://github.com/nberlee/mqtt-nats-broker/issues/107) `storeInflightRegister`
writer, and its conversion is chapter P's. What is documented for that route is a
component guarantee, not the integrated one.

Every accepted connection is given an immutable output binding at construction, and
`writeSocket` consults that binding's gate under `wmu`. The gate is sealed on every close
and on a refused CONNECT by `mqttCertifyClosed`, and by a torn `writeAuthorizedFrame`
through `sealOutput` before it releases `wmu`. `finishAdoptedTeardown` asks the
metadata-release gate before it releases a session record.

That gate decides real generations: admission creates the generation's inventory ledger,
and every close, which is always a discard, writes a closure and a recovery root. It reads
the closure, the ledger, the root's reachability and the completion certificate, and is
vacuous only for a generation with neither a ledger nor a closure, which admitted nothing.
It never asks the caller for facts the caller cannot have.

### What it is for

A resume **preserves the generation**, so two brokers may legitimately operate one
session's subjects, and within a generation there is no fence. A teardown can therefore
destroy backing resources that an obligation admitted before it still needs: because
`$MQTT_out` is interest-retained, deleting the PUBREL consumer drops the records it
carries - the only evidence the client answered PUBREC - and a surviving register then
proves nothing. So a discarding teardown TRANSFERS those consumers to the recovery
executor (`transferLogical`); only a vacuous generation (nothing admitted, no closure)
takes the raw delete.

The invariant is:

> Retirement must not destroy the durable representation, or the completion route, of an
> obligation that was admitted before it.

It is **not** a sequence comparison, and nothing in it reopens a retired generation:
`sess.seq` is mutable, `ActionClaimSeq` is an ordering rather than an acceptance sequence,
the session object is not the tenure because resident reconnects rebind it, and every
reader of a generation's standing treats noncurrency as generation-wide and irreversible.

### The records

All live in the `$MQTT.inflight.` space of `$MQTT_sess`, because a JetStream atomic batch
is **per stream** and the authority must commit together with the exchange mutation it
authorizes. They are kept out
of
the register machinery's reach by a leading `ob` class token, which can satisfy neither
the
client-hash nor the generation validator; closure and outcome subjects also carry a token
count the register parser refuses. The authority subject carries the same count as a
register, so **token validation alone excludes it**, and a test pins that.

| Record (class token) | Meaning | Lifetime in the recovery epoch |
|---|---|---|
| authority (`auth`) | per client: which tenure may create outbound obligations, its revision, its state, and its lifecycle section | CAS-rewritten in place; purged when its lifecycle retires |
| lifecycle registry shard (`lreg`) | per shard: the lifecycle allocator and each client's active or retiring lifecycle | permanent, CAS-rewritten in place |
| generation closure (`closed`) | this generation is closed to new admission | create-only; purged when its generation retires |
| transition outcome (`txn`) | one attempted transition's verdict, under its scope (a generation or the lifecycle) | create-only; purged when its scope retires |
| exchange (`xch`) | the client-facing obligation, identified by a nonce; the packet identifier is an ALLOCATION belonging to it, never its identity | until its generation retires, or behind the inventory floor |
| action (`act`) | one acquired operation, carrying the ORIGINAL run, connection and tenure | until its generation retires |
| resource (`res`) | a backing resource and the obligations still depending on it, by role | until its generation retires |
| ledger (`led`), duty (`duty`) | a generation's inventory high-water and its predeclared duties | until its generation retires; duties also behind the inventory floor |
| name ownership (`own`) | a physical consumer name: absent → LIVE → RETIRED, never reused | permanent |
| closure certificate (`cert`) | one connection, of one broker run, can emit nothing more | create-only; purged when its generation retires |
| completion certificate (`done`) | a generation's retirement completed | create-only; purged when its generation retires |
| directory shard (`shard`) | recovery directory position | permanent |
| readiness (`rdy`) | affine readiness | until its generation retires |
| recovery root (`root`) | a closed generation enrolled for recovery | deleted at its exact sequence after its completion certificate |
| manifest (`pay`), chunk (`chunk`), retained `rel` | retained replay material and its PUBREL record | deleted at exact sequences by the named removal functions, or purged with their generation |

The subjects are class-first, `ob.<class>.<idHash>[.<generation>...]`, so one filter per
scope reaches every class of it; see "Generation retirement" and "Lifecycle retirement".

### Admission is arbitrated, not observed

Every transition that creates an obligation, acquires an action, transfers ownership or
closes admission contends on the authority record, and the exchange mutation commits **in
the
same batch**. An exchange installed without a winning authority transition would be an
obligation nothing authorized; an authority advanced without its exchange landing would be
an
authority that admitted nothing.

Each transition kind carries its own rule, and a kind with no rule fails closed at the
default. A first admission may not write a closure — otherwise it installs a SERVING authority
and a permanent closure for the same generation in one batch, after which an ordinary
admission passes the serving check while closure says the generation is closed.
`dispose-resource` is the only OBLIGATION/RESOURCE transition exempt from requiring serving
authority, because old-generation cleanup runs after closure; it is exempt from nothing
else, and it may address a resource of an EARLIER generation while a successor serves. The
ownership transitions naturally have other predecessor states: the acceptance shapes,
the bind, the teardown claim and release and the retirement controls each name theirs
(see "Lifecycles and generations").

### An ownership move is one batch with what it moves

An accepted CONNECT and a teardown each commit the ownership change and the session record
it is about in ONE atomic batch, so there is no proposal standing between two writes: no
reservation, no preparation, no metadata half and no receipt recording which half won.
What a handoff displaces is bound in that batch: the authority CAS at the predecessor's
sequence, the session record at the predecessor's record sequence, and, for a Clean Start,
the predecessor's closing members and outstanding entry, which is what stops a delayed
acceptance retargeting a successor. A creation displaces nothing and is arbitrated by the
registry shard's CAS. There is deliberately no kind that installs SERVING without
installing a pending acceptance, and no acceptance serves before its bind lands. The
shapes, their resolution and abandonment are described under "Lifecycles and
generations".

### The exchange phase is a durable, arbitrated fact

An exchange moves along its protocol by a transition, never by a handler assigning to a
field. The relation is **enumerated per QoS** rather than derived from the phase
ordering: an ordering check admits a QoS 2 exchange going from its publish straight to a
successful completion, which
discards the release the client is still owed, and admits a QoS 1 exchange recording a PUBREC
it never received. It is acyclic and strictly forward, so an ended obligation cannot be
resurrected to re-charge Receive Maximum and re-authorize output for a message the
client has finished with.

**An exchange ends in one of two ways, and they are different facts.** A QoS 2 exchange whose
PUBREC carries a reason code `>= 0x80` was REFUSED: per [MQTT-4.3.3] the sender must not send
a PUBREL and the exchange is over, with no ownership transferred and no release ever owed.
That is `rejected`, reachable only from `publish` and nowhere else — a successful PUBREC can
never be talked back into a refusal — and it is an ending on the same terms as `terminal`:
releasable, absorbing, and the phase at which a dependency may be released. Routing a
refusal through PUBREC-observed instead would put a permanent record on the store claiming
the client holds a message it declined, and would oblige a release nothing may emit. Each
ending has a pending-drain form for the same reason the completion does: the evidence is
durable at once, and the release still waits for the output to stop.

The advance CASes the exchange at the sequence it was read, so two brokers observing the
same acknowledgement produce one advance. It writes no authority record ("A completion
writes no authority record", below). Both the phase-only guarantee and the successor
relation are enforced at the **write boundary**, against the exchange as it durably stands
— not only in the helper that composes the transition. A guarantee that lived only in a
builder would be a caller convention: every check a transition can make about itself still
passes for a body substituted after it was built, and the CAS would succeed.

That boundary rule is keyed on the **member**, not the kind. An exchange member at a nonzero
expectation IS an advance whichever transition carries it, so scoping the check to
`advance-exchange` would leave the identical bypass one kind name away — `admit-exchange`
and `acquire-action` confine their members by nothing at all. An **action** member is
subject to the matching rule in its simplest form: it must always be create-only, because
an action is never rewritten. Its `Run`, `Conn` and `Tenure` are the original binding a
captured completion handler resolves against, and a retransmission is a new acquisition
counter rather than a replacement of the attempt that may still be executing.

Like resource disposal it does **not** require a serving authority, for the same reason: a
closed generation's obligation must still be able to END — its PUBCOMP arrives on the old
connection while the successor serves, and it writes no authority, so the successor's tenure
does not fence it. A kind that
demanded SERVING would leave that generation permanently unfinished, its charge held and its
identifier unreclaimable. It is confined to exactly that: it carries exchange members and
nothing else, never create-only, and it preserves the authority's state, generation, tenure,
ownership and lifecycle section exactly.

### A caller states intent; the mechanism composes the conclusion

Every operation this mechanism supports — accept, bind, claim a teardown, release it,
admit, advance, release an edge, authorize a deletion, complete a cleanup — is an entry
point that takes the operation's own arguments, **loads the state it reasons about**,
derives the
successor records, composes the whole atomic batch and commits it. A caller supplies
identities, a payload and the evidence its request rests on. It does not supply the
authority record that results, the predecessor it was derived from, the generation closure,
or a batch member of its own choosing.

Two layers, with different jobs, and both are kept:

- the **operations** own composition, so a caller cannot state a conclusion about stored
  state at all;
- the **write boundary** owns enforcement, and still re-derives every such fact from the
  store, so a composition bug cannot land either.

Every operation returns the HANDLE for the attempt it sent, frozen before the send. An
operation composes its own transition, so without it a lost acknowledgement leaves the caller
holding neither the transition nor its digest — and calling the operation again is not a
retry: it reloads the state, composes a different revision, and may be refused because what
it asks for already stands.

An operation also takes the ENTITLEMENT ITS CALLER CAPTURED — the generation and tenure it
decided under, the acceptance it means, the whole ownership it intends to close — and
compares it with what it loaded. The generation alone does not identify an ownership: a RESUME
preserves the generation and changes only the tenure, so a closure captured under one tenure
and delayed past a resume would otherwise match and end the generation its successor is
serving. Reading the current state says what is there; it does not
say which owner the request belongs to. A closure composed for G1 and delayed until G2 serves
would otherwise load G2 and end it, with every boundary check passing because the operation
itself had substituted the target.

### Every claim about stored state is checked at the write boundary

The rule is INVARIANT PRESERVATION, not member validation: given the state that stands and
the mutations a batch proposes, what must hold is the state the batch RESULTS IN. Checking
members one at a time is not the same thing, in two directions.

A batch is ATOMIC, so members that could never coexist can be written together — two
obligations on one identifier, two registers for one lineage, an action for an exchange the
same batch ends.

And a batch is not the WHOLE STATE, so a member that is legal against its own subject can
still contradict a record nobody touched: two admissions committed one after the other, each
carrying a single exchange, would leave two obligations outstanding at one identifier with
nothing within either batch to object.

Where this is enforced by reading standing state, an UNREADABLE record refuses. A record this
broker cannot interpret may be the one holding what the batch is claiming, and treating it
as absent is the inference the whole mechanism exists to remove.

**What the boundary enforces is relations between DURABLE RECORDS**, and that is not
everything. Three facts have no record to check them against and are the caller's: whether
another action for an exchange may still emit (`Outstanding`), which phase an acknowledgement
establishes, and whether output has actually drained — the difference between terminal and
terminal-pending-drain is a fact about a socket and a scheduler. The operation surface
documents these as preconditions; the conversion rows own the evidence that makes them true,
along with serialized output acquisition, closure evidence, complete backing-resource
selection and the physical cleanup result. Immutable action records cannot establish any of
them: an acquired action that has finished looks exactly like one still executing.

This is the rule for every record
[issue #107](https://github.com/nberlee/mqtt-nats-broker/issues/107) introduces
— the authority, the exchange, the action and the resource. **The register and its
unsent marker are the named exception, and it is deliberate**: the register's transition
rules are HEAD's own slot state machine (`inflight_slot_state.go`), applied by its
existing writers, and
[issue #107](https://github.com/nberlee/mqtt-nats-broker/issues/107)'s boundary
does not reimplement them. What it does enforce on that pair is what is entirely its own —
the marker is validated through the one marker decoder and is always create-only, so a hand-built
member cannot write an unattributed marker or describe a transmitted allocation as unsent
again — and a register member at a NONZERO expectation is REFUSED outright, whatever kind
carries it.

That was the deliberate restriction on admission:
[issue #107](https://github.com/nberlee/mqtt-nats-broker/issues/107) **creates**
a register and never
replaces one. Which occupant may be displaced by which allocation is the slot machine's
decision, and validating a nonzero expectation here would be a second definition of a
legal register step — while not validating it would let a hand-composed admission
overwrite a live past-PUBREC register, because an absent unsent marker is normal after
transmission and is not evidence that an identifier is free. Full REPLACEMENT (a fresh
obligation over a proven-unsent occupant) is still refused — `opReplacePublish`'s pair
mode is unbuilt — and becomes supported when it REUSES the slot machine's decision inside
this batch rather than calling an existing writer first and admitting afterwards.

**The row-3 acknowledgement re-phase is the one nonzero-expectation register member now
admitted, and it is not a replacement.** A client acknowledgement that ends a PUBLISH must
move the durable exchange off PUBLISH AND re-phase its slot in ONE batch, or recovery
would resend an already-answered payload under a fresh identifier — the exact at-most-once
break the exchange exists to close. So `opAdvanceExchangeAck` appends a register member at
the slot's current sequence carrying ONLY a state move: `mqttIsAckPhaseAdvance` recognises
it — the member equals the occupant in every field except `State`, moved along one of the
arrows `mqttAckSlotArrow` names, which is keyed on the slot's ORIGIN as well as the
acknowledgement's phase:

| slot origin | exchange phase recorded | slot result | acknowledgement |
|---|---|---|---|
| `publish` | `Terminal`, `Rejected` | `publish_terminal` | PUBACK, refused PUBREC |
| `publish` | `PubRecObserved` | `pubrel_intended` | successful PUBREC |
| `pubrel_ready` | `Terminal`, `TerminalPendingDrain` | `pubrel_terminal` | PUBCOMP |

`checkAckPhaseAdvanceMembers` binds the member to the batch's exchange by lineage,
packet identifier and generation, AND to the exchange's validated standing phase
(`checkExchangeOverwrites` returns it; `mqttAckExchangeOrigin` names the phase each slot
origin requires — `publish` beside `Publish`, `pubrel_ready` beside `PubRecObserved`),
because the successor table admits two routes into Terminal and only the origin says
which arrow a member is. The coarse kind gate and the token-installation gate name the
three slot states an advance may carry through one helper, `mqttAdvanceKindSlotState`.
It is not a replacement because it re-mints no identity: same nonce, same lineage, same
allocation, one field moved along the slot machine's own arrows.

**An exchange advances only beside its slot.** Every advance-exchange batch carries
exactly the slot member that records the same answer: an acknowledgement re-phase
(`opAdvanceExchangeAck`) or the holder's token clearance (`opCompleteExchangeDrain`).
`checkAckPhaseAdvanceMembers` refuses an advance with no slot member at all, so the
exchange recovery reads can never have moved while the slot it reads beside it says
otherwise. The PUBLISH branch has no pending-drain arrow: an acknowledgement (a PUBACK or
a refused PUBREC) over a PUBLISH slot whose action token is still live writes nothing —
the terminal attempt returns not-done while a holder may still act, and its continuation
re-attempts after the drain — so the ending lands as `Terminal` or `Rejected` beside
`publish_terminal`. Only PUBCOMP reports outstanding output (`mqttPhaseForAck`). The
successor table (`mqttExchangePhaseSucceeds`) is a PHASE relation and still lists `Publish
-> TerminalPendingDrain`, `Publish -> RejectedPendingDrain` and `RejectedPendingDrain ->
Rejected`; a candidate move must also satisfy the batch rules, and no batch can carry
those three, so no stored exchange stands in `RejectedPendingDrain` and no PUBLISH-origin
exchange in `TerminalPendingDrain`. The PUBREL branch differs on purpose: a PUBCOMP over a
live PUBREL action records `TerminalPendingDrain` AND moves the slot to `pubrel_terminal`
with the token, custody and `Acq` kept, because `pubrel_terminal` with a token is already
the gated shape (`finalizeTerminalSlot` refuses disposal while it stands); the boundary
requires the pending phase exactly when a token stands.

**One class gate for every acknowledgement arrow.** `ackExchangeFor` answers, once, what
an acknowledgement of a slot must advance, and both entry points ask it. An experimental
affine slot (its source durable carries `mqttQ2AffineConsumerDurablePrefix`) has no
exchange — its conversion is chapter P's — so it is slot-only and no exchange is read.
Every other slot, a shared-group QoS 1 slot included since 7a, is ORDINARY. An ORDINARY
slot is admitted beside its exchange in one `opAdmitPublish` batch, so its acknowledgement
advances both records atomically — and an ordinary slot whose exchange is absent,
unreadable, or names another obligation is REFUSED: nothing is written, and the caller
keeps its own continuation. There is no legacy route. The only non-test writer of an
exchange-less register is the experimental affine admission, prefix-classified; an
ordinary slot without its exchange is either a transient read failure or a shape this
broker does not write, and completing it slot-only would leave the obligation's durable
record saying nothing about the answer.

**Every acknowledgement arrow of an ordinary exchange is wired.** The terminal arm
(`attemptTerminalRegisterRelease`'s `case mqttInflightPublish:`) carries a PUBACK to
Terminal and a refused PUBREC to Rejected; on refusal it returns false and its scheduled
continuation re-attempts at the capped delay. A SUCCESSFUL PUBREC goes through
`intendPubRelSlot`, which for an ordinary obligation now commits `publish ->
pubrel_intended` on the slot and `Publish -> PubRecObserved` on the exchange in the same
batch, the phase derived by `mqttPhaseForAck` rather than chosen. A PUBCOMP goes through
`mqttTerminalizeOnPubComp`, which for an ordinary obligation commits `pubrel_ready ->
pubrel_terminal` with `PubRecObserved -> Terminal` (no PUBREL action live) or `->
TerminalPendingDrain` (a live PUBREL action) — PUBCOMP ends the exchange whatever its
reason code, and the slot token is the LEASE a live PUBREL output holds — an ordinary
PUBREL acquisition now writes its action record in the same batch as the token (row 2,
below), but the record is immutable and says nothing about whether output is still
executing, so a live token is what makes the ending pending-drain; no PUBLISH action can
be live at `pubrel_ready`. All three callers reach the batch
through one route, `advanceExchangeAck`. PUBCOMP's loop is bounded by the foreground
budget `mqttForegroundAcquireAttempts` (the foreground-priority section below) and ends in
one resolving read, because a failed final attempt may hide a landed batch; its exhaustion
closes nothing, so PUBREC's longer budget is not imported.

**The exchange carries no separate "PUBREL owed" phase.** Phase value 3 is RESERVED: it
named a PUBREL-owed phase that stated nothing PUBREC-observed does not — every consumer
treated the two alike, and the canonical PUBREL's identity is the SLOT's fact, bound by
the rebind's readback proof — and nothing ever wrote it. `mqttValidExchangePhase`
refuses a persisted 3 as an unsupported shape (never read as PUBREC-observed, never
renumbered away); the successor table's QoS 2 release arrow is `PubRecObserved ->
Terminal | TerminalPendingDrain`.

**The PUBREL drain completes a pending-drain completion.** When the exact holder of a
`pubrel_terminal` slot's token drains it, `opCompleteExchangeDrain` clears the token and
advances `TerminalPendingDrain -> Terminal` in ONE batch (standing authority, like the
acknowledgement). Split, a lost response on the clearance would hit the drain's "token
already gone" early return and leave the exchange reading "drain owed" for ever. The
boundary admits the clearance member (`mqttIsDrainTokenClearance`: only the token and its
custody cleared, state and `Acq` kept) only beside an exchange whose standing phase is
`TerminalPendingDrain`. The token clearance is sufficient evidence HERE because it is the
settlement of the PUBREL's output lease, fenced at the slot and authority sequences, and
no execution can still be running under it: the write entry requires the live token, and
no drain of a holder can begin while its frame is being written (the next section); it is
not the identifier-release conjunction, which is the allocator's (row 5: no scheduling
entry, no custody-ledger charge and no live send hold). After an acknowledged batch the
drain reads the slot back for
its own sequence (the op returns the authority's), and a landed-but-lost batch is
recognised by the re-read (the token gone from THIS exchange's `pubrel_terminal`) and
finalized, not dropped.

**No canonical PUBREL is acknowledged before its completion is recorded.** On
interest-retained `$MQTT_out` the canonical PUBREL is the one record a retry, a redelivery
or a restart needs. `mqttTerminalizeOnPubComp` reports whether the completion is durably
recorded (`mqttPubCompResult.recorded`; false means UNCONFIRMED, not absent), and an
unrecorded completion WITHHOLDS the ack and hands it to the completion worker
(`pubcomp_completion.go`). The worker owns its record alone (`sess.pubCompOwed`, keyed by
identifier and exchange nonce), because the pending entry is only the identifier's
terminal reservation and carries no ack. AckWait still re-offers the unacked PUBREL
meanwhile; the delivery callback WITHHOLDS it while that reservation stands, neither
re-sending nor acknowledging it ("A PUBREL exchange decided complete is not admitted
again"). It retries at the capped delay, sends every withheld ack once the completion is
recorded, and detaches (acks taken and record removed in ONE critical section, so a
concurrent install either joins before or starts a new record) while keeping its cleanup
ownership until the outcome settles. A closed worker gate retires it with its acks unsent:
an unconfirmed completion's record is still unacked (it redelivers after the resume, or —
if the batch landed — recovery finalizes the terminal slot), and a recorded cleanup's
continuation is the terminal slot recovery finalizes. It never consumes a delivered
entry's acknowledgement debt and never frees its capacity.

**A terminal cleanup acts on the observation it reads.** Its reference may predate another
holder's acquisition of the same exchange — a redelivery that passed the callback's check
just before the PUBCOMP converted the entry, a peer's completion after recovery's
snapshot, an ambiguously resolved acquisition — and the gated reap refuses a destructive
disposition whose transmission counter disagrees with the stored one (C-I). No
redelivery's own PUBCOMP comes to finish such a slot, so every terminal-cleanup site that
adopts a fresh read adopts it WHOLE — sequence, state and counter (`adoptObservation`):
`mqttTerminalizeOnPubComp`'s loop head and its exhausted re-read, the retained owner
(`attemptRetainedCleanup`), the drain's token-already-gone terminal branch, and recovery's
lost-response readback. `finalizeRecordedPubComp` adopts no counter: the advance it
follows was conditioned on the loop head's read, which pins it. C-I still holds, and a
reference captured before an acquisition still cannot release under it. A live token makes
finalize `HeldByAction`, so nothing is disposed under a holder; every acquisition rewrites
the register, so the reap's own fresh read, fenced on the adopted sequence, refuses a slot
that moved after the observation; at `pubrel_terminal` the counter cannot move at all (an
acquisition requires `pubrel_ready` with an empty token); and a PUBREL whose bytes may
have left still holds its identifier through
[issue #91](https://github.com/nberlee/mqtt-nats-broker/issues/91)'s PUBCOMP wire debt on
the send hold, independently of the slot.

**One owner for every unsettled cleanup of an ordinary completion.** Every path that
cannot settle an ordinary exchange's terminal finalize inline — the drain's (post-batch
read failed, indeterminate finalize, landed-lost batch), the PUBCOMP handler's
recorded-but-indeterminate outcome and its NONLOCAL `HeldByAction`, and recovery's
indeterminate finalize — goes to the completion worker through `ownTerminalCleanup`,
never to `retainAndReconcileTerminal`, which refuses to enrol over a delivered entry;
affine slots keep that helper (the class is `mqttDurIsSlotOnlyClass`'s,
stated once, so an unreadable exchange never selects a slot-only route). Settlement is
per outcome: `Done` releases only the nonce-bound placeholder; `RetainedReoffer` hands
the identifier exclusion on (`releaseRetainedTerminalReservation`) and, in the same
critical section, enrolls the slot's retained-cleanup owner (below); `HeldByAction` is
settled only when THIS process's live action holds exactly the durable token finalize
saw (`localActionHoldingLocked` — an exclusion or an older action reserves the identifier
but proves nothing about which drain clears the token); otherwise the placeholder stays
and the worker keeps re-checking. A permanently dead holder is not settled by retrying:
its exchange reads `TerminalPendingDrain` (drain owed) and its identifier stays held.

**A retained terminal slot is owned until its cleanup completes.** Every `RetainedReoffer`
arm — the PUBCOMP handler, the completion worker, the retry worker, recovery and the
holder's drain — installs the identifier exclusion and enrolls ONE owner per exact slot
identity (subject, allocation nonce, source durable and sequence, store epoch) in the same
critical section (`retained_terminal_cleanup.go`). The owner re-runs the terminal
finalizer under the register's fresh observation — sequence, state AND transmission
counter (`adoptObservation`), because the reference it was enrolled with may predate
another holder's acquisition and the gated reap refuses a stale counter — with capped
backoff and no lifetime cutoff: an attempt count paces it and never retires the
obligation. A matching register not at `pubrel_terminal` ends the owner, because source
settlement never manufactures a PUBCOMP. Every confirmed source settlement — the disposal
continuation, a cleared or resolved retirement, recovery's fresh retirement pass and the
successful PUBREC confirmation — wakes the owner of the same allocation BEFORE the settler
drops its own ownership, so the slot's exit follows the settlement rather than a poll. A
retained arm that runs late, after another owner already finished the slot, re-installs an
exclusion over an empty subject; the finalizer's first-read absence lifts it, fenced by
the instance captured before that read, the same rule its confirmed-delete arm applies. An
owner refused worker admission at shutdown gets one last attempt in Phase 3b
(`finishOwedRetainedCleanups`); what it cannot finish stays durable for the next resume.

**The recovered PUBREC.** A drained QoS 2 delivery's PUBREC persists its drain intent
before its exchange advance (`recordPubRelIntent` precedes `intendPubRelSlot`), so a
crash or takeover in between leaves durable PUBREC evidence beside an exchange at
PUBLISH. Every route that interprets such evidence records that PUBREC through the one
PUBREC arrow (`recordRecoveredPubRec`: slot `publish -> pubrel_intended` with `Publish
-> PubRecObserved`, identity-bound, re-read on a lost response, no packet fabricated, no
materialization enrolled) before it lets a PUBREL reach the client: recovery's route B
(`phaseRecoveredPublishSlotToReady`, then the ordinary canonical rebind from
`pubrel_intended`; a crash between the two is the ordinary owed-materialization shape),
the drain resume (`recoverDrainPubRels`, before both its confirm and its recreate
branch; unresolved withholds that drain for this resume), and PUBREL admission, which
records it from the delivered record itself and then takes the direct arrow from
`pubrel_intended`, so the live connection makes progress on the next re-offer. The
direct arrow's `publish` origin is refused for an ordinary slot
(`acquireActionFromPublish`); affine keeps it (a shared delivery is QoS 1 and has no PUBREL).

**Recovery finishes an ordinary slot only on its exchange's word.** Recovery's
"finished" proof for a `pubrel_ready` slot — no canonical PUBREL and a complete source —
is an ABSENCE, and since the source is acked at PUBREC it reduces to "no record". It now
serves only the slot-only classes. An ordinary `pubrel_ready` slot is finished when its
exchange, read for the exact obligation (epoch, generation, lineage, identifier, QoS),
durably reads `Terminal`: positive evidence the PUBCOMP was recorded, which is the shape
a store that revives a limit-evicted register version leaves (MAXMSGSPER-REVIVAL,
`docs/known-upstream-issues.md`, reproduced on a clean shutdown). Recovery then only
reflects that fact into the slot and finalizes it; it writes no exchange.
`PubRecObserved` and `TerminalPendingDrain` keep the reservation.

The PUBREC path has no scheduled continuation of its own — a "not recorded" outcome rolls
the PUBREC back and closes the connection — so it re-attempts IN LINE: after any error the
next attempt re-reads the slot and the authority and submits again. It has its own budget,
`mqttPubRecAdvanceAttempts` (8), spaced by an independently jittered 10-25 ms wait taken
before each fresh read and never between a read and its batch, with no lock held. The
budget differs from the provisioning loops' `mqttInflightStoreAttempts` (3) and the
foreground acquisitions' `mqttForegroundAcquireAttempts` for a reason: a successful PUBREC
records a monotone acknowledgement under the STANDING authority, valid across a handoff,
so it may legitimately outlast a burst — the send's own token drain, a resuming CONNECT's
successive ownership writes — where an acquisition authorizes new work under a pinned
tenure a handoff should defeat, and its exhaustion leaves the delivery pending rather than
erroring the connection. Nothing in the loop establishes that a failed attempt was refused
rather than lost: a batch that landed behind a lost response is found by the next
attempt's read as past PUBREC and resolved as Confirmed. Eight spaced attempts mitigate a
contention burst and guarantee nothing against sustained contention. The sustained
contention that exhausts them in practice is the session's own: while a resuming session's
redeliveries are admitted and acquired, each rewrites the authority and its registers, and
the foreground-priority protocol makes only the client's registered background actors (its
session workers and recovery visits) yield to this advance, not those. That is
[issue #128](https://github.com/nberlee/mqtt-nats-broker/issues/128): the resulting
connection drop is a nonblocking residual in `docs/CONFORMANCE.md`, with its dossier in
[issue #139](https://github.com/nberlee/mqtt-nats-broker/issues/139). An acknowledged
batch is itself the proof that the intent is durable, so `Confirmed` is returned without a
readback (a failed read there would turn a durable intent into a closed connection); the
slot sequence is refreshed best-effort because no later CAS uses it as a base. Exhausted
attempts conclude nothing — a timed-out attempt may have committed — and the resolving
re-read decides between Confirmed, NotRecorded and Unresolved. The extra reads, the larger
batch and any backoff (70-175 ms at most, none on a first-attempt success) add latency
before the PUBREL store while the identifier stays held throughout, so they open no
identifier-reuse window and carry no residual.

After this, the only ordinary QoS 2 exchanges left at PUBLISH are the ones the client has
not answered, a completed exchange reads a durable ending (`classifyExchangeDuty`:
MayResolve), and one whose PUBREL output is still live reads "drain owed". The capacity
and identifier release is the custody ledger's (row 5). What a release executor still
lacks is re-materialization
of a PUBREL whose canonical record vanished for a reason other than PUBCOMP (rows 6/7b;
`docs/CONFORMANCE.md`).

**Authority contention is re-attempted under a pinned entitlement, not classified.** The
acknowledgement advance rewrites the authority (Rev+1) on every ending, so the authority
is now a frequent writer on a live session. Every OTHER authority writer that a concurrent
acknowledgement can lose a CAS to must re-attempt rather than treat the rejection as a
decision. The two live-session writers on this path — the SUBSCRIBE source-name claim
(`opProvisionResource`) and the send-path output acquisition (`opAcquireAction`) — adopt
the admission ladder's contract exactly: a **bounded re-attempt on ANY error** after an
authoritative re-read of the authority (each op re-reads it internally) and the register.
There is deliberately no predicate that enumerates which pre-submit check a concurrent
commit tripped — the sequence check, the inventory ledger (`checkInventoryMembers`), and
the batch CAS itself are all just "the store moved", so the class is closed by the ladder
rather than by a list of predicates.

Ownership is what makes a blind re-attempt safe, and it is **pinned outside the loop**:
the entitlement (`Gen`/`Tenure`) is captured ONCE and passed on every attempt, never
re-read per attempt. For the output acquisition it is not even read from the store: it is
the **connection's own accepted entitlement** (`c.outboundEntitlement`), recorded once by
the CONNECT accept loop from the pair its acceptance installed (`acceptOwnership`). A
per-call read of the serving authority pins nothing across calls — the next redelivery, or
admission's own outer loop, would read the successor's tenure — so a displaced connection
whose session object still believes it serves would acquire under a tenure that is not its
own. With the connection's pair, `opAcquireAction`'s guard refuses every acquisition that
connection makes after a takeover, reported as `errMQTTEntitlementEnded`, which is
TERMINAL for the delivery (admission returns without redispatching). A connection with no
accepted entitlement acquires nothing. A takeover always changes the pair: a resume keeps
the generation and installs a new tenure, and a Clean Start installs the lifecycle's next
generation. With the entitlement pinned, a takeover
mid-loop fails the op's own captured-entitlement guard ("an entitlement that has moved
on") on every attempt, so the loop exhausts its budget and resolves rather than acquiring
output for a displaced binding under the successor; a mere sequence bump keeps the same
entitlement and re-CAS's to success. That distinction — a takeover ends the attempt,
contention retries it — is the op guard's, not an error string's. An AMBIGUOUS outcome (a
lost response whose write in fact landed) is left to the resolver and the orphan sweep:
the acquisition's landed token is seen by the premise re-read and routed to
`resolveUnacquiredPublishAction`; a late-landing provision leaves a PENDING resource its
readiness gate withholds and the sweep reclaims. The advance itself does NOT re-attempt:
on a CAS rejection its arm returns false and the terminal continuation re-runs it.

**The CONNECT's acceptance and bind reconcile rather than re-attempt blindly.** A resuming
CONNECT's acceptance and bind contend with the old connection's acknowledgement advances
too. A blind loop would be wrong for them: a re-sent acceptance whose first send landed
would be refused by the very state it created. So each failed send is resolved by
re-reading the authority (see "An acceptance is one batch"): an acceptance whose nonce the
authority names, or a bind whose outcome landed, HAPPENED; a frozen batch whose authority
expectation went stale can never land and is recomposed against what stands;
same-subject contention re-sends the same frozen batch. Re-sends and recompositions draw
on the CONNECT's allowances (the create-retry allowance for 10164, and
`mqttOwnershipStepReattempts`, 4, for the rest), constructed above the `restoreSession`
label so no re-drive replenishes them, and on the absolute ownership deadline; the
deadline bounds starting another attempt, while the store calls already running are
bounded by the JetStream request timeout. Historical success authorizes nothing: the
bind needs the exact pending acceptance. The `testTransitionCommit` seam on `mqttJSA`
wraps the store comparisons and the send, which is where a test lands the racing write or
loses the response.

Three rules are facts about stored state that the helper COMPOSING a transition cannot
enforce: the exchange's phase-only guarantee, the authority **predecessor** every kind
rule reasons about, and the **zero dependency count** a deletion authorization rests on. A
helper is optional: every check a transition can make about itself still passes for a body
substituted after it was built, and the CAS passes because the sequence is right.

`commitAuthorityTransition` therefore compares, after every self-contained check and before
it composes the batch:

- the **predecessor** against the standing authority at `PrevSeq`, by byte equality over the
  marshalled bodies — a field-by-field comparison would silently stop covering whatever is
  added next, which is how a pending acceptance would become erasable again. Without it a
  caller copies the standing SERVING authority, calls it CLOSED at its real sequence, and
  reopens a generation over live ownership with no teardown and no permanent closure.
- every **exchange** member that overwrites, as described above.
- every **action** member, against the exchange it emits for AS THIS BATCH LEAVES IT: that
  exchange must exist, its resulting phase must admit this packet, and the identifier the
  bytes will carry must be the one the exchange holds. Reading the store would be reading
  the state BEFORE the batch, and a batch is atomic — so one batch could otherwise acquire
  emitting output beside the very advance that ended its obligation, each half legal alone.
  The operation surface derives all three, which makes the surface correct and says nothing
  about a member composed some other way.
- WHICH KIND may carry a member that creates one. The kind rules confine members for every
  kind that has a member rule, and the ownership kinds have none — so a closure, including
  the one an abandoned claim must make, could carry a fresh exchange and its action and
  acquire emitting output in the transaction that ends the generation. New work is admitted
  by an admission and acquired by an acquisition, and by nothing else.
- that a **register** says what its subject names. A slot is NAMED by its subject and SAYS
  what it is in its body; a record stored under one identifier while claiming another is one
  nobody can use, because recovery treats the disagreement as unreadable and retirement
  declines to delete what it cannot interpret — so the allocation is stranded for the whole
  recovery epoch.
- that an admitted exchange and the register it is admitted WITH describe ONE obligation:
  the exchange's nonce is the register's lineage, and the two agree on the identifier and
  the QoS. Change only the exchange's identifier and both records still pass their own checks,
  and the batch installs an obligation whose allocation disagrees with the register recovery
  will read — an acquisition takes its identifier from the exchange, recovery takes the slot
  from the register, and one obligation holds two. **An exchange is admitted only with its
  register**: an admission carrying an exchange and no register for its lineage is refused
  (`checkPairBindings`), because an exchange no slot answers for is an obligation no
  acknowledgement route can complete (`ackExchangeFor` refuses an ordinary slot without its
  exchange, and the reverse has no slot to answer at all). The rule is two-directional, like
  the register's: a register allocated with no exchange is refused too. The pair must also
  START together: an admission is an obligation's beginning, so the register beside it sits
  at its publish — one already terminal is a slot recovery treats as done and eligible for
  cleanup while this mechanism would still permit another PUBLISH, and one at a PUBREL
  state describes an ownership transfer an admission has not made. One obligation holds
  ONE allocation within a batch: two registers carrying a single lineage at different
  identifiers are two recovery allocations for an exchange ledger that knows about one, and
  that is reached by ADDING a member rather than substituting one.
- that a **marker** is minted WITH the register it names, never on its own, and names that
  register's own allocation nonce. A marker's presence means nothing has been transmitted
  under this pair identity, and a transmission records itself by DELETING it — so its subject
  is then free, and a create-only write alone would succeed and claim an allocation is unsent
  that has already been sent. Recovery would read the matching marker, call the delivery a
  first transmission, and put DUP=0 on a retransmission, which is the one direction
  [MQTT-3.3.1-1] forbids.
- that an identifier a batch claims is held by NOTHING ELSE still outstanding, including
  records the batch does not touch, for EVERY admission — and that the enumeration which
  establishes it was COMPLETE. Since
  [issue #114](https://github.com/nberlee/mqtt-nats-broker/issues/114) the enumeration is
  the generation's INVENTORY `[Lo, Hi]` ("The inventory floor"), read at the ledger
  sequence this batch's own ledger member CASes: every exchange's duty is allocated in the
  batch that creates it, so the range covers every obligation the floor has not proven
  ended and reclaimed, and an admission or a floor advance landing after the read makes
  the batch lose its CAS. An unreadable position or exchange inside the range refuses, and
  so does a traversal that could not complete. A create-only member excludes another
  writer at ITS OWN KEY and says nothing about a different key describing the same thing,
  so exclusivity is read from the inventory rather than left to any one record's
  create-only write.
- that one identifier carries ONE OUTSTANDING obligation per batch, computed from the
  state the batch RESULTS IN. Two obligations left outstanding at one identifier are two
  messages a client can only answer ambiguously, because an acknowledgement names the
  identifier and nothing else. Two ADMISSIONS on one identifier in one batch already collide
  on their registers' shared subject; what this rule reaches is the mixed shape. An ADVANCE
  counts: a batch moving one
  exchange along its protocol while admitting another at its identifier is the same
  collision through two kinds of member, and only an ENDING gives an identifier up.
- that one obligation acquires ONE action per batch. Two actions for a single exchange land
  together and are therefore executable together, which is exactly the serialization the
  acquisition rules impose — another transmission waits while an acquired action may still
  emit. Their subjects differ, because the acquisition counter is part of the name, so
  nothing about the members themselves objects.
- an **action**'s acquiring transition and tenure, which are immutable evidence a captured
  completion handler resolves against and which the decoder only checks the SHAPE of. An
  action naming the tenure a resume displaced would be permanent evidence attributed to
  ownership that never authorized it.
- every member that CREATES a record: "nothing to compare against" is not the same as
  nothing to check. An exchange is admitted at its PUBLISH, naming this transition and
  this tenure — otherwise an admission whose body says TERMINAL simply commits, because
  the successor relation is only consulted for an advance, and a dependency release then
  accepts that fabricated ending. A resource is provisioned LIVE, owing nothing and
  authorizing nothing, and only by the kind whose rule requires a serving authority —
  otherwise a disposal, which is deliberately permitted after closure, becomes a way to
  provision under a closed generation.
- the **generation** an acceptance installs, against the lifecycle's allocator: it must be
  exactly `(L, NextGenOrd)` and advance it (`mqttCheckInstallsNextGeneration`). A closure
  is purged when its generation retires, so freshness can no longer rest on a closure's
  absence; the allocator says it by arithmetic on one Valid authority, and a generation is
  installed ONCE.
- every **resource** member that overwrites, against the resource's own state machine:
  identity never moves, **at most one** named edge is added or removed — an authorization
  and a cleanup completion change none — an added edge
  must name an
  exchange this same batch creates, a removed edge must name an exchange standing at an
  ENDING, completed or refused,
  an authorization requires the list to be empty when that CAS wins, and nothing may be added
  or resurrected afterwards. Without it a caller supplies `DELETE_AUTHORIZED` with no
  dependents over a resource several obligations still need.
- the **acceptance slots** (`mqttCheckAcceptanceSlots`): a registry member only on a
  creation and on the lifecycle fence, and only the client's own shard; a session record
  only on the acceptance shapes, the bind, the teardown claim and `accept-abandon`, and
  only this client's record.
- the **generation rules** and the **outcome scope**, against the authority the batch
  CASes, and, read from the store at the send, the **generation fence's licence** and the
  **lifecycle fence's registry member** (see "Lifecycles and generations").

What an ownership move displaces is bound at the write, not only at composition: an
acceptance's record member CASes the record at the sequence its predecessor names, so a
delayed handoff composed against session A cannot overwrite a session B standing there,
and the authority CAS at `PrevSeq` binds the ownership. A sequence is a position, not an
identity, which is why the authority's byte comparison above is what names the
predecessor. A creation displaces nothing; the registry shard's CAS arbitrates it.

### The boundary reads what it re-reads in one request

The store comparisons above re-read, member by member, the records a transition overwrites
(a member carried at a nonzero expectation is checked against what stands at its subject)
and, for an acquisition, the exchange each action is acquired for. Each of those subjects
is known from the transition alone before the first comparison runs, and each read was
already taken after the transition was composed and before it is submitted. So
`commitAuthorityTransition` requests them together, in one pipelined message GET
(`withBoundaryPrefetch`, `outbound_boundary_prefetch.go`), at the start of that window,
and runs the comparisons, unchanged, against a view of the assistant whose
`loadLastMsgFor` answers the FIRST read of each prefetched subject from that response,
message or error alike, exactly as the direct read returns it.

**One answer per subject.** Every later read of a prefetched subject, and every read of
any other subject, goes to the store. A comparison that re-reads to observe progress (the
inventory traversal re-reads the ledger when it finds a position crossed, and restarts
with the stale-expectation error the admission contention extension relies on) still
observes it, and two comparisons reading one subject see what they saw before: the first a
read from the start of the window, the second a read from the store.

**Why reading earlier is the same read.** A member the batch writes is fenced at
submission by its own expectation, exactly as before. A read-only judgment (an action's
standing exchange) was never fenced by its read: an acknowledgement advance is
authority-free, so the authority CAS does not order it against an acquisition; the shared
register CAS does (the advance re-phases the register the acquisition rewrites with its
token, each at its read sequence), and the prefetch leaves that untouched. A subject whose
request got no reply is read from the store; a batch that timed out partway keeps the
replies it received; a prefetch with no reply installs no view. The read fault seam
(`mqttTestLoadLastMsgHookV`) still runs before every answer. The view lives for one call
of the comparisons and is never shared between transitions.

### Admission readiness reads the name ownership once

**Admission readiness reads the name ownership once** (`readyDependencyInc` and
`readyForUse`, `outbound_admit_orchestrate.go`). For each dependency, serially and
stopping at the first refusal: the name ownership (physically: a 404 is absent, any
other failure an error), the resource that record names (LIVE, a logical-use kind,
undisposed), the resource naming THIS durable on THIS owned stream and the record naming
THIS client, the ownership's state and owner, the owned stream's inactivity limit, and
the physical consumer. Dependency 1 is judged completely before dependency 2 is read.
The record that resolved the incarnation is the one judged: the equalities a second,
client-checked read of the resource's own name used to supply by construction are
explicit refusals. A LIVE name's owner cannot change
(`mqttNameOwnershipTransitionLegal`), so a second read could only newly see it RETIRED,
which the write boundary refuses (`ownedLive`). The judgments are shared with the tagged
`testReadyForUse` helper (`mqttJudgeReadyResource`, `mqttJudgeReadyOwnership`,
`mqttJudgeReadyStream`).

**The per-delivery STREAM.INFO stays.** A stream `ConsumerLimits.InactiveThreshold` is
not pushed onto existing consumers, but it is substituted into a zero-threshold consumer
whenever the server re-adds one (see "JetStream behaviors this design depends on"), so
the consumer's own configuration does not show a limit the next re-add will apply; the
stream's does.

**What it costs.** Requests per dependency and per admission attempt:

| Class | Requests |
|---|---|
| admits | 4 |
| ownership unreadable or absent | 1 |
| resource unreadable, absent, wrong kind, not LIVE, disposed | 2 |
| ownership names another client | 2 |
| resource names another consumer or stream | 2 |
| ownership not LIVE or another owner | 2 |
| stream inactivity limit | 3 |
| consumer unusable or with a threshold | 4 |

A QoS 2 admission whose source dependency refuses reads nothing of the PUBREL dependency.
A batched admission ("A subscription's fresh deliveries are admitted in batches") pays
these rows once per QoS present in the batch, not per delivery. A refused admission is
re-offered on AckWait, so a persistent misconfiguration pays its row on every re-offer.
`TestReadinessRefusalCosts` pins each row. These reads, and the composition reads of
`opAdmitPublish`, `opAcquireAction` and `opAdvanceExchangeAck` likewise, are not issued in
rounds ([issue #132](https://github.com/nberlee/mqtt-nats-broker/issues/132), "JetStream
path benchmark"): every operation's reads are serial and stop at its refusal.

### An admission defeated only by contention keeps the subscription's order

A subscription's offers are processed on one dispatch goroutine, in the order JetStream
offers them, and that serial dispatch is the whole of what keeps a non-shared
subscription's same-topic messages in publish order (MQTT-4.6.0-6). One callback may
process several of them and admit their fresh deliveries in one batch (next section); they
are still processed, admitted and sent in offer order. An admission that gives up abandons
its offer, and JetStream's re-offer queues behind everything already pushed to the
subscription, so the message reaches the client after messages published later. Every
admission CASes the session's one authority record, so under a backlog an admission
bounded by `mqttForegroundAcquireAttempts` alone could lose its whole budget to the
session's other authority writers and reorder the subscription. An acknowledgement writes
neither the authority ("A completion writes no authority record") nor the source resource
(its holds are release-owed, 7c-lc), so an ordinary QoS 1 admission does not lose to the
previous delivery's answer; the extension below covers every contention that remains.

So the delivery entrance (`admitThroughAuthority`, ordinary and shared, and the batched
admission's attempts, `attemptAdmissionBatch`) extends the shared ladder past its budget
(`runInflightAdmission`'s extension, `outbound_admission_contention.go`) while every
attempt so far has failed POSITIVELY on a stale expectation: the boundary's own
stale-sequence refusals that an admission reaches (the authority predecessor, a resource,
an exchange, a name ownership, the identifier walk's ledger fence), which wrap
`errMQTTStaleExpectation`, or the store's expected-last-sequence CAS rejection
(`mqttIsStaleExpectation`). The ladder's `contended` flag is not the test: it also covers
boundary refusals and transport failures. Each extension attempt is an ordinary one — the
same allocation, custody reservation and attempt settlement, the same spacing before its
fresh reads — and its write compares the standing authority with the entitlement the
connection was accepted under, so a moved tenure refuses and ends the extension. It ends
too on any other failure. Whether the delivery's callback may still start work (its
incarnation not retiring, its connection open and still the session's) is no longer the
extension's to decide: it is the callback's delivery lifecycle, checked at the head of
every attempt after the first, inside the budget as well as past it (next section but one,
"A retiring incarnation stops its delivery callback's work"); the ladder then abandons the
offer exactly as before. No other entrance's budget changes. A batch defeated only by
stale expectations keeps the whole batch's place the same way: it is re-attempted with the
same deliveries while every slot still reads empty.

It is bounded by the connection's life, not by time: a periodic give-up while the
connection lives would reorder exactly as before. A subscription can therefore stall for
as long as its admissions keep losing, and the session's background authority writers
stay yielded meanwhile (`docs/CONFORMANCE.md`). Making the losses rarer is the
delivery-protocol redesign's business, not this extension's.

### A subscription's fresh deliveries are admitted in batches

Nothing an admission reads differs between two deliveries of one subscription: the
connection's entitlement, the readiness of the source and PUBREL consumers, the authority,
the generation's ledger and the source resource. So a subscription's fresh deliveries are
admitted several per atomic batch (`outbound_delivery_batch.go`,
`outbound_admission_batch.go`).

**The carrier is unchanged.** nats.go dispatches a subscription's messages on one
goroutine and reports how many it holds for it (`Subscription.Pending`, which counts the
message whose callback is running until the callback returns). An offer of a non-shared
QoS 1/2 subscription with another offer already queued behind it is HELD: nothing is read,
allocated, acknowledged or recorded for it, and it keeps its own header length, because
the per-subscription delivery client's is overwritten for every message. Up to
`mqttAdmissionBatchMax` (16) offers are taken this way; the callback that finds nothing
more queued, or the bound reached, processes every held offer and then its own, in arrival
order. An offer is never held when nothing is queued behind it, so a delivery at rest is
processed by the callback that received it: there is no intentional coalescing delay. A
re-offer of an offer still held is dropped and the held one keeps its position. A held
offer is an unacknowledged JetStream delivery exactly like those still queued in nats.go:
if the subscription is unsubscribed (an UNSUBSCRIBE, a re-SUBSCRIBE replacing it, a server
shutdown) neither is processed and AckWait re-offers both. A connection that detaches DRAINS
it instead, so both are processed and recorded or NAKed ("Delivery subscriptions are drained
at detach"). Shared subscriptions never hold.

**The whole flush runs under the callback's one lease**, inside the incarnation lease that
callback acquired (`leasedHandler`), so a retirement of the connection (a takeover) waits
for whatever the callback is doing; offers still queued in nats.go are refused at lease
acquisition as before. The callback therefore stops STARTING work once its incarnation
begins retiring ("A retiring incarnation stops its delivery callback's work", below), so a
takeover waits for the step in progress, not for the rest of the flush.

**Only fresh ordinary deliveries are collected.** Each offer runs the whole delivery body
(`mqttDeliverQoS12Offer`), every guard at processing time. A fresh, non-shared, not
drain-claimed delivery is allocated and joins the collector; its Message Expiry is judged
once, at the flush, against the original properties, and an expired one is disposed of at
its own position, after the live deliveries collected ahead of it are admitted and sent.
Every other offer ends the batch: the body's locked decision region has exactly one exit
that releases the session lock without flushing the collector (the collect exit;
`TestDeliveryOfferHasOneUnflushedExit` pins it), every other exit releases it through
`unlockAndFlush`, the acknowledgement of a declined re-offer is submitted after that
flush, and the transmission gate flushes at the point it decides to wait and on every
non-Open verdict. So before a later offer's callback
submits client output, a source acknowledgement or NAK, performs a synchronous JetStream
request or enters a wait, the deliveries collected ahead of it are admitted and sent.
Locked bookkeeping may still schedule the existing workers (the disposal worker from
`offerDisposalLocked`, the custody dispatcher from `trackPublish`), whose execution is not
ordered after the flush, exactly as they already run beside a delivery's admission between
two callbacks. They cannot invalidate a collected delivery unnoticed, because its safety
rests on re-validation and durable arbitration rather than on the schedule: it keeps its
scheduling-projection charge while collected, `openAdmissionCustodyLocked` checks its
allocation nonce, readiness and the resource CAS arbitrate it against disposal,
`stillOurs` and the entitlement comparison fence its write, and `beginSendLocked`, the
acquisition and the authorized frame fence its send.

**The batch.** A flush holding one live delivery admits it through the single route
(`admitInflightPublish`), unchanged. For more, `admitInflightPublishBatch` opens every
delivery's custody reservation in one critical section, captures the connection's
entitlement once, gates the dependencies once per QoS present (the per-delivery readiness
of "Admission readiness reads the name ownership once" is now per batch), runs the
ladder's preamble for each delivery, and submits `opAdmitPublishes`: one authority read
compared with the entitlement, one read per distinct resource, one ledger read, and
`mqttAdmitPublishesTransition`, of which the single admission's composer is the one-entry
case: every delivery's register, unsent marker and exchange, ONE member per resource
carrying every edge the batch adds, ONE ledger member allocating every delivery's exchange
duty, one authority revision. The boundary already judges every created exchange, register
pair, duty and claimed identifier per member; the only rule that assumed one admission per
batch was the resource step's one added edge.

**Settlement before anything else.** Every participant records the batch's one handle on
its own reservation. The handle is resolved once (abort create-only over an unresolved
slot, resolve again) and the verdict applied to every participant together: LANDED or
SUPERSEDED (the batch committed and a later authority revision stands) charges every
exchange and proceeds; NEVER LANDED drops the attempt from every reservation; UNRESOLVED
concludes nothing, so nothing is retried or split and every participant is abandoned as
the ladder abandons on exhaustion, each keeping the continuity record its unsettled
attempt owes. Only then: a landed batch reads each register back by nonce (the commit
acknowledgement names the authority member) and settles it as the ladder does; a delivery
whose read-back fails takes the single ladder under the reservation the batch opened,
whose classifier adopts its standing register. A never-landed batch refused positively
stale reads each register subject: all empty, it is re-attempted whole under the budget
and the contention extension; one occupied, it splits there, the deliveries before it
admitted first as a batch, the occupant through the single ladder (whose classifier
decides the slot), the rest after it. Any other refusal hands the first delivery to the
single ladder and re-attempts the rest.

**The acquisition is batched too** (`outbound_acquisition_batch.go`). After admission
every admitted delivery's send section is opened (`openPublishSection`: the wire QoS from
the entry, the in-memory reservation, the shutdown barrier), and their PUBLISH actions are
acquired in ONE `acquire-action` transition (`opAcquireActions`): one authority read
compared with the connection's entitlement, one authority revision, and per delivery its
own token member and action record, each judged by the write boundary as a single
acquisition is. A delivery whose register does not meet the single acquisition's premise
when the batch reads it (a token standing, the slot moved, an unreadable read) falls out
and is acquired by the single route at its own turn; a lone section takes the single route
outright. Every submitted attempt is settled by its receipt (resolve, abort create-only,
resolve), never by reading the registers: a batch whose request timed out can still land
after a negative read, and only the abort makes never-landed permanent. LANDED or
SUPERSEDED adopts every participant, each read back for its own register sequence with our
exact token on it, which the single route's landed arm does not require: the receipt
proves the acquisition committed, not that the register read afterwards is still ours (one
whose read-back fails or names another token keeps its tentative ownership, is not sent,
and its section's end drains only its own exact token); NEVER LANDED is re-attempted with
the participants whose premise still holds, under the delivery entrance's contention
extension when every refusal was positively stale (so, like an admission, the flush can
wait for as long as its acquisitions keep losing while its connection serves, its sections
open and its foreground announcement held), and a refusal before submission sends every
participant to the single route at its turn; UNRESOLVED releases nothing: the attempt
becomes an owed acquisition settlement (`mqttAcquireSettleOwed`) that the custody
dispatcher re-settles until its receipt decides, then drains each exact token (landed) or
releases the sections' ownership (never landed); nothing is sent meanwhile. A
participant's own section end may drain first and find nothing, which concludes nothing
the record relies on: once the attempt landed the record drains each exact token again.
The server's shutdown makes one final settlement attempt after the publish-send barrier
closed and before the owed drains.

**Then each is written and ended in offer order**: section k is written (its admission,
intent and write, `transmitAcquired`) and ended (its token drained, its reservation and
barrier released) before section k+1 writes, and the later sections hold their
acquisitions while the earlier ones write. Writes stay on the subscription's one dispatch
goroutine in offer order, which is what carries per-(Topic, QoS) order; no first drain of
a holder can run while its frame is being written, because every holder is its own section
and each end follows its own write on the same goroutine. Before each section the
connection's output gate is asked: once sealed (a close, a takeover's certification, a
torn writer) that section and every later one end without recording intent, so none
deletes its unsent marker after the seal. One deferred loop, armed before any section
opens, ends every opened section exactly once on that exit and on a panic.

**What it arbitrates** is what one admission arbitrates, by the same records: the authority
CAS and the entitlement comparison serving right, the create-only registers, the
created-exchange rule and the identifier walk at the ledger's own CAS sequence identifier
ownership, the resource CAS dependency ownership against disposal, and the per-delivery action
acquisition emission. It makes no source exclusive to one broker; that is unchanged.

**What it does not batch**: shared subscriptions (an acquisition dependency per delivery,
the QoS 2 move), drain-claimed deliveries, retained replay, retransmissions, every
replacement (decided by the single ladder after a failed create), and the acquisition of a
retransmission, a retained delivery or a PUBREL, which stays one authority transition
each. A capacity withholding keeps its disposal and its stated ordering residual
(`docs/CONFORMANCE.md`).

Batching back-to-back acknowledgement advances was evaluated and deferred. The
measurements behind the batched admission, the batched acquisition, that evaluation and
the boundary prefetch are recorded in
[issue #132](https://github.com/nberlee/mqtt-nats-broker/issues/132), "Batched admission
(2026-10-28)", "Batched acquisition (2026-10-28)", "Completion evaluation (2026-10-29)"
and "Boundary prefetch (2026-10-30)".

### A retiring incarnation stops its delivery callback's work

A takeover retires the old connection's incarnation: `retireBoundIncarnationChecked`
closes its tracker and waits for every lease to drain. A subscription's QoS 1/2 delivery
callback holds one lease for everything it does, which since batching is up to 16 held
offers' processing, admission, acquisition and writes, so a takeover must not wait for the
rest of a flush, nor for an admission still re-attempting against the session's one
authority record.

**One lifecycle, owned by the callback** (`mqttDeliveryLifecycle`,
`outbound_admission_contention.go`). `mqttDeliverMsgCbQoS12` captures, at entry, the
connection's tracker and its current closing cycle; the lifecycle is over once that cycle's
closing channel is closed or the connection is closed or no longer the session's. Every
delivery step the callback reaches is handed the same lifecycle explicitly: the admission
entrances (`admitInflightPublish`, `admitSharedInflightPublish`, `admitThroughAuthority`,
`admitUnderReservation`, `admitInflightPublishBatch` and its segments), the send sections
(`openPublishSection` stores it on the send token), and through them both acquisitions and
the transmission. It needs no latch: a closed channel stays closed, so a reopen (an aborted
takeover) never revives work the callback already stopped, and a connection that stopped
serving never serves again. Sections opened elsewhere (retained replay and restore, the
experimental affine move) carry none and are unchanged.

**A started step finishes and settles; no later step starts.** The stops sit where the code
before batching would have been between two callbacks, and each leaves the state that
step's own refusal or exhaustion already leaves:

- before each offer the callback has not yet processed, held or its own: not processed,
  recorded withheld (below);
- at the head of every admission and acquisition attempt after the first, after the
  previous attempt's wait and re-reads (and after the contention extension's spacing),
  before the next write: the batch admission abandons its participants, the single ladder
  breaks to its exhaustion tail (`abandonInflightRegister`), the batched acquisition
  releases its participants' unacquired actions, the single acquisition takes
  `resolveUnacquiredPublishAction`. Only a positively never-landed attempt loops in each,
  and the spent budget gives up from the same states; an unresolved attempt still hands off
  to its owed settlement and never loops;
- before every admission segment, the first included (a stale split's prefix recurses from
  inside its parent's attempt), before the delivery a split hands to the single ladder,
  before a collected segment's admission, and before an admission outside the collector
  (shared and drain-claimed deliveries): abandoned without an attempt, as a delivery
  without an entitlement is;
- before an expired delivery's disposal, collected or not: a collected one and every later
  one are abandoned, unacknowledged; one outside the collector is abandoned when fresh and
  otherwise left as it stands for the re-offer;
- before any acquisition of a flush's opened sections and of the single route's section:
  the sections end without intent, as on a sealed output;
- before every transmission (`transmitAcquired`), and before a shared QoS 0 write: nothing
  is written. For a section this is the pre-intent state; it proves only that this section
  emitted nothing, so a stopped retransmission keeps its earlier transmission evidence and
  its next send still carries DUP. A shared QoS 0 offer is left unacknowledged for the
  group to re-offer.

Settling a landed batch is not fresh work: `settleLandedBatch` runs to its end whatever
the lifecycle says, and the ladder a failed read-back falls back to always makes its first
attempt, which adopts the landed register by nonce.

**Every flush ends the step before it.** An offer that does not join the collector flushes
it before acting (`unlockAndFlush`), and that flush runs the earlier deliveries'
admission, acquisition and writes, which before batching were earlier callbacks: had the
retirement begun during them, this offer's callback would have been refused its lease. So
the flush reports whether the lifecycle still lasts, and after a flush that ended it the
offer starts no work of its own: not a terminal source's resolution or wake, a drain's
resolution retry or finalization, a denied re-offer's release, acknowledgement or
hand-back, a retired source's settlement, a shared QoS 0 offer's expiry or write, a fresh
offer's expiry or admission. It still settles what it decided under the lock: a declined offer's
acknowledgement, a withheld record. The collector's plain flush does not appear in the
offer body, and `TestDeliveryOfferStartsNoWorkAfterAStoppingFlush` holds every flush exit
to this.

**Withheld accounting.** An offer the callback stops before processing is recorded withheld
when the tracker the callback leased is still the session's, whatever its state
(`recordWithheldStopped`): the held lease means that tracker cannot have retired nor the
session been re-minted under it, so the record is owed after a reopen too. A callback
refused its lease keeps the stricter rule (still the session's and still closing,
`recordWithheldRefused`). An abandoned admission records the same through
`abandonInflightRegister`, or installs its continuity record when an attempt may have
landed. The withheld record is the NAK subject that lets a freed slot re-offer the message
before AckWait; a redelivery of an abandoned fresh delivery is a new allocation and carries
DUP=0 because nothing was transmitted under it.

What a stop costs is a re-offer: the deliveries written before it are a prefix of the
flush in offer order, the rest come back by NAK or AckWait (on a clean start the session
and its consumers are discarded), with the order a refused callback's re-offer already has
([issue #132](https://github.com/nberlee/mqtt-nats-broker/issues/132)).

### Delivery subscriptions are drained at detach

[issue #170](https://github.com/nberlee/mqtt-nats-broker/issues/170). A QoS 1/2 offer
JetStream already routed to a connection that is detaching is owed to the session, not to
the connection. Unsubscribing the delivery subscription discarded it: nats.go removes the
subscription at once, dropping the offers queued for it and every offer the server routed
before it processed the UNSUB, with no callback. JetStream counted each delivered, nothing
in the broker recorded it, and the resume had nothing to NAK, so it waited for AckWait
(`delivery_drain_at_detach.go`).

**Which subscriptions.** The ordinary non-shared QoS 1/2 delivery subscription
(`mqttDeliverMsgCbQoS12`): the ordinary install, the resume reconciliation install, and
the two installs of an UNSUBSCRIBE drain's delivery subscription (a re-SUBSCRIBE can adopt
one as ordinary membership in place). `processQOS12Sub` marks it (its drain cell, `mqttDetachDrain`)
under the `sess.mu` its caller holds. Shared, session-affine QoS 2 and PUBREL deliveries keep
the unsubscribe.

**Drain, not unsubscribe.** `closeConnection` drains a marked subscription (nats.go writes
the UNSUB, flushes, and keeps dispatching what the server routed before it). A takeover's
successor drains the displaced live predecessor's marked subscriptions right after its
bind (both bind writers), before the takeover tail and before restoring its own
subscriptions, so the predecessor's queue is not left to the predecessor's own later
close. A server shutdown unsubscribes, as before: a shutdown is not a resume. A
subscription is drained at most once, in two states of the cell under `sess.mu`:
`claimed` before `Drain()` is called, `issued` after it returned nil. Only issued
licenses a NAK, because only then can no redelivery it causes reach the drained
subscription (late NAKs are published on the same service connection): while connected,
the UNSUB is already in the connection's buffer ahead of the NAK; while reconnecting,
nats.go suppresses the UNSUB but the subscription is already marked draining, and the
reconnect re-sends no SUB for a draining subscription before it flushes the buffered NAK
(`resendSubscriptions`, nats.go v1.56.0).

**Who owns a drained offer.** A drained offer reaches the detached arm of the delivery
callback, which never acks or transmits it; it goes to `recordWithheldAttemptLocked`, the
only writer of `sess.deferred`, with its ORIGIN (subscription and connection). The
allocation-abandon path passes the origin stored on the allocation (`mqttPending.origin`),
never a routing lookup. An origin names the subscription and connection by weak pointer and
carries the subscription's drain cell, so it decides the same after both are collected and
keeps neither (see "Resource lifetime and shutdown release"). After the existing refusals
(a mapped sequence has an exchange that owns its replay):

- **The resume cutoff.** `resendPendingRedelivery` sets `resumeReadBy` to its connection
  in the `sess.mu` section in which it reads the markers. An offer whose origin is not the
  session's bound connection, decided after that cutoff, from an origin whose drain is
  issued, for a durable the record references, and not yet late-NAKed under this cutoff,
  records nothing and is NAKed by the caller after unlocking (`publishLateNAKs`).
  Otherwise it is recorded as before, tagged as late when the cutoff has passed.
- **The drain-issue handoff.** In the section that sets `issued`, the late-tagged
  markers of that subscription (recorded after the cutoff while it was not yet issued) are
  taken and NAKed. So a predecessor's offer on a drained subscription is either read by
  the successor's resume or NAKed, without waiting for any completion. nats.go cannot
  signal a drain's completion reliably (its closed handler is installed after dispatch
  starts and never replayed), so nothing waits for one. A reconciliation subscription a
  refused resume's cleanup unsubscribes is not drained and keeps the older behaviour.
- **At most one late NAK per source per cutoff** (`lateNAKed`), from the writer or the
  handoff; a second decision for the same source records a marker.
- Live-capacity withholding and every offer of the bound connection record as before.

**Only a durable the record references is honored.** `recordSelectionLocked` is the
selection `buildPersistedSessionLocked` persists (ordinary memberships, active and staged
drains that are not removal-marked, adopted drains whose held consumer is the
membership's, shared group durables with their incarnation, the affine and PUBREL
durables), and `recordReferencedDurablesLocked` is the durable set of that same selection.
Every reader that decides from markers (the freed-slot NAK, the resume's final validation,
the two custody predicates, the handoff) and the NAK-owed decision skip a marker whose
durable it does not contain. A reader DELETES such a marker (and its late tag) only once
the absence is settled: no record transaction open and no record write unresolved. Every
path that removes a membership and can restore it on a definite save failure does both
inside one open record transaction, and an ambiguous save keeps the removal and marks the
write unresolved, so a tentative absence is only skipped and its marker survives a
rollback. The writer never prunes. This replaces any list of the ways ownership ends. The
check is per durable (`recordReferencesDurableLocked`, no set built; a pass over more than
16 distinct durables builds the set once): about 80 µs under `sess.mu` at 2000
memberships, 200 shared memberships and 500 markers with a transaction open
(`BenchmarkReferencedDurablesUnderSessionLock`), and a settled pass prunes lingering
markers so later passes pay nothing for them.

What remains is in `docs/CONFORMANCE.md` ("A QoS 1 publish racing its subscriber's detach
can still wait for AckWait"): the push consumer's `didNotDeliver` that does not requeue,
the late-NAK duplicate, allocations in flight at the detach,
unreferenced markers awaiting a settled reader pass, the unsubscribing classes, and a
rejoined shared group.

### The PUBREL consumer's name is claimed under contention

The PUBREL durable's name is generation-scoped and stable, so its ownership is claimed
once, by the first QoS 2 SUBSCRIBE of a generation (`claimPubRelName`). That claim CASes
the client's authority record like every transition of the client, so a client reusing its
identifier at once contends with the previous connection's still-running closing work. It
is therefore re-attempted, spaced and announced foreground, under the connection's pinned
entitlement: one rule (`pubRelClaimEntitled`: serving generation and tenure equal the
connection's, and the name is that generation's) checked before every attempt, before
adopting a standing name, and before the consumer is created and installed. Each attempt
re-reads the ownership, so an attempt that landed behind a lost response is adopted
through the existing same-owner rematerialization arm (a LIVE, undecided PUBREL resource).
Exhaustion settles every submitted attempt by permanent arbitration, as source retirement
does: landed or superseded is adopted after one more ownership read, an unresolved attempt
is aborted so it can never land, and an attempt whose abort fails stays open and refuses
the claim. An open attempt that lands later leaves what a crash between a claim and its
create leaves: a LIVE name and resource whose provision and cleanup duties are in this
generation's inventory, adopted by the next claim and retired by the generation's closing.

### An ambiguous transition is decided by a record that EXISTS

The authority is a single-slot record, so a later transition overwrites the body an earlier
one wrote and a caller holding a lost acknowledgement would be reading an absence. Each
attempt therefore has its own permanent outcome subject, and its commit batch carries a
**create-only** `COMMITTED` member. A caller that cannot decide publishes `ABORTED`
create-only to that same subject, racing the original batch: whichever lands first, the other
is refused in its entirety. The answer is always a record that exists.

The receipt is bound to the mutation by a digest over the attempt, the authority body and
expectation, and every member's subject, expectation and body — so a receipt cannot answer
for
a different batch that happened to share a transition id. A caller that has restarted
holds a
**handle** carrying the immutable attempt identity and the expected digest; there is
deliberately no constructor that builds one from an outcome, because a handle built by reading
a receipt would agree with every receipt.

### Completion does not require serving authority

Completing an obligation that was already admitted does **not** need the current serving
tenure. Beginning new work does. If completion required it, transfer and closure would
themselves destroy the completion route of everything admitted before them, which is the
defect this mechanism exists to remove. So preparing, transferred and closed authorities all
still permit an admitted exchange to finish.

Terminal evidence observed while output is still outstanding yields
`terminal_pending_drain`, not release: an action acquired earlier may still be executing,
and
releasing there would let a late first transmission escape after its own release boundary.

### A completion writes no authority record

`advance-exchange` — the PUBACK, PUBREC (refused or successful) and PUBCOMP advances and the
drain completion — is AUTHORITY-FREE (`mqttAttemptAuthorityFree`): its batch carries the
outcome receipt and its own members (exchange, register, the retained PUBREC's canonical
PUBREL and manifest), with the last member committing, and no authority member. Its attempt
proposes revision 0 and names no predecessor; it records the ownership it was composed
under, for its receipt only. A completion is an act of the client's answer, not of the
owner: it is tenure-agnostic and not serving-gated (above), double advance is fenced by the
exchange CAS and the successor relation, the slot by its CAS. What the authority CAS bought
it — that the completion was an act of the current owner — is given up on purpose: it was
also what made every next admission lose its first attempt to the previous delivery's
acknowledgement.

Its outcome is decided by its receipt alone: a committed receipt whose digest matches is
LANDED and final (nothing it installed can be SUPERSEDED, which is about an installed
authority revision); an absent one is UNRESOLVED and settled by the abort, as for every
kind; an aborted one is NEVER LANDED. The operation returns the commit member's sequence,
not the slot's, and every caller re-reads the slot.

**One advance keeps the fence.** The retained ABANDONED-origin PUBREC arrow creates a
canonical PUBREL with no material to CAS, and its refusal in a Discarded generation is a
boundary read of the closure; only an authority CAS makes that read atomic with the batch,
because a Discard moves the authority. That arrow carries the authority reinstalled
exactly at one revision on (`mqttFenceAdvanceOnAuthority`), the kind rule holds a fenced
advance to preserving ownership, state and the lifecycle section, and `checkRetainedRelMembers`
refuses that arrow unfenced. Every other read the boundary makes for an advance is of a
record whose writers also move a member of the advance's own batch (the unsent marker is
written only beside its register, the canonical PUBREL is deleted only after its register
or exchange moved), so the member CAS fences it.

### The socket effect cannot be fenced, and is not pretended otherwise

Bytes handed to a transport are beyond any CAS. An action acquired before a retirement may
execute afterwards, on its **original** connection, with its original exchange and identifier
binding; it is never redirected through a rebound one. What is reachable is a positive
statement that a connection can emit nothing more: seal a one-way output gate, close the
socket **outside** the write lock so a blocked writer returns, cross the writer barrier, then
record a closure certificate. That certificate is not `c.closed`, not a write deadline, not
read EOF, and not disappearance from a registry — and only the process owning the connection
can produce one. Where none is obtainable the obligation stays outstanding, which is a leak
and the correct trade against destroying a live exchange.

### An acquisition executes once, and only for its live holder

The output boundary is wired to both ordinary emitters. Every ordinary QoS 1/2 PUBLISH,
first transmission and retransmission alike, since a retransmission is a new acquisition,
and every ordinary PUBREL is written through `writeAuthorizedFrame` as the execution of
the acquisition that authorized it.

**One acquisition is two carriers in one batch.** A flush acquires several in one batch
(`opAcquireActions`, of which `opAcquireAction` is the one-request case: one authority
revision, and each acquisition's own pair, which the boundary pairs per acquisition by lineage
and counter and refuses twice for one exchange). `opAcquireAction` installs the
register's output-custody token and creates the action record
`act.<hash>.<gen>.<lineage>.<acq>` in ONE authority batch, CASing the authority and the
register at their read sequences; there is no standalone register CAS for an ordinary slot
and no fallback to one. The PUBREL direct arrow rides the same member: from
`pubrel_intended` it also moves the slot to `pubrel_ready` and installs the canonical
PUBREL tuple the delivered record proved, so the evidence and the authorization still land
together. The write boundary enforces the pairing in both directions — a token member with
no action record is refused, and so is an action record with no token member, because
without the register CAS nothing excludes a second acquisition while the first is
outstanding — and binds the packet to the register step through one function,
`mqttActionKindRegisterState` (a PUBLISH action rides `publish -> publish`, a PUBREL
action `pubrel_ready -> pubrel_ready` or the direct arrow's `pubrel_intended ->
pubrel_ready`). Recognition is MANDATORY for an acquire-action register member: one that
is not a recognised token acquisition is refused, never reconsidered as a replacement.
Affine slots (`mqttDurIsSlotOnlyClass`, the same class gate every acknowledgement arrow asks)
keep the slot machine's own CAS and write no action record; that is chapter P's scope
boundary, not a fallback. A shared-group QoS 1 slot acquires through the authority since 7a.

**Only the holder ends live custody.** `checkLiveCustodyPreserved` holds for every
register member of every authority transition: over an exact predecessor carrying a live
token, the member carries the same token and custody, unless it is the holder's own drain
clearance on an advance-exchange (`mqttIsDrainTokenClearance`). An acknowledgement
re-phase preserves the token by construction and an acquisition's predecessor carries
none; a replacement that would clear or substitute live custody — admit-exchange's
register-only replacement included — is refused. The slot machine's own exact-token drains
are not authority writes and are not judged there.

**Consumption is not the holder check.** An acquisition given up before output still has an
immutable, unconsumed record, and a saved request for it would pass consumption. So the
boundary also asks the acquisition's holder, and the two atomicities it needs are taken under
two locks, in order and never nested:

1. the holder's decision is atomic against the DRAIN that gives the acquisition up, under
   the session lock. For a PUBREL that is `enterPubRelWriteLocked`, which moves the holder
   `acquired -> writing` only if it is acquired, not released, not drained, still holds
   its live token and is still the identifier's registered holder — and, for an ordinary
   holder, still holds the exact action record it landed, acquired for this connection. It
   returns an ENTRY TICKET private to that one synchronous execution; a slot-only PUBREL
   takes the same conditional entry without an authority record, and an ordinary holder
   without its record writes nothing;
2. consumption and the gate are atomic against the SOCKET, under `wmu`. There the writer
   reads only execution-private state: the ticket (the request's action and the writing
   connection must be the ones entry captured, and it is single-use), or the PUBLISH
   section's shared output object (`*mqttPublishOutput`, one per section, pointed to by
   every value copy of its token and closed by the section's first drain).

Nothing needs both in one critical section because **no first drain of a holder can run
while its frame is being written**. This is a property of the control flow: every entry
into the drain is the acquiring goroutine before it hands the holder off, the delivery
callback's deferred drain after the synchronous write returned, or a reconcile/shutdown
pass that only a drain which already ran can enrol.
`TestDrainEntriesCannotRunDuringAWrite` records that call-site set, method values
included; an unchanged count cannot prove an unchanged ordering, which the token-retention
test carries. The durable token therefore stands for the whole write, and a peer's
acquisition of the same exchange is refused for as long as the bytes may be going out.

**The consume-once record lives on the holder, not the connection.** Each acquisition has
exactly one holder object, a PUBLISH send section's output (`mqttPublishOutput`, created
once by `beginSendLocked`) or a PUBREL action holder (`mqttSendAction`, freshly allocated
by both acquisition constructors; the identifier's `mqttSendHold` merges a new holder in
but never reuses one), and that holder carries the acquisition's EXECUTION CELL
(`mqttExecCell`). Every value copy of the holder and every PUBREL entry ticket it issues
points to the same cell; the cell names the connection the holder was acquired for, and
its state moves only from unset to EXECUTING (then FINISHED) or to ABANDONED, and is never
reset. The writer consumes through the request's holder, so the fact lives exactly as long
as anything can still present the acquisition: when the holder is gone, nothing can
execute under it and its cell goes with it. No connection or session structure records
executed acquisitions. A PUBREL attempt that entered its write and was then prevented
gives its PUBCOMP unit back at its section's end
([issue #118](https://github.com/nberlee/mqtt-nats-broker/issues/118), "An attempt's
PUBCOMP unit is kept only for a frame that may have left"), so the schedules that end that
way repeat on one connection with nothing left behind either.

**Abandonment is local evidence, recorded where ownership is proven.** The execution cell
has ABANDONED beside EXECUTING and FINISHED: an acquisition that will never execute on its
connection. It is recorded, naming `(gen, lineage, acq)` (the lineage, not the allocation
nonce, which a register-only replacement re-mints) only where this holder's ownership of
that exact acquisition is proven: a holder given up before write entry; an entry that
ended without consuming, on any exit including a panic, through a `relinquish` deferred
immediately after entry; and an ownership discovered late (a lost response, an unreadable
resolution, the reconcile and shutdown passes), named by the counter read beside the exact
token and recorded before that token is cleared. The exact token is what proves the
acquisition the holder's own, so the read counter is not compared with the holder's
executable identity, which an adopted acquisition never publishes; the late pass reaches
the same holder object, and therefore the same cell and connection, as the section that
acquired. A failed attempt's candidate counter is never abandoned (a peer may own it) and
an EXECUTING or FINISHED cell is never overwritten. An ABANDONED acquisition is refused by
the frame's consume-once check, so a saved request can never execute it. This is not a
release and does not replace the durable token drain, and the cell is process-local. The
PUBREL drain that makes such a late discovery carries the token it just proved present as
its own CAS authority, not the holder's captured copy, which a holder whose acquisition
landed behind a lost response and an unreadable resolution never had.

### An unsent obligation is ended, not forgotten

An ordinary obligation can be destroyed without ever having been transmitted: its message
expires, it exceeds the client's Maximum Packet Size, its allocation is cancelled by a
teardown or a takeover, a drain finalizes it, or recovery drops it on its marker's proof.
Every such destruction ENDS the obligation first, durably: an exchange left reading
`Publish` would be an obligation no client can ever answer and, since the exchange owns
the Receive Maximum charge (row 5), a slot held for the life of the generation.

**The evidence is whole-exchange, and it is the store's.** An ordinary PUBLISH is written
only by the holder of an output token acquired through the authority, and only after the
allocation's unsent marker is durably gone — the section's own confirmed intent delete, or
an earlier one whose absence it inherits (an ambiguous delete writes nothing and is
re-attempted). A marker is created only by an admission's pair write for a fresh
allocation, naming that allocation's nonce. So a register at `publish` carrying no token,
with the marker naming its allocation still standing when read after the register, proves
that no PUBLISH of it ever reached the client: any acquisition since the register read
rewrote the register. Cancellation, a completed source and register absence are not
substitutes ([issue #90](https://github.com/nberlee/mqtt-nats-broker/issues/90),
[issue #102](https://github.com/nberlee/mqtt-nats-broker/issues/102),
[issue #104](https://github.com/nberlee/mqtt-nats-broker/issues/104) each paid
for one of those inferences).

**A known-false cancellation is cleared, at the write boundary, never trusted.** Because a
cancellation is written over transmitted deliveries too, a register can carry `Cancelled`
while its exchange is live and answered. Two recognisers may clear it: the ACK re-phase
and the output-token acquisition. The shape half is `mqttClearsCancellation`: the occupant
is an unretired `publish` record carrying `Cancelled` with `cancel_origin: occupant`, and
the member carries neither. The evidence half is `mqttRefutedCancellation`: the
allocation's unsent marker reads AUTHORITATIVELY absent, read by the write boundary in the
same attempt. A standing marker means the cancellation is genuine, and an unreadable read
proves nothing; both refuse. A pending fence is never cleared, advanced or acquired, and
the same-delivery register-only replacement, which may land over an `occupant`
cancellation under its existing checks, clears both members too. The cost is one marker
read per boundary evaluation that needs it, paid again on each retry.

**The transition.** `opWithdrawUnsent` (kind `withdraw-unsent`) is handed the allocation
and the obligation its caller validated for disposal — never just the subject, which is
reused — and ends that obligation or nothing: a different occupant standing on the subject
(a successor admitted after the caller looked) is no evidence about the allocation being
disposed of. It reads the standing authority, the register, the exchange and then the
marker, and commits ONE batch: the
authority at its sequence (its revision only), the register rewritten at its exact sequence
as the existing cancellation tombstone — the loaded record with `Cancelled` set and nothing
else changed, custody and the acquisition counter included — and the exchange
`Publish -> WithdrawnUnsent`. `WithdrawnUnsent` (phase 9) is an absorbing ending of its own,
the standalone sibling of `SupersededUnsent`: no acknowledgement was observed, so recording
completion or rejection would fabricate one, and nothing may be acquired at it. Like the
acknowledgement advance it needs no serving authority — ending work already authorised
authorises no output — so it lands under a closed authority and for an earlier generation's
obligation while a later one serves, changing nothing on the authority but its revision
(`mqttCheckEndingPreservesAuthority`, shared with the advance).

**The write boundary checks the evidence itself.** Under the withdraw-unsent kind the
register member is recognised first and judged only by the withdrawal rule
(`checkWithdrawalRegister`): its predecessor at the member's expectation is at `publish`
with no token and names the paired exchange's obligation, identifier and QoS; its body is
that predecessor with `Cancelled` set and nothing else; and the marker naming the
predecessor's allocation stands, read after the predecessor. The kind carries exactly one
register and one exchange of one obligation and nothing else. Under every other kind a
`WithdrawnUnsent` exchange member, or a register member that turns a `publish` occupant into
a tombstone, is refused — so the acquire-action boundary keeps its mandatory acquisition
rule.

**One door.** The ending is written where the destruction happens: inside the gated
destructive door, at both of its entrances (`reapLoadedRegister`, which the drain finalizer
and admission's reaps use directly, and `reapRegisterGatedOutcome`, behind
`reapRegisterWithVerdictGated` and `deleteInflightRegisterFor`), after the door has admitted
the destruction and before the delete (`endUnsentBeforeDestroy`). For an ordinary `publish`
register destroyed as never transmitted:

- an exchange already ended (a re-run after a crash or a lost response) — proceed;
- the evidence standing — withdraw, then delete the TOMBSTONE, re-read by identity, so a
  landed-but-lost or superseded withdrawal never licenses deleting a successor that has since
  taken the subject;
- no marker evidence (`mqttWithdrawNoMarker`: the marker the door admitted on is gone, so
  the PUBLISH may now be on the wire), or an exchange MISSING: REFUSE
  ([issue #90](https://github.com/nberlee/mqtt-nats-broker/issues/90)). The door admits a
  never-transmitted destruction only on the standing marker, and a cancellation or a nonce
  verdict is not that evidence; the register is the only durable carrier of what a late
  acknowledgement completes, and an UNATTRIBUTED ordinary register without its exchange is
  a shape admission never writes, refused rather than interpreted (a positively identified
  pending fence never reaches this row: see the rule below). The exchange stays at
  `Publish`, still refusing a competing durable admission on its identifier
  (`checkIdentifierExclusivity`), and its Receive Maximum charge is the custody ledger's
  to hold (row 5), not this step's. An exchange that is UNREADABLE (the read could not be
  completed, or the record did not decode) is not missing and is likewise REFUSED; a void
  falls to its own entitlement-fenced tombstone rung while recovery keeps the pair. A
  RETIRED register (past PUBREC) owes no ending and is destroyed as before; a pure
  cancellation tombstone is withdrawn like any register when its evidence stands, and
  refused otherwise;
- a withdrawal whose landing is unknown: refuse, and record the withdrawal as OWED
  (`mqttWithdrawOwed`, `outbound_withdraw_owed.go`) under the deciding licence: the custody
  dispatcher retries it, one `withdrawUnsent` per unit, retiring the record when it lands,
  when the licence no longer serves (the successor's recovery classifies the register
  under its own licence: it withdraws an unsent obligation whose source is gone, and
  restores an unsent acting entry over a live source), when the
  marker is gone, or, finding no evidence, when its exchange owes no further delivery or
  its register no longer names the allocation (the dispatcher paragraph below), and
  re-reading a moved register rather than erasing the record. A
  register whose ending may or may not have landed is never deleted. A positively aborted
  attempt is re-read and tried once more.

**The pending-fence disposal rule goes through the same door.** A cancellation of an
allocation whose store is still in flight writes a create-only sparse fence on the empty
subject (`markInflightRegisterCancelledPending`), carrying the written provenance
`cancel_origin: pending-create`; every other cancellation is a CAS over an occupant and
carries `occupant`. The provenance is written, never inferred: a fresh register's body can
carry every other field of the sparse form. Only two writers may create a `pending-create`
body, both create-only (the ordinary classes' tombstone-register member, and
`storePendingFenceCAS` for the experimental slot-only class); the generic register sinks
refuse it, and a fence is never advanced, acquired, replaced or withdrawn. A validated
fence (`mqttValidPendingFence`) yields its own release authority,
`mqttSlotPendingFenceAuthority`, checked above arm 4 and separate from it, which licenses
exactly one disposition, `mqttSlotDeletePendingFence`, and nothing else; a door asked to
destroy a never-transmitted register that finds a fence applies that disposition instead
(`mqttDoorDisposition`). `endUnsentBeforeDestroy` does not apply to it: the door deletes
exactly the observed fence, always CONFIRMED, preserves a moved or different occupant, ends
no exchange, writes no `WithdrawnUnsent`, releases no ledger charge and lifts no exclusion
by itself. The rule is used by the admission classifier (`ReapPendingFenceThenRetry`), by
the door, by `confirmInflightRegister` for our own fence, and by recovery, which diverts a
fence right after its shape validation, before the shared-record validation and the affine
claim pass, straight to its drop list; a fence is never restored. A fence that disposal
left standing after a finite failure is retried by the exclusion-reclaim continuation
(`exclusion_reclaim.go`), the owner of the identifier's exclusion: when a bound subject's
base read finds a fence, the pass takes a fence step THROUGH THE DOOR
(`reapLoadedRegister` with `mqttSlotDeletePendingFence` and the pass's `mqttDoorGate`)
followed by a confirmation, and only confirmed absence counts toward the lift. Every
request the step adds is charged to the pass's 64-request budget as issued, at most
`mqttExclusionReclaimFenceStepMax` (six) per step; the dispatch gate is asked before each
added request, so a shutdown issues nothing further; a pass stops on budget only before
STARTING a fence step after it has completed one; and a per-exclusion `fenceCursor`,
scheduling state only, rotates the steps over the exclusion's subjects by value, so a
fence that keeps failing recurs once per traversal of its exclusion and starves nothing.

**An ordinary fence of the serving generation goes only behind a confirmed authority
advance ([issue #121](https://github.com/nberlee/mqtt-nats-broker/issues/121),
`pending_fence_disposal.go`).** Provenance says what may be disposed of, not
when: a fence is the only thing between a cancelled allocation and its late landing, since
an attempt of that nonce that meets it loses its register create-only CAS. So at BOTH door
entrances, immediately before the delete, `fenceBeforePendingFenceDisposal` decides from
the STORE. A SERVING authority at another generation, or a CLOSED one, needs nothing: an
admission requires a serving authority at its own generation, a generation is never
reissued, and every attempt prepared while the fence's generation served CASes a
sequence the change has moved past. Absent or unreadable keep the fence. At the fence's
own
serving generation three things must hold, in order: the deciding connection's licence
names the serving generation and tenure (a displaced connection, on any broker, deletes
nothing); QUIESCENCE — the session's custody ledger is that generation's and holds no
admission of the fence's nonce whose ladder has not returned (`admissionLadderLive`:
liveness from the LADDER, because a drain removes the scheduling entry while its store is
in flight, and a ledger of another generation refuses, because a local generation mismatch
is never retirement); and a CONFIRMED `fence-pending-disposal` transition (revision +1,
nothing else, under that licence, settled resolve-abort-resolve; landed or superseded).
The advance kills every attempt of the nonce already prepared, quiescence proves no ladder
can prepare another (a nonce is allocated once and `ladderDone` never reverts), and the
licence leaves every other tenure to the entitlement compare admission already makes.
Anything else returns refused and the fence stays, with its identifier excluded, for the
next disposer. The cancelling ladder's own disposal (the adopt arm, the cancelled
confirmation) is therefore refused while it runs and falls back as it always did; the
exclusion-reclaim continuation disposes of the fence once the ladder has returned, under
the licence of the session's current connection — the sole current-binding exception to the
licence-provenance rule, stated beside it (a connectionless object keeps the fence:
it cannot tell whether another broker now serves the session), with the advance admitted
as a background authority attempt and run on a JSA view that asks the pass's dispatch
gate, and charges its budget, once per actual store request (`withRequestGate`: the
authority load, the commit's predecessor readback and batch, and every read and write of the
resolution and abort). The slot-only class has no authority to advance
and keeps the plain disposal; its cancellation durability is chapter P's.

Only the generation-level deletes stay outside the door — the incarnation reap of a
discarded generation, the orphan sweep of generations no session references, and the
settled affine register (slot-only, chapter P) — and a structural check pins that set. A
cancellation's own fallback tombstone, for an ordinary obligation with its evidence
standing, is the withdrawal's too.

**Readers.** A tombstone beside an ended exchange is reaped through the door by recovery's
cancellation routing and by admission's reap-and-retry; nothing transmits it
(`beginSendLocked` refuses a cancelled register, acquisition refuses the phase). A
cancelled `publish` occupant of any class is decided by its unsent marker: recovery
routes it as a genuine cancellation only while the marker stands and, for an ordinary
register, no output token is outstanding at the read ("A late acknowledgement is bound
before it arrives"), and otherwise treats it like any
possibly-attempted register, and the admission classifier probes that marker
once before it classifies (standing: reap, then retry; authoritatively absent and the same
delivery: the register-only replacement, whose body clears both `Cancelled` and
`cancel_origin`; absent and another delivery: the different-source arm; indeterminate:
the allocation is abandoned with its identifier excluded). A pending fence takes no probe
and is classified by its provenance (the rule above). Recovery restores an ordinary
register only beside the exchange its complete inventory census reached, and no
cancellation is exempt from that: the pending fence was diverted earlier by its
provenance, so an OCCUPANT cancellation whose exchange the census did not reach is an
unattributed shape, reserved like any other register (its identifier quarantined,
nothing acting on the record), never restored or dropped on the strength of its bit. A
tombstone
carrying OUR OWN nonce while our allocation is NOT cancelled — our admission landed, its
response was lost, and a withdrawal ended it before the ladder re-read — is not
adopted: the tombstone is reaped through the door, the allocation is abandoned with its
identifier excluded until a confirmed absence, and the source re-offers under a fresh
lineage. Our own pending fence (our allocation cancelled) is still adopted, so the
confirmation's cancelled arm disposes of it under the pending-fence rule. Where that arm
instead finds a landed register-only replacement, which inherited an occupant that may
already be on the wire, it destroys and tombstones nothing: our cancelled placeholder
goes, the identifier stays excluded and the custody ledger keeps the exchange's charge;
a resume restores the register as a possibly-attempted delivery. No live entry is rebuilt
for it on this connection.

**The admission's register sequence.** The ladder records the REGISTER's own sequence on
the entry, read back by nonce after the batch lands. An authority batch acknowledges on
its commit member, the authority, and that sequence recorded as the register's would make
every later exact-sequence reference to the slot read as a moved record, so the gated
door's freshness fence would preserve registers it was asked to destroy while reporting
the continuation unblocked. A read-back that finds our own register already TOMBSTONED (a
withdrawal landed between the batch and the read) is not a settlement: it is reported as a
write the ladder re-reads, and its adopt arm abandons the allocation exactly as for a lost
response.

**Admission is pinned to the connection's own entitlement.** `admitInflightPublish` captures
the entitlement the CONNECT accept loop recorded on the connection, once, and every attempt
of the ladder — create and both replacement modes — composes under it; it never reads the
serving authority. A displaced connection's delivery therefore meets the commit-time
comparison with the standing authority and is refused, instead of admitting under its
successor's tenure.

### Capacity and identifier custody belong to the exchange

An ordinary QoS 1/2 exchange holds one Receive Maximum charge and its packet identifier
from its admission's reservation until the EXCHANGE durably ends. The owner is the
**custody ledger** (`outbound_custody_ledger.go`), one per generation, not the scheduling
maps (`pendingPublish`, `pendingPubRel`): a map removal releases nothing it does not hold,
so no route that removes an entry while the client might still hold the PUBLISH frees its
slot, and at Receive Maximum 1 no second PUBLISH is sent under the client's first (Spec5
[4.9]).

**Two kinds of entry, disjoint removal rules.** An ADMISSION reservation belongs to one
`admitInflightPublish` call; an EXCHANGE entry to one admitted lineage. They live in
separate maps because a create's allocation nonce is its lineage: both stand under one
string from the landing until the admission settles.

- The admission reservation is opened in the SAME critical section that moves the tracked
  allocation out of the scheduling projection (the entry's `custody` flag), so the slot is
  never uncounted; an allocation already abandoned before that point is not admitted at
  all. It is removed only when the ladder has returned AND every attempt it submitted is
  settled. The ladder retries without passing the delivery gate again, so a reservation
  released between attempts would let another delivery take the slot while a retry lands
  beside it. The write callback runs synchronously inside the ladder, so "the ladder
  returned" also covers an attempt still inside its operation.
- Each submitted attempt is recorded as an immutable `{handle, lineage}` pair and settled
  by the protocol every
  [issue #107](https://github.com/nberlee/mqtt-nats-broker/issues/107) attempt
  uses: resolve the handle; if unresolved, take the
  attempt's outcome subject with the create-only abort and resolve again. Landed charges
  the lineage THAT attempt wrote (the ladder's record is rewritten between attempts);
  positively never-landed drops the attempt; still unresolved stays on the reservation for
  the reconciler. A refusal before composition sent nothing and records nothing.
- An exchange entry is removed only by an exact read of that exchange at an ENDED phase —
  `mqttExchangeCharge`'s definition, the one the substrate already stated — by an absence
  CLASSIFIED as a reclamation behind the floor (a positive ending, "The inventory floor",
  [issue #114](https://github.com/nberlee/mqtt-nats-broker/issues/114)), or by
  generation discard. Ended phases are absorbing and the exchange subject is
  create-only per lineage, so an ended read releases whenever it was taken. A pending-drain
  phase holds (output may still execute); `Publish` and `PubRecObserved` hold (a successful
  PUBREC keeps the quota); an absent or unreadable exchange otherwise holds (an absence is
  not a fact).

**Hints never release.** The acknowledgement advance (on every outcome), the drain
completion, a withdrawal, and a landed pair replacement (for the superseded lineage)
schedule an exact observation on the ledger's single-flight custody dispatcher. A
continuation that stopped on absence or a successor says only that the exchange MAY have
ended. When the
delivery gate, the retained-delivery gate (whose downgrade to QoS 0 would otherwise be
permanent under retained-only traffic) or the allocator withholds — including an allocator
EXHAUSTED while the ledger holds any identifier, which with no Receive Maximum is the only
withholding a stale hold produces — it also asks for a bounded re-observation pass over all
targets — exchange entries, admissions with unsettled attempts, uncertain
subjects — ordered by when each was last attempted, so a stable live entry never starves a
stale one.

**The custody dispatcher is the observer made autonomous ([issue #99](https://github.com/nberlee/mqtt-nats-broker/issues/99)).**
`outbound_custody_dispatcher.go` has ONE start site, `startCustodyDispatcher`, which every
hint, pass request, owed item and tick reaches. It runs only as an admitted worker
(`srv.admitWillWorker`) holding the incarnation lease, both acquired before the
single-flight flag is set and held for the whole run, so shutdown joins it; a refused
admission or lease starts nothing and the durable records carry the work. A run whose
queues keep refilling would hold that lease indefinitely, and a retirement waits for it
before the generation may change, so the loop also stops between units once the CURRENT
close cycle of its tracker is closing: the unit in flight finishes (bounded by the
per-unit request limit stated in `docs/CONFORMANCE.md`; a store that stalls it past the
drain ceiling takes the ceiling disposition every other owner does), the units it had
taken but not run go back to their queues, due, and its exit leaves everything queued.
When a closing incarnation tracker is aborted and re-admits, its `onReopen` callback
(`rearmCustodyAfterReopen`) restarts the dispatcher if anything is queued, a throttled
census included, since the closing tracker refused every start in the meantime. Each
iteration takes at most eight units, round-robin across its queues (hints, the requested
pass's targets, due retries of indeterminate exchange reads, due owed withdrawals, due
admission-continuity records), and each unit re-checks its captured generation, epoch and
ledger; the loop asks the dispatch gate after every unit. Nothing retries inline: a unit
without progress backs off from 100 ms, doubling to `max(100 ms, min(5 s, AckWait/4))`
with +/-20% jitter, and progress resets it. A read retry is cleared by a read that
returns its exchange, in any phase, and retired by a retry run that finds neither a
ledger holder nor an ACK binding left to observe (a census that observed the exchange
ended removed both). The tick is a tracked timer
(`scheduleWillTimer`, key `$MQTT_custody_tick.<client>.<gen>.<arm>`) armed for the
earliest eligible item, a latched demand or a throttled census, and its callback is the
start site. A recorder that finds a run in progress starts nothing, so the run's exit
takes as its own any hint, pass request or due item (zero eligibility is due) recorded
after its last look, and a run that may not continue arms a due item's tick, or a queued
hint's or pass's (they are always due), for now rather than dropping it. Every arm takes
a fresh key from a per-session arm identity (`custodyTickArm`) stored with its deadline,
because a tracked timer stays registered until its callback returns and the run that
callback started may need to re-arm before then; a superseded or discarded arm is
cancelled by its stored key, and a callback whose arm is no longer current starts
nothing. A withholding gate
LATCHES demand: the dispatcher records the latch's next deadline (`custodyDemandDueAt`, on
the same backoff) and requests the pass only when that deadline comes, so between
deadlines nothing is queued and the dispatcher is idle; a deadline stands until it is
consumed (another run's exit neither moves it nor backs it off). The latch is cleared
once an allocation has since succeeded with nothing deferred, or retired at its own
deadline, instead of requesting the pass, when nobody is deferred, no identifier is
unknown and no custody is held: a waiter may leave without ever being allocated (a drain,
a consumer teardown or a resume drops its deferred entry) and the retained downgrade and
allocator exhaustion defer nothing, so with none of the three standing no allocation can
still be waiting, and a later withholding latches again. The census is the one
heavy operation, history-proportional and not one of the eight units: it runs at most
once per cap interval across every trigger (`lastHeavyAt`), and the interval is stamped at
ADMISSION, so a census that fails consumes it as a successful one does: the next census
after a failure waits out the rest of the interval, whatever the store does meanwhile. An
owed withdrawal and an admission-continuity record each get ONE bounded step per unit, and
an item whose subject is decided retires at its next unit: an owed withdrawal that finds no
evidence retires once its exchange owes no further delivery (ended, delivery abandoned, or
generation discarded: an earlier attempt may have landed behind a lost response; an
unreadable exchange keeps it) or its register no longer names the allocation, and a
continuity record once its exchange owes no further delivery. Both read the one predicate
(`mqttExchangeDeliveryDutyEnded`), and only the item retires: the identifier, the ACK
binding, the register and the holds are untouched, so an abandoned delivery's identifier
stays closed and the destruction door keeps its own ended-only rule. A
generation change cancels the retiring generation's tick, drops the queues, the latch, the
owed items and the continuity records with the ledger, and makes every captured identity
fail, so the loop exits. The dispatcher never reads or writes `piSpaceIncomplete`: it
releases exchange custody, and reopening allocation after an incomplete recovery stays the
next complete resume's. So a failed read is re-read, and while a withholding gate's
demand stands a peer's later completion of the exchange holding the slot is rediscovered
without traffic; the AckWait re-offer of a withheld delivery is no longer the only driver.
Its stated cost limits are in `docs/CONFORMANCE.md`.

**Two budgets, not one number.** New QoS 1/2 work is admitted while BOTH hold: the local
scheduling budget (`len(pendingPublish)` against MaxAckPending — it paces this broker's
own scheduling, and JetStream enforces the consumer's cap itself) and, when the client
advertised one, the Receive Maximum (every ledger charge, plus the scheduling entries the
ledger does not own: experimental affine (chapter P), a retained allocation before its
admission (7c), and an ordinary or shared entry before its conversion). The resume's
replay of already-tracked deliveries
is budgeted separately: each replayed entry is already counted, so exactly its own count
comes back out while every other known occupancy stays counted; budgeting it as new work
would replay nothing at saturation, and the acknowledgements that free the capacity would
never come. Deferred, never-transmitted deliveries are new work and fill only what
remains.

**The identifier is a conjunction, checked at the allocator.** `bumpPI` hands out an
identifier only when no map entry, no ledger entry and no live send hold holds it. Because
the check is at the allocator, every exclusion-lift route and every map removal is covered
at once. One consequence: a same-identifier pair replacement over an occupant whose
exchange is still charged can no longer be reached by allocation, because the allocator
skips that identifier.

**A resume rebuilds custody from the EXCHANGES**, before any register is routed and before
delivery or allocation opens: an outstanding exchange whose register is gone — the gated
door's destruction without evidence among them — still holds its charge and identifier,
and a census of registers would not see it. The census reads exchanges only (actions do
not bear on custody), and it is conservative in every direction. A census that fails,
including one answering stream-not-found, leaves the ledger INCOMPLETE: no new QoS 1/2
work and no allocation until a later pass completes. An exchange subject that does not
decode, or is listed and then reads absent, is kept as UNCERTAIN by subject: it holds a
charge and withholds all allocation (its identifier is unknown) until an individual
re-read decodes it or the generation is discarded. A later census only adds, so it can
never forget an uncertainty by no longer listing it.

**Generation.** The ledger is replaced wholesale with the generation, and every ledger
method enters through one guard, so a late callback or census of a retired generation
changes nothing in its successor's ledger.

### A late acknowledgement is bound before it arrives

An acknowledgement carries a packet identifier, not a lineage, so the binding to the exact
exchange it answers is captured BEFORE a transmitted PUBLISH's scheduling entry is
removed, never reconstructed from whatever occupies the identifier when the packet
arrives; without it the handler finds no entry and no binding, drops the PUBACK, and the
exchange is held to the generation's discard
([issue #99](https://github.com/nberlee/mqtt-nats-broker/issues/99) /
[issue #90](https://github.com/nberlee/mqtt-nats-broker/issues/90),
`outbound_ack_route.go`).

**Every removal states why.** `untrackPublish` and `untrackPublishEntry` take a MANDATORY
`mqttUntrackReason`:

- `mqttUntrackAnswered`: the client's acknowledgement is being handled (the ACK handler,
  and `endSendWith`'s acknowledgement settlement); installs nothing;
- `mqttUntrackEnded`: the exchange positively ended (`removeLineageProjectionsLocked`,
  from an accepted ended observation); installs nothing;
- `mqttUntrackUnanswered`: every other removal. Only this reason, with
  `PossiblyAttempted` evidence, installs an AckRoute binding, in the same `sess.mu`
  section that removes the entry (`installAckRouteForRemovalLocked`). With
  `MarkerStanding` nothing is bound (a cancellation that decided it owes its withdrawal);
  with `Unknown` nothing is bound and the producing owner keeps it.

**The evidence is an enum whose zero value proves nothing.** `mqttSendEvidence` has
exactly three values: `Unknown` (the zero value), `PossiblyAttempted` and
`MarkerStanding`. The entry form (`mqttEntrySendEvidence`) is `PossiblyAttempted` only for
an acting entry this object owns that is classified possibly attempted (`transmitted`,
whether or not a marker deletion is still owed) and is not a pending store, a foreign or
marker-opaque reservation, or a cancelled placeholder; `MarkerStanding` for an acting entry
that holds its marker with no possible attempt; `Unknown` otherwise. `PossiblyAttempted` is
positive evidence of a POSSIBLE attempt, not of a local write or of wire receipt: the
entry recorded its own transmission intent, or recovery found its marker authoritatively
absent or a recovered output token beside it (below). There is no record form of this
enum: the record-side evidence, a register's marker read authoritatively absent, is the
write boundary's own read (`mqttRefutedCancellation`), and no binding is ever built from
a record.

**One binding index, two roles** (`mqttAllocationAckBinding`, keyed by generation and
identifier):

- **HandBack**: an abandoned delivery's binding (its register is `delivery_abandoned`,
  its exchange carries the abandonment fact). Terminal reconstruction is allowed, and its
  ending is matched by the abandonment fact. A SHARED HandBack also keeps the source-ACK
  gate closed, so it is removed only when its exchange ended AND its register is proven
  deleted (or on discard).
- **AckRoute**: a possibly attempted delivery whose entry was removed unanswered. It is
  built from the ENTRY (slot reference, nonce, lineage, acquisition, QoS, source), never
  from a record read; its register stays at `publish`. It ends on its lineage's ended
  observation alone, shared or not, and holds no source gate. A retained or slot-only
  (experimental affine) entry gets none: a retained register names its materialization,
  which the entry does not carry, and the slot-only class is chapter P's.

A HandBack replaces an AckRoute of the SAME allocation (the abandonment upgrades the
routing binding it found); nothing else is ever overwritten, and an AckRoute never
replaces a HandBack. A binding authorizes no output, allocates nothing and holds no charge:
the custody ledger holds those, by the exchange.

**Identity, authority and owner of an arriving acknowledgement:**

| Population | Identity carrier | Completion authority | Owner |
|---|---|---|---|
| Acting entry, including one restored by a complete resume | the entry's slot reference | the ordinary handler path; durable steps re-validate identity and acquisition | the handler, then the terminal-retry worker (PUBACK, failed PUBREC), intent resolution (successful PUBREC) or `mqttProcessPubComp` (PUBCOMP) |
| AckRoute or HandBack binding, no live entry | the binding (allocation, lineage, acquisition, QoS, source) | `resolveAbandonedAckLocked` + `mqttAckSnapshot`, so the bound acquisition is what `intendPubRelSlot` and the terminal path check | as above, from the binding |
| Marker-opaque reservation (recovery could not decide the marker) | the reservation | none: whether the PUBLISH was sent is unknown | none on this connection; the ACK is declined, and the next COMPLETE resume replaces the reservation |
| No entry after a failed pre-apply reread | none | none | none; the ACK is dropped and the next complete resume restores the entry |
| Foreign, bodyless or mismatched reservation, or a cancelled placeholder | not this exchange's | none | declined |

The handler's no-entry case resolves either role's binding under `sess.mu`, after
`sess.c == c`, and never reads an occupant by identifier to invent one. A successful
PUBREC on an AckRoute keeps its intent semantics: its register was never re-phased, so
`resolvePubRelIntent` answers `mqttPubRelIntentStillOwed` while the register's acquisition
still equals the binding's, and the resolution worker retries `intendPubRelSlot` (at most
one whole invocation per resolver attempt); a moved acquisition is a successor
transmission, answered `Other`, never retargeted, and the binding retires.

**Removal is by proof**, through one boundary (`removeAbandonedAckBindingLocked`):
`Ended` (enough for an ordinary HandBack and any AckRoute), `EndedAndDeleted` (a shared
HandBack), `Discard` (the generation discarded by authority) and `Handoff` (recovery's
acting restore of the same allocation retires an AckRoute, so the two never both route
the acknowledgement). Removal is an exact compare-delete, so a delayed ending cannot
discharge a replacement binding.

**The ended-lineage veto.** The custody ledger records every lineage it accepted an
ENDED observation of (`endedLineages`, filled by `noteEnded`) for the generation's life,
and an AckRoute install for such a lineage is refused: ended phases are absorbing and an
exchange subject is create-only per lineage, so binding an ended exchange could only route
a later reuse's acknowledgement to an obligation that no longer exists. A HandBack is
exempt. The memory is one lineage string per ended exchange, replaced with the ledger.

**A standing marker beside outstanding output authority is not proof of
non-transmission
([issue #90](https://github.com/nberlee/mqtt-nats-broker/issues/90)).** The
marker proves non-transmission only together with a
register that carries no token (the write boundary's rule, "Outbound in-flight
registers"): a holder whose output token is still outstanding can record intent, delete
the marker and write after any read of it. Recovery's send-state derivation
(`recoverInflightRegistersOnce`) therefore classifies a validated ordinary `publish`
register whose marker stands and which carries an `ActionToken`
(`mqttRecoveredOutputAuthority`) as POSSIBLY ATTEMPTED, and every routing decision that
may drop a register as never sent asks one predicate, `mqttRecoveredProvenUnsent`
(decided, not opaque, marker standing, not possibly attempted). Such a register stays in
the restore population: neither the genuine-cancellation arm nor the consume arm over a
non-reofferable source takes it. The marker's own disposition (`mqttMarkerInstallUnsent`)
has no token input, so it states what the marker proves and the derivation overrides it.

**The invariant that makes the recovery read sufficient.** An ordinary acquisition
(`opAcquireAction`) commits the authority transition, the action and the register token
in one atomic batch, under the acquiring connection's ACCEPTED generation and tenure at an
expected authority sequence, so once a successor tenure is accepted a displaced holder
acquires nothing more. The successor's recovery runs after its accept, and both intent
and the write need a held token. Every token under which a displaced holder can still
write is therefore visible as `ActionToken` at the successor's recovery read. A landed
acquisition whose response was lost is in the same batch and is adopted for cleanup only
(`resolveUnacquiredPublishAction`), never for transmission. The argument covers
authority-backed acquisition only: the slot-only class (chapter P) takes its token by a
standalone CAS and is excluded. The same read covers this object's own live section on a
resident repeat recovery.

**A possible attempt and a marker debt are independent facts.** `mqttRecoveredSend`
carries `transmitted` (the classification: identifier held, never released as unsent,
DUP=1 on the next send) and `markerSeq` (a standing marker the next sender must confirm
deleted before it writes) separately, and `mqttRecoveredPending` copies them
independently. A token-bearing register keeps its marker sequence as deletion DEBT: a
holder that drains without recording intent leaves the marker standing, and a later
transmission of ours that did not confirm the delete first would leave a standing marker
over a real PUBLISH, which a later recovery would read as proven unsent. A nonzero
`markerSeq` therefore means marker presence, not non-transmission. On a resident repeat
recovery an eligible same-allocation resident (`recoveredResidentEligibleLocked`: an
ordinary acting entry, not opaque, demoted, foreign or cancelled, held under custody for a
lineage that has not ended) takes the classification monotonically, keeping its marker
and any live section's captured DUP and marker; another allocation's resident is never
touched.

**Consequences, through the existing mechanisms.** `provenUnsentReleasableLocked` refuses
the entry, so no expiry, drain withdrawal, teardown purge or void staging releases it as
unsent; `drainClaimDispositionLocked` enrols it as a started delivery; an UNANSWERED
removal by any other route meets `PossiblyAttempted` evidence and installs the
allocation-bound AckRoute, whose identity, ended-lineage veto, lifecycle and release are
unchanged; and a retransmission carries DUP=1 and still confirms the retained marker's
delete before the write. A drain finishes such a delivery without a recovered
`jsAckSubject`: `finalizeDrainDelivery` releases the register, persists the claim's
removal and finishes the drain whatever the ACK subject, and only the source-ACK
submission depends on one (the in-session disposal of the drain's consumer after a failed
save is [issue #126](https://github.com/nberlee/mqtt-nats-broker/issues/126)'s
gap, `docs/ROADMAP.md`). The conservative classification's cost, a
never-written message retained and later sent with DUP=1, is stated in
`docs/CONFORMANCE.md`.

**A successful acting restoration supersedes the allocation's void verdict.** A
nonce verdict says "never transmitted"; an ordinary acting entry restored on a decided,
non-opaque possibly-attempted classification (marker absent, or a recovered output token
beside a standing marker) contradicts it, and left standing the verdict would fence every
retransmission in `beginSendLocked` and strand an exchange the client may hold. In the
`sess.mu` section that installed the entry, and only after the custody-gated install
succeeded, recovery retires the nonce (`retireSupersededVerdictLocked`): on a fresh
install, and on the eligible same-allocation resident above even when that resident
already read transmitted. Never during speculative classification, on a failed install,
for an opaque reservation or for another allocation's restore. The helper frees no parked
reservation and hands off no exclusion, unlike `forgetVoidedReg`: a restoration is not
a release. It moves `voidedRegsRev` only when membership changed, so the revision-keyed
persistence (`persistVoidedRegs`) records the omission. A crash before that write, or a
fork repair's union resurrecting the nonce (the merge runs before recovery), makes the
next recovery repeat the same handoff. The `beginSendLocked` fence itself stays
unconditional: a genuine cancellation (marker standing, no output token) is proven
unsent, never reaches a restore, and stays fenced.

**`piSpaceIncomplete` gates none of this.** Its readers are the allocator and the
recovery-release and disposal-recovery gates; a bound exchange completes and releases its
custody while allocation stays withheld after an incomplete recovery. Not covered, stated
in `docs/CONFORMANCE.md`: a crash between receiving an acknowledgement and its durable
advance (R-B). A PUBCOMP answers a PUBREL entry and keeps its own owners, unchanged.
Where recovery could not decide the PUBREL side, the PUBCOMP is declined until the next
complete resume, as before; for an ordinary QoS 2 exchange the decline happens at the
recovery placeholder PUBREL entry a cold resume installs (`regRecoveryPlaceholder`),
not through `recoveryPIHeldLocked`, which that class never reaches.

**A drained source records its PUBREL intent first.** When an AckRoute's successful PUBREC
answers a delivery whose source a drain still claims (a drain-owned deny installed the
binding), the handler records the drain's PUBREL intent (`recordPubRelIntent` with the
binding's nonce) BEFORE `intendPubRelSlot` moves the exchange, exactly as the live-entry
path does: the drain's claim is released only by a confirmed PUBREL, and the canonical
PUBREL is delivered only for the exchange the intent names.

### An admission that may have landed keeps its source

One source delivery has at most one un-ended exchange (past PUBREC, see "An acknowledged
PUBLISH is not sent again"). An admission can LAND while this broker cannot tell that it
did: its response is lost, every readback of its register fails and its custody resolution
stays unresolved, so the ladder gives up and `abandonInflightRegister` drops the entry and
the source mapping. Without a record of it, the source's next offer would be a stranger to
the session and be admitted again, under another identifier and another lineage, while the
first stood at `Publish`; witness W5b (`TestContinuityW5bLandedThenUnreadable`) is
that shape.

**The continuity record** (`outbound_admit_continuity.go`). An abandonment whose admission
the custody ledger reports landed or still unsettled (`admissionMayHaveLanded`), or whose
lineage the ledger holds an exchange for, installs an `mqttAdmissionContinuity` keyed by
the source delivery `(durable, sequence)`, in the abandonment's own `sess.mu` section,
instead of deferring the source. It carries the generation, epoch, allocation nonce,
lineage, identifier and the ADMITTING connection's licence (`mqttLicenceOf(c)` of the
ladder that gave up, the entitlement it admitted under), never the session's current
binding, which after a takeover is the successor's. Only
the ledger-admitted classes (ordinary and shared) install one: a retained copy has no
source delivery to refuse, and the experimental slot-only class has no ledger admission
(chapter P). An abandonment whose register the door destroyed after reading or making
its exchange ENDED (our own write, ended by another continuation) installs none: the
zero licence it carries authorizes nothing, and the source is deferred as before. While
the record stands, `trackPublish` refuses that
delivery's offers, keeping only the latest acknowledgement subject on the record, never in
`sess.deferred`. It is a refusal, not evidence: it authorizes no output and ends nothing
on its own say-so.

**The dispatcher owns it.** Each unit takes exactly ONE step, so each stays within its
own dispatcher row and the per-pass bound holds:

- **superseded:** a resume restored this allocation's own entry (same identifier, nonce
  and source delivery, `continuityRestoredLocked`); the entry owns the delivery, its
  retransmission and its acknowledgement, and the record retires;
- **settle:** the admission attempt is still unsettled; settle it (resolve, abort,
  resolve);
- **withdraw:** a previous classification marked the withdrawal due; ONE
  `withdrawUnsent` under the recorded licence, which reads, and whose boundary
  re-checks, the unsent marker. Landed: the obligation is ended `WithdrawnUnsent`, the
  record retires and the offer is NAKed. Unlicensed (a successor serves): the record
  retires and the successor's recovery classifies the obligation under its own licence
  (withdrawn where its source is gone, restored as an unsent acting entry over a live
  source). Any other outcome: the mark is cleared and the next unit re-classifies (the
  register may have moved);
- **classify** (two reads, the register and the exchange): the exchange owes no further
  delivery (`mqttExchangeDeliveryDutyEnded`: ended, its delivery abandoned, or its
  generation discarded; all absorbing), the record retires; nothing of the allocation
  landed (exchange absent, the register absent or another allocation's, the attempt
  settled), the record retires and the withheld offer is NAKed, so the source re-offers
  it as a fresh delivery; landed, at `Publish`, the
  register this allocation's at `publish` with no token and not retired (W5b's
  population), the withdrawal is marked due and the record re-queued at once, so the
  withdrawal is the next unit's step; an indeterminate read, retained at its backoff.

**Every other state keeps the refusal, conservatively.** A possibly-attempted landing
(marker absent), one past PUBREC, one carrying an action token, or one
that cannot be read was NOT reached by any witness for this population, so no disposition
was built for it: the source's offers stay withheld (never doubled) and the record is
retried at its backoff. A same-generation resume whose recovery restores the
allocation's own entry supersedes the record: `trackPublish` or the dispatcher's next
unit, whichever runs first, retires it, and the restored entry serves the offer rather
than the offer being refused. Recovery restores that entry only over a source that can
still re-offer the delivery; W5b's same-object-resume subtest witnesses it over a live
source. Otherwise only a generation change drops the records, with the ledger. W5b,
with the record in place, observes the re-offer withheld, the first admission settled
and withdrawn on its standing marker, then the source re-offered and admitted once.

**Across a cold peer resume** the record is A's memory and dies with A. The peer's
recovery classifies the landed never-sent obligation by its source, as it classifies any
proven-unsent register: over a gone source (Complete or Lost) it withdraws it
(`WithdrawnUnsent`), and a subsequent offer allocates afresh and requires a new
admission; over a source that may still re-offer (Live, or Unknown) it restores an unsent
acting entry, and the offer continues it under the same identifier. At most one un-ended
exchange exists throughout. `TestContinuityColdPeerResumeFollowsTheSource` witnesses the
gone and Live arms
([issue #151](https://github.com/nberlee/mqtt-nats-broker/issues/151)).

### A shared exchange depends on its exact acquisition

**Since 7a a shared-group QoS 1 delivery is an ordinary obligation.** It is admitted
through the authority (`admitSharedInflightPublish` -> `opAdmitPublish`) — register,
unsent marker and exchange in one batch — acquires its output, advances on its captured
acknowledgement, is charged by the custody ledger, and is withdrawn, abandoned and cleaned
up by the same continuations as any other exchange. The slot-only class
(`mqttDurIsSlotOnlyClass`) is the experimental affine route alone. Supported shared
delivery is QoS 1: a shared QoS 2 offer is diverted to the affine move before admission,
and the shared admission refuses any other QoS. `storeInflightRegister`'s sole remaining
production caller is that experimental route (chapter P converts it and deletes the
writer).

**What it depends on is an ACQUISITION, not a resource.** A group consumer is held by
several generations at once, so no per-generation resource can express it; what keeps it —
and with it the interest-retained source message a member still owes its client — alive is
that this generation's acquisition stays listed in its ledger (`shl.<idHash>.<gen>` on
`$MQTT.shared.`). So the exchange carries `SharedAcq`, the exact `{Group, Inc, Acq}` it
depends on, written once by the admission and carried unchanged through every successor.
It is never re-derived later: a register can be destroyed without ending its exchange, and
a durable name identifies the incarnation, not which of this generation's acquisitions of
it the delivery arrived under (a multi-level filter's main and level-up memberships can
hold one incarnation through two). One pair rule, `mqttCheckSharedAcqPair`, binds a
register and its exchange wherever both are in hand — admission, action acquisition and
its write boundary, the acknowledgement class gate, abandonment, the withdraw door,
recovery classification and recovery owner selection: a register on a shared durable
requires an exchange naming exactly its incarnation's acquisition, any other register an
exchange naming none. A contradiction is an unsupported persisted shape: refused, never
inferred or repaired, and refused before any output.

**Which acquisition.** The delivery callback selects it once, under `sess.mu`, from the
session's own memberships (`sharedAcqForDeliveryLocked`): every Main or level-up
acquisition whose group key and incarnation match the delivery's durable and which has no
pending release verdict, the smallest acquisition nonce winning, so the choice depends
neither on map order nor on install order. It is captured with the SHARED tenure this
CONNECT acquires under and never recaptured on a ladder retry.  **Readiness is taken
inside the attempt, after the authority read.** `opAdmitPublish` reads the serving
authority, compares the connection's entitlement, and only then checks the shared
dependency (`mqttSharedAcqReadyForDependency`): the ledger valid and open, carrying the
captured shared tenure, listing exactly this acquisition; the group record serving this
incarnation and not retiring it; the physical consumer present. The batch CASes the
authority revision it read, so a readiness observation is fenced: an admission that
observed readiness before a later authority advance lands before it or loses its CAS, and
a retry re-runs the whole ordered check. Two tenures are compared and neither is merged:
the connection's entitlement against the authority's, and the captured shared tenure
against the ledger's (their consolidation is step 8's).

### The release fence: an acquisition is released only when nothing depends on it

**Why a release needs a fence
([issue #107](https://github.com/nberlee/mqtt-nats-broker/issues/107) 7e).** An
unacknowledged shared delivery is retransmitted by the group consumer RE-OFFERING its
source (the register holds only `Dur`/`Seq`, and the re-offer maps `(jsDur, sseq)` through
`cpending` to the existing identifier), and on the interest-retained `$MQTT_msgs` that
source lives only while some holder keeps the consumer. A release that ran L1 while an
exchange still owed delivery through that acquisition would, for the last holder, delete
the consumer and the source with it, leaving the exchange at `Publish`, its identifier and
charge held, with nothing left to send.

**One route.** Every release — UNSUBSCRIBE, forced leave, failed join, whole-packet rollback,
resume verdicts and cancellation (`executeOwnVerdicts`), the verdict sweep, T3 of a closing,
and the recovery executor's closing below — reaches L1 only through `executeSharedRelease`
(`shared_release_fence.go`). An OPEN ledger's release there runs, in order:

1. **CLOSE.** A ledger-only `close` batch adds the nonce to the ledger's `closed` list (any
   tenure composes it; its authority is the verdict executed). `closed` is monotone until
   the release removes the entry, and readiness refuses a closed acquisition
   (`mqttSharedAcqReadyForDependency`). The write boundary refuses a release from an open
   ledger whose prior does not list the nonce closed, and a release drops it from `closed`
   with the entry.
2. **FENCE THE AUTHORITY**, after a read showing the close durable. The close on the ledger
   and the admission's CAS on the authority are two writes; the ORDER is the fence. They now
   share `$MQTT_sess`, so one batch could carry both, but this protocol does not. The
   authority is read at sequence S; if it is SERVING at the released generation a
   `fence-shared-release` transition (revision +1,
   nothing else, no member, SERVING predecessor) is committed against S. **Fenced means a
   CONFIRMED advance**: the batch landed, or a re-read shows a stored sequence past S — a
   committed write after the close, which every admission CASing S or earlier loses
   against. A rejection is not itself a fence (10164 says another batch is in process, not
   that one committed, and the in-process batch may be exactly the admission to exclude),
   so a non-landed outcome re-reads and an unchanged S re-attempts. Any other authority
   needs no write: CLOSED or another generation never serves this one again (a
   generation is never reissued);
   ABSENT admits nothing (there is no missing-authority fallback); unreadable withholds.
3. **DEPENDANTS.** The generation's inventory is read after the fence
   (`mqttTraverseGenerationInventory`, the custody census's own traversal: the ledger's
   `Lo` and `Hi`, every duty `Lo..Hi`, every exchange a duty names; a position below the
   floor is retired, its duty reclaimed — an ending, which never owes delivery — or carried
   to a representative inside the range). The coverage rule puts every admitted
   obligation's duty in its admission batch, so every admission that landed before the fence
   is below that `Hi`, and none lands after it. An exchange naming EXACTLY this acquisition
   at phase `Publish` — the only phase that owes delivery from the source; a pending-drain
   phase owes an output drain, a delivery abandoned on an ACL deny hands its source back
   without awaiting the consumer, and the ended and discarded phases transmit nothing —
   WITHHOLDS the release (`errMQTTSharedReleaseWithheld`); any uncertain subject withholds
   as an error. Cost: O(span) per such episode — what the floor has not retired
   ([issue #114](https://github.com/nberlee/mqtt-nats-broker/issues/114)).
4. **L1**, and L2 for the last holder, as before.

**Two shortcuts, each an authorization rather than an observation.** A SEALED ledger
releases at once (step 4 alone): a seal is written only by a closing under a won teardown
claim or under the committed discarding closure, so the generation never serves again and
no retransmission of its is owed — a socket still attached while eviction catches up does
not restore a retired generation's entitlement. And where the generation's DISCARDING
closure stands, steps 2 and 3 are skipped: no admission or new output acquisition of it can
land (both need a serving authority at the generation), output already acquired is a drain
concern, and the 7d recovery owner ends every exchange. Neither shortcut waits on 7d's
progress, so the discard and the shared closing never wait on each other.

**A withheld release is re-attempted, never dropped.** The verdict stays in the record. The
verdict sweep retries it on every stable pass. And the OWNER re-triggers it
(`shared_verdict_kick.go`): when the session observes, for its current generation, an
exchange carrying a shared acquisition that has left `Publish`, and it owes a release, it
runs its verdicts again — from the STORED record only, because the in-memory map also holds
prospective verdicts between a membership removal and its save, and executing one would
close an acquisition the record still holds. The run is bound to the generation that kicked
it (the session object is reused across generations): it executes nothing unless the record
is still that generation's, drops settled nonces from memory only while the session still
is, and touches its kick state only while it still names that generation; a kick arriving
while a run executes sets `again`, and the run loops before it clears `running`.

**A denied shared delivery is handed back, never acknowledged.** Abandonment on an ACL
deny is durable exactly as for an ordinary delivery (the fact, the charge released, the
identifier kept), and the abandoned-ACK binding is installed as the MQTT acknowledgement
route. But acknowledging the source would consume the group's message on behalf of members
who ARE allowed it, so the source is never retired and never positively settled: the
disposal submits one paced NAK and settles. The class is closed at the primitive rather
than route by route: every positive source acknowledgement passes through ONE gate
(`submitSourceAck` / `submitSourceAckLocked`, `outbound_source_ack_gate.go`), which
refuses — submitting the paced NAK instead — while this session holds a HandBack for that
`{durable, sequence}`: a binding for it in the abandoned-ACK set, or a disposal owner
still unresolved. The check and the submission are one critical section under `sess.mu`; a
confirmed acknowledgement is prepared outside the lock, enqueued under it with the check,
and awaited outside it; a continuation's submission revalidates, in that section, that it
is still the installed owner; a hand-back is never a completion proof. A structural census
(`TestEverySourceAckIsGated`) fails on any positive-ack primitive, payload or request kind
named outside the gate. A re-offer of a held source to this member is handed back before
tracking, and a shared QoS 0 offer checks before output (a HandBack installed after that
check can overlap the write; the gate still hands back, and the resulting duplicate is
`docs/CONFORMANCE.md`'s stated residual).  **The HandBack lasts as long as the register.**
A SHARED binding is removed only through one boundary (`removeAbandonedAckBindingLocked`)
and only on proof that the exchange ended AND its register's deletion was positively
established (a confirmed identity-bound delete, or an absence read), or on the
generation's discard; an ending alone — which is all custody observation sees — keeps it,
so a re-offer is never acknowledged away while the register and the identifier it holds
still stand. An ordinary binding keeps its removal on the ending alone. Recovery
reconstructs a shared binding for an unanswered abandonment and for a Terminal exchange
still carrying the fact. A late PUBACK is routed by the binding and ends the exchange
Terminal; its cleanup settles the handed-back source by that ending alone, and the
register is deleted against it. For every binding, shared or ordinary, the one a terminal
cleanup removes is resolved from the set by the exact allocation
(`abandonedAckOfAllocationLocked`), never taken from what its terminal owner captured: a
PUBACK that captured the entry before the disposal installed the binding carries none. The
binding would then outlive the register, as a HandBack that hands back every re-offer or as
an identifier index that no later allocation on that identifier can install over.

**Close and resume.** The close's shared purge gives up only a shared delivery proven
never transmitted, through the ordinary withdraw door (a marker-evidenced tombstone and a
durable exchange ending; an exchange that cannot be read keeps its charge and identifier,
the ordinary disposition); a possibly-transmitted one keeps its identifier and custody (a
disconnect is not client completion) AND its source mapping. That last part is the purge's
SURVIVING-DISCONNECT mode: the group durable survives the disconnect and re-offers the
source to this member when it resumes, so the mapping is what makes that redelivery a
retransmission of the SAME exchange under the SAME identifier with DUP set
([MQTT-4.4.0-1]), on a resident resume exactly as on a cold one. A delivery-target
teardown (forced leave, deferred delete, shared release, UNSUBSCRIBE) still drops every
mapping. Nothing records a lost same-delivery contest. What this does not provide: if the
group redelivers the source to ANOTHER member while this one is away and that member
acknowledges it, this member's exchange stays at Publish, charged and reserved, until the
generation is discarded (`docs/CONFORMANCE.md`). A resume does not CAS-claim shared (or
any ordinary) registers: the inventory traversal and the connection's entitlement decide
them (next sections but one).

### A restored delivery denied on resume is abandoned

An ordinary PUBLISH that may have been transmitted and is denied by the resuming
connection is abandoned durably. This remains a retransmission deviation.
Drain-claimed deliveries retain their separate drain-owned disposition and its
documented limitation; affine, retained, expiry, oversize, indeterminate authorization and
metadata-only destruction do not acquire this abandonment rule. A SHARED-group QoS 1 delivery
does since 7a — its abandonment is durable in the same batch — but its source is HANDED BACK
to the group rather than acknowledged (see "A shared exchange depends on its exact
acquisition").

The authority batch writes the exact register's abandonment projection and the
exchange's immutable historical fact together. The fact binds deciding tenure,
allocation, acquisition and source identity to a validated source ACK reply.
Creation requires the deciding serving authority and positive output evidence;
missing evidence does not prove that output never occurred. Every later exchange
rewrite preserves the fact. Charge reconstruction reads it independently of the
current phase, so later protocol advancement cannot recharge the exchange.

Local abandonment does not end identifier custody. An immutable ACK binding
survives scheduling-entry removal and is reconstructed from a validated pair.
Identity-bound PUBACK or failed PUBREC can end the exchange; successful PUBREC
establishes durable PUBREL intent, followed by canonical materialization, PUBREL
output and PUBCOMP. Live output actions retain their independent identifier hold.
Delayed completion compare-deletes only the captured allocation's binding and
cannot remove a successor's entry, source suppression or output hold.

A session-owned disposal contains immutable denial evidence, unresolved attempt
handles and exact allocation/source indexes. It is registered before worker
admission; admission refusal and failed shutdown attempts leave it owed.
Callbacks retain validated offers and wake this owner. AckWait and scheduling
entries are not its continuation owners. Off-lock completions and queued retries
check generation, allocation identity and installed instance. Ordinary recovery
cannot replace a busy disposal: classification leases the idle instance through
apply. A later successful resume installs its successor before releasing the old
restriction, obtains fresh authorization where needed, and persists the existing
transactional drain floor before activation. Local classification cannot complete
global recovery provenance or custody reconstruction.

Source settlement and MQTT protocol advancement are distinct. Ordinary registers
persist a validated SourceAckReply bound to their source; ACK-first Terminal or
Rejected successors retain this metadata even when abandonment never landed.
Their retained terminal register carries suppression and reconstructible source
cleanup, without inventing abandonment. Cold recovery does not need a source
re-offer or an in-memory reply. The source owner retains suppression through
confirmed settlement; submission or timeout alone is not confirmation.

**An acknowledgement's release never runs on the delivery goroutine.** Suppression only
works if the source's re-offers can REACH it while it stands. A PUBACK (or failed
PUBREC) that lands while its PUBLISH's send section is still draining parks on the
section, and the section's end then owes the acknowledgement's terminal release; so does
a send section whose action resolution binds an acknowledgement
(`resolveAckAttempt`, `acquirePublishAction`, `resolveUnacquiredPublishAction`). A send
section runs on the subscription's delivery callback, and JetStream's re-offers of the
same source queue behind it on that one goroutine. Run there, the release — several
JetStream round trips ending in the confirmed source acknowledgement — settles the source
and lifts its suppression first, and a re-offer queued behind it is then admitted as a NEW
delivery of a message the client already acknowledged (fresh identifier, DUP=0) whenever
the release is slower than AckWait. Every such site therefore HANDS the release to the
terminal-retry dispatcher
(`handOffAcknowledgedPublish`): same attempt, same ACK authority and binding, the
identifier held and the source suppressed until the attempt confirms, shutdown through
`admitWillWorker`/`recordOwedTerminal` — but with its first attempt PROMPT (delay 0, the
flag consumed only when the worker commits to the attempt, so a worker that yields to a
recovery scope keeps it; later attempts are paced at `mqttActionReconcileDelay`). Only the
read loop's acknowledgement handler (`mqttProcessPublishReceived`) runs the release inline
(`completeAcknowledgedPublish`); there it holds no delivery back.
`TestMQTTAcknowledgedReleaseRunsInlineOnlyOnTheReadLoop` binds every inline entry —
including the low-level `attemptTerminalRegisterRelease` with acknowledgement authority —
to the handler, the dispatcher and Phase 3b. The rule removes one source of delay; it
establishes neither an ordering between the delivery callback's queue and the
acknowledgement's confirmation nor a suppression that outlasts every outstanding re-offer,
so a re-offer that came due before JetStream processed the acknowledgement can still reach
admission after settlement (the QoS 1 residual in docs/CONFORMANCE.md).

The source-retention rule covers every live-generation deletion entrance:

- Recovery and reconciliation through `recoverPublishTerminalSlot`.
- `completeAcknowledgedPublish`, `attemptTerminalRegisterRelease` and
  `scheduleTerminalRegisterRelease`, including `resolveAckAttempt`, action-drain
  completion and shutdown final passes.
- `finalizeTerminalSlot` and `finalizeTerminalSlotObserved`, including correlated
  canonical/duplicate PUBREL disposal and continuation callers.
- `clearRetiredSource`, `resolveRetiredSource` and batched recovered-source cleanup.
- `deleteInflightRegisterFor`, including release, rollback and delivery cleanup.
- `deleteInflightRegisters`, `deleteInflightRegistersClassified`, collected
  recovery deletions, reconciliation and orphan cleanup.
- `reapObservedRegister`, `reapLoadedRegister`,
  `reapRegisterWithVerdictGated` and `reapRegisterGatedOutcome`.
- `reapRegisterWithVerdict`, `deleteInflightRegister` and
  `deleteInflightRegisterConfirmed`, reached only with an exact validated decision.  The
  common destruction-admission boundary independently requires source completion for
  ordinary terminal carriers, including no-fact carriers. Caller checks and collected
  sequences cannot substitute for this proof. The ONE exception is a shared terminal
  carrier whose exchange reads Terminal with its abandonment fact: its source was handed
  back and no completion can exist, so the boundary accepts a separately typed
  `mqttHandBackTerminalProof` — minted from a fresh exact-pair read and bound to the
  observed register version — in place of the source completion, and every other guard
  still applies. `reapIncarnationRegisters` and `deleteInflightRegistersPipelined` retain
  only the positively authorized generation-discard exception. Changed tenure or failed
  recovery is not discard authority. A live PUBREL action independently prevents terminal
  finalization; source completion does not drain that action.

Successful-PUBREC resolution has its own admission-refusal and shutdown owner;
a disposal owner does not own packet-derived PUBREC meaning. Failed final
attempts remain owed. After process loss, an unpersisted PUBREC cannot be
reconstructed from an abandoned pair, and an unlanded denial is not durable
evidence. Recovery reconstructs the durable branch actually present.

With stable serving authority and eventually successful operations, installed
owners converge without incidental traffic while their required actions remain
authorized. Failed or incomplete recovery that displaced an unlanded denial may
remain fail-closed until a later successful resume. Returning storage alone does
not authorize the old denial under a successor tenure. Exchange obligations,
unresolved handles and restrictions survive that window.

Generation discard uses the production close, drain, retirement-permit and
teardown path. It removes old ACK bindings and disposal/source indexes; queued
intent resolvers discharge upon observing retirement. Generation-scoped teardown
and its durable retirement evidence own surviving cleanup. Live output holds
survive reset until their holder drains; detaching a connection alone is not
generation discard.

**Acquisition history.** A register-only replacement carries the occupant's `Acq` (the
composer) and the write boundary requires it: a continued obligation keeps its
transmission history, so the last acquisition stays visible to every reader and no ordinal
whose action record already exists is re-used. The affine ladder writes its own
replacement without that check (chapter P).

### The acknowledgement's phase is derived from the packet

Checking that a proposed phase is a LEGAL move from where the exchange stands is a real
check and a different property: a fabricated phase can be perfectly legal and still answer
the wrong protocol event. A PUBACK read as a PUBREC records a transfer of ownership the
client never made.

So the phase is derived from what a dispatch site actually has — the packet type, the
exchange's QoS read from its own record, and the reason code — and the resolution takes the
ARRIVAL rather than a phase. The packet carries no QoS, so the PAIR is what makes a
mismatch detectable, and a mismatch is an answer to a different obligation rather than a
badly-placed move. A refused PUBREC transfers nothing and owes no PUBREL. A PUBCOMP ends
the exchange whatever its reason code, because the only failure permitted there says the
client no longer holds it. An ending observed while this broker may still emit is the
PENDING-DRAIN variant, and that pairing lives with the derivation for the same reason
everything else here does.

### Destruction is authorized by the resource

A resource **names** the obligations depending on it, by exchange nonce, and the transition
authorizing its deletion CASes the resource record — against the very transitions that would
add a dependency. Winning that CAS establishes both that nothing depended on it and that
nothing can be added afterwards. **A live resource with no dependents is deliberately not
deletable**: nothing has excluded a dependency arriving between the read and the act,
and that
exclusion is the whole content of the authorization. Cleanup records a classified
outcome —
removed, gone or replaced — because a successful delete is not a completed cleanup.

**A named edge, not a count, is the authorization.** A count can be decremented by a
transition that ended nothing, so it cannot prove that nothing depends on the resource. A
named edge is DERIVED at both ends — it is added only by the admission that creates its
exchange in the same batch, and removed only against that exchange's durable TERMINAL
phase — and it is removable exactly once, because the second attempt names something the
list no longer holds. For the source-replay and canonical-PUBREL roles the release rides
the very batch that ENDS the obligation
([issue #107](https://github.com/nberlee/mqtt-nats-broker/issues/107) 7c-lc), so it is
never a later act and never beside an authorization. A retained-material edge is released
once its exchange can no longer replay - ended, carrying the retained abandonment fact, or
its generation closed with Discard - as `mqttCheckResourceStep` checks. Several admissions
of one batch ("A subscription's fresh deliveries are admitted in batches") add their edges
to a resource in ONE member, because two members on one subject would carry two
expectations of which only the first can hold; so one act may add several edges, but only
HOLD edges of a name-owned consumer, each judged exactly as a single one is (its exchange
created by the batch, the resource not disposed, the name LIVE and owned). Every other
role and resource kind keeps the one-edge rule, and an act releasing a non-hold edge still
changes nothing else.

An empty list is written as `[]` and never `null`: a null decodes to a nil slice that reads
identically to an empty one, and "this record says nothing about its dependents" would become
indistinguishable from "nothing depends on it".

### A dependency edge names a ROLE, not just an obligation

An edge is `(exchange nonce, role)`, and the role is the part that makes releasing one
safe. Three roles, closed: `source-replay` (the resource is required for permitted
replay), `canonical-pubrel` (it carries the release obligation; OWED and STORED are
states of this one role, not two roles) and `retained-material` (a retained exchange
needs its payload's material to replay its PUBLISH, 7c). Each is written by exactly one
admission route - the ordinary and shared admission takes the source consumer in
`source-replay` and, for QoS 2, the PUBREL consumer in `canonical-pubrel`
(`assembleAdmitDeps`); a retained materialization takes its owner resource in
`retained-material` - and each is discharged by its exchange's durable ending.

The reason is not tidiness. One exchange can need one resource for several reasons, and
with one edge for all of them, that edge's release has to stand for all of them. What
the boundary checks is `mqttExchangePhaseEnded`, and **Terminal means protocol
completion with no outstanding output**. For each of the three roles that IS the whole
proof - an exchange at Terminal has nothing left to replay and owes no release - so
`mqttRoleDischarge` maps every one of them to the exchange's ending. Its default arm
still fails CLOSED: a role whose discharge is not the exchange's ending would be not
releasable, costing reclamation and never an obligation. Decoding already refuses
every role outside the closed set, so that arm is unreachable today.

Every supported role is ONE aggregate need for the (exchange, resource) pair, so no edge
names a constituent: an edge carrying a `Ref` is refused, and the member is kept only so
that it can be, since without it the decoder would drop the key silently and read the
former shape as an accepted `(nonce, role)` edge.

**Four former roles are refused, not migrated.** `output-action`, `ack-handler`,
`source-settlement` and `shared-affine` were defined, with discharge evidence this
broker never recorded, and no supported route ever wrote an edge in one. Under the
compatibility boundary a persisted edge carrying one is an unsupported shape: it meets
the same "unsupported role" refusal as any unknown string (`mqttValidateResourceEdge`,
reached through `mqttDecodeOutboundResource`). There is no migration and no
reinterpretation. The refusal never licenses dropping an edge or deleting a resource: a
refused resource record is counted unreadable by the enumeration that meets it, is a
load error to `loadOutboundResource`, and the write boundary refuses any transition
that mutates it, so the resource and every edge it names stay exactly where they stood.

### Provisioning is a separate axis from retirement

A resource record is written BEFORE the durable it stands for is confirmed to exist:
`opProvisionResource` commits the record so an admission has something to depend on, and
the physical create is a separate act whose outcome may be unknown. So a resource can
legitimately be LIVE with its provisioning still in flight.

Authorizing deletion in that window is how an orphan is made — the delete finds nothing,
the delayed create lands afterwards, and the account carries a durable that no record
names and no sweep will attribute. `LIVE -> DELETE_AUTHORIZED` therefore requires
provisioning SEALED as well as a zero dependency list. Sealing is a positive fact and is
never inferred from a lookup that found nothing. A source or PUBREL consumer is the
exception: its create is unfenceable, so it is never sealed, and its authorization instead
requires a route's disposal decision and retires its physical name in the same batch — a
late create then lands under a RETIRED name nothing can adopt
([issue #107](https://github.com/nberlee/mqtt-nats-broker/issues/107) §5.1, 7c-lc).

### The duty inventory: how work becomes discoverable

Enumerating records by subject filter is not discovery, for three reasons. It finds
RECORDS and not DUTIES — a provisioning operation or a cleanup has no record of its own
until it materializes, and a duty discoverable only once it has done its work is not
discoverable at all. It has no stable order, so a cursor over it must be a JetStream
sequence, and a sequence MOVES when a record is updated. And closure must seal a BOUND,
which a subject enumeration does not have.

So a generation carries a **ledger** (lifecycle state and an inventory high-water) and one
**duty entry** per obligation, provisioning operation and cleanup duty, at a stable ordinal
carried in the SUBJECT — the record's sequence moves and its name does not.

**An exchange duty names its exchange's packet identifier** (`pi`), and no other kind
names one, in every state, the relocation marker included; an exchange duty without it
is an unsupported shape and is refused, never read as "any identifier". The boundary
binds it where it is written: every allocated exchange duty names an exchange CREATED in
the same batch and generation, and its `pi` equals that exchange's
(`mqttCheckExchangeDutyIdentifiers`); a continuation that changes it re-identifies the
duty and is refused (`checkDutyContinuation`); a relocation carries it unchanged on the
marker and the representative (`checkFloorAdvance`). An exchange's own identifier never
moves either (`checkExchangeOverwrites`), so a duty naming one identifier names an
exchange that cannot hold another. That is what identifier exclusivity relies on
(below).

Allocation is a CAS on the ledger inside the admission's own atomic batch, which is what makes
ordinals contiguous: a batch that loses lands nothing, so no ordinal is consumed by a refused
transition and there is no hole a cursor can mistake for the end.

**Every duty is predeclared when the thing it concerns is admitted.** After closure the
inventory's SHAPE is fixed and only the states of its entries move. A resource's admission
reserves BOTH its provisioning and its cleanup duty, because the cleanup becomes
actionable when the last dependent goes — possibly long after closure, when allocating an
ordinal is exactly what the seal forbids.

**The seal is a fence, not a scan.** Closing a generation rewrites no exchange. The only
operation it must forbid is ordinal allocation, and allocation is the only operation that
CASes the ledger.

**Inside the floor, an entry is never individually deleted.** A resolved duty is updated to
its classified terminal result and left standing until the floor retires its position (next
section). That is what keeps "a missing or malformed entry is an inconsistency, not completed
work" coherent where it is read: inside `[Lo, Hi]` absence is never legitimate, so it is
never ambiguous between "done" and "lost"; below `Lo` it is legitimate by the floor's own
proof, and no reader looks.

**A duty's ending is proved, not asserted.** Reaching TERMINAL requires the thing the duty
is about to have ended: an exchange at a durable ending, a resource with provisioning
sealed, a cleanup with its classified outcome recorded. Immutability of a terminal entry
preserves an ending; it says nothing about whether the ending was earned.

### The inventory floor: retiring a live generation's history (issue #114)

The ledger carries a **floor** `Lo` and a **deletion watermark** `Del`
(`1 <= Del <= Lo <= Hi+1`, both required; a ledger without them is an unsupported shape
and is refused, never read as "floor 1"), so a live generation retires its ended
exchanges and duty entries instead of keeping them until the generation is discarded
([issue #114](https://github.com/nberlee/mqtt-nats-broker/issues/114)):

> Every position below `Lo` is RETIRED; every duty that still has work or evidence to
> carry has exactly ONE representative entry in `[Lo, Hi]`. Every position below `Del` is
> physically deleted.

**A position is retired one of two ways** (`outbound_floor.go`, `classifyFloorPosition`,
the one definition the composer and the write boundary share):

- **Reclaimed.** An exchange duty that is Terminal, whose exchange is at an IDENTIFIER
  ending (`mqttExchangePhaseEnded`; DeliveryAbandoned and Discarded keep the identifier
  and are never reclaimed), on which no resource still holds an edge (each hold its
  `Holds` index names, and a retained copy's owner, stands at CleanupComplete or lists no
  edge for the nonce), and whose register subject `(gen, PI)` no longer names the lineage.
  A resource duty that is Terminal while its resource stands at CleanupComplete. Every one
  of these facts is absorbing — a Terminal duty is immutable, an ended phase is absorbing,
  CleanupComplete is absorbing, an edge naming a nonce is added only by its admission, and
  a register subject that stopped naming a lineage never names it again — so what the
  boundary reads cannot become false before the batch lands.
- **Relocated.** Anything else that is decided: the duty is carried UNCHANGED (kind, ref,
  state, claim, outcome) to a fresh ordinal above `Hi` in the same batch, with a `from`
  provenance, and the old position becomes an inert `relocated` marker naming `to`. This
  is what lets the floor pass the duties that would otherwise pin it near ordinal 1 for
  the generation's life: the PUBREL consumer's, every live subscription's, an abandoned
  delivery's, a shared exchange stuck at Publish. A marker is legal only below `Lo`;
  inside the range it is an inconsistency.
- A position whose entry, exchange, register or resource cannot be read is **undecided**:
  the advance stops before it.

**A retained copy names its owner.** The exchange carries a write-once `retained_owner`
member, the owner resource's incarnation, bound by the retained admission's boundary to
the admitted manifest's own `inc` in both directions (`checkRetainedAdmission`,
`checkRetainedAdmissionCoverage`); it is the walk-free address the reclamation predicate
reads to prove the material edge released after the manifest itself is purged.

**Action drain is a property of the boundary, not a read.** No batch moves an exchange
DIRECTLY into an identifier ending — from a phase that is not pending-drain — while the
standing register naming its lineage holds an output token (`checkEndingBesideNoToken`,
keyed on the ending). The pending-drain phases exist so that an ending with output still
executing is recorded as pending-drain, and their arrow to the ending is the drain's own
completion; where the batch carries the register itself, the per-arrow rules decide (the
publish terminal arrow, PUBCOMP's pending-drain rule, the withdrawal's tokenless
occupant). And no action is acquired at an ended phase (`mqttActionPermittedAtPhase`,
enforced by `checkActionMembers`). So an ended exchange whose register no longer names it
has no token left that could emit.

**The advance is one atomic batch, `advance-floor`** (`checkFloorAdvance`): the ledger CAS
at the sequence it read, moving `Lo` forward and `Hi` by exactly the representatives it
creates, plus for each relocated position a create-only representative and a CAS of the
old entry to its marker. The boundary re-reads the ledger and every retired position,
re-decides each one, and refuses a position retired without its representative, a
representative that differs from the standing entry in anything but its ordinal and
provenance, and any other member. Like dispose-resource it is permitted under any
authority state and moves no ownership: retiring finished history is justified entirely by
absorbing, record-bound evidence. The ledger CAS orders it against every admission and
every other advance; the marker's entry CAS orders it against a continuation of the duty
it moves, whose loser re-finds the representative. Only this kind moves `Lo` or `Del`, and
only this kind writes a marker or a representative. On a SEALED ledger the floor is frozen
(the seal carries `Lo` and `Del` unchanged) and only `Del` may move.

**Physical deletion follows the watermark.** For each position in `[Del, Lo)`: a reclaimed
exchange duty's exchange record first, then the duty entry (a marker names no exchange),
each by the exact sequence just read and each "removed nothing" classified by a re-read;
then an `advance-floor` batch moves `Del`, which the boundary admits only over positions
whose entries are gone and only up to the floor the ledger was read at. A crash anywhere
leaves records in `[Del, Lo)` that no reader consults. Recovery finishes the deletions of
a sealed generation before its root may retire (`mqttRootRetires` requires `Del == Lo`).
Transition outcomes and action records are NOT deleted (their permanence is what
arbitrates delayed attempts and certified token clearance).

**Every reader reads `[Lo, Hi]`, and restarts only when the floor crosses it.** The one
traversal (`mqttTraverseGenerationInventory`: resume, custody census, background
reconstruction, the shared release fence) reads the ledger, batch-reads `[Lo, Hi]` and
reads every exchange an exchange duty names. A position that reads missing or as a
marker, or a duty naming an exchange that reads absent, re-reads the ledger: if the new
`Lo` is past that position (the naming duty's, for an exchange) the traversal restarts
from the new floor; otherwise it is a genuine hole and is UNCERTAIN exactly as before. A
bare sequence change — an admission, a watermark update — causes no restart; restarts are
bounded and each is caused by a floor advance. The census reports the ledger it read
(even when it fails later), the set of exchange nonces the range names, and whether it
completed. `findDutyInInventory` (the resource-duty lookups) follows the same rule. The
recovery sweep accounts a sealed generation's retired prefix examined and resolved in
constant time, without a read or a charge, and starts its bounded batch at `max(Resume,
Lo)`.

**Identifier exclusivity reads the inventory, not a subject list.**
`checkIdentifierExclusivity` traverses `[Lo, Hi]` of the ledger its own batch CASes and
refuses unless the traversal read the ledger at exactly the sequence the batch expects:
an admission or a floor advance landing after the read makes the batch lose. It reads
every duty in the range and validates it, exactly as the census does (a duty that will
not read is uncertain and refuses, whatever it names; restarts on a crossing floor are
the census's), but it reads only the exchanges whose duties name an identifier the batch
claims (`mqttTraverseInventoryForIdentifiers`, which shares the census's one pass and
returns no census): an exchange whose duty names another identifier cannot hold this
one. A duty naming the claimed identifier has its exchange read and judged as before,
Terminal duties included (an abandoned delivery keeps its identifier), and an unreadable
exchange behind it refuses.
Every exchange's duty is allocated in the batch that creates it, so the range covers
every obligation the floor has not proven ended and reclaimed.

**The walk remembers a position's identity, never its state**
(`outbound_duty_identity_cache.go`). A position's identity — kind,
the exchange or resource it names, an exchange duty's identifier — is written once at
allocation and never re-identified (`checkDutyContinuation`, `checkFloorAdvance`; a
relocation is a new ordinal), so the walk caches the identity of every position it read
and validated, keyed by client, account recovery epoch, generation and ordinal, in the
account assistant's shared core, and reads every position it does not hold (no
highest-seen shortcut: a hole is read like any other position). The ledger is read fresh
on every walk and its sequence is still what the admission's ledger CAS is held to, and
the exchange of every duty naming a claimed identifier is read fresh; a duty's state, an
exchange's phase, an absence or an availability is never cached. The cache prunes
positions below the floor (pruning is not completion: a miss is a read), evicts a
generation not walked for 10 minutes and the least recently walked beyond 64, caches at
most 65536 positions per generation, and stores a walk's fills only if the generation's
version (bumped by a prune, removed by an eviction) is the one the walk began with.
**Contract change, stated:** a cached position is not re-validated, so a later
out-of-protocol rewrite or corruption of that duty record is not re-detected by this walk
(the census still reads every position); and a restore of the stream under running brokers
would invalidate the cache the same way, so a restore requires every broker stopped, which
drops every cache. The census (`mqttTraverseGenerationInventory`) does not use the cache.

`enumerateGenerationObligations` reads the same traversal
(`mqttTraverseGenerationInventory`; its per-exchange action walk stays a subject walk:
actions are never deleted while their generation lives). A paged subject walk is sound
only over records that are never deleted — a deletion between pages shifts a live subject
past the cursor — so `streamSubjectsComplete` keeps its resource and certificate callers,
whose records are never deleted before their generation retires.

**An absence is classified, not inferred** (`classifyExchangeAbsence`, the one
definition): an exchange that reads absent is RECLAIMED — a positive, terminal ending —
iff the reader holds a LANDING PROOF for it AND a complete traversal of `[Lo, Hi]` taken
after the absent read, with no undecodable position, finds no duty naming it. A landing
proof is a typed value and one of exactly three: this process decoded the exchange; the
attempt resolver returned a committed verdict (LANDED or SUPERSEDED, binding and digest
validated) for an attempt that wrote the lineage — an ABORTED outcome is permanent too and
is not a proof; or a resume read a validated register naming it. Without a proof the site
keeps its pre-floor meaning. The sites: the custody observation of a held lineage (a
reclaimed lineage is released as an ending: holder, projections and bindings, the last
with the ended-and-deleted proof); admission continuity, which keeps the admission's
attempt handles (`committed` on the custody admission) so that a reclaimed admission
retires WITHOUT the NAK a never-landed one owes — and NAKs only on POSITIVE evidence that
nothing landed (every attempt aborted), an unresolved proof read retaining the record; and
the canonical PUBREL re-materialisation, whose validated register is its proof. The
write-boundary validators that read an exchange keep refusing absence: the predicate
already required every edge released, the owner cleaned, the duty Terminal and the register
gone, so no batch can be about a reclaimed exchange.

**A retired position's uncertainty waits for a census.** Custody keeps an unreadable duty
subject uncertain by subject; an individual re-read that finds it absent or a marker below
the current floor does not clear it — whatever it held may have been carried to a
representative the re-read cannot see — and instead demands a census. Only a COMPLETE
census, which read every representative, discharges uncertain duty subjects below its
floor; one inside the floor stays (a genuine hole).

**The floor unit** (`outbound_floor_unit.go`) is one more queue of the custody dispatcher,
so it inherits its single start site, admission, incarnation lease, close-cycle stop,
captured (generation, epoch, ledger) checks and its one tracked tick. Its demand is a
latch armed by an accepted ending, by any resident ledger read that finds deletion owed or
a span over `mqttFloorSlack` (32), and by its own periodic re-arm (`mqttFloorTick`, 30 s
+/-20%) while the inventory holds a span over the slack or retired positions not yet
deleted — which is what discovers a peer's completions and reclamations on a healthy,
continuously connected session. It is cleared only by a run that found nothing to do,
never by a timer, a refused start or a quit; it is part of `rearmCustodyAfterReopen`'s
owed work and goes with the generation. One unit — bounded to a few dozen store reads,
since it runs inline beside the cheap custody units — deletes retired positions if any are
owed (`Del < Lo`), else extends or executes this broker's horizon, then makes one bounded
prune of the ended-lineage veto. Every authority attempt it makes is a BACKGROUND one
(`admitBackgroundAuthority`, the foreground-priority handshake): it yields to announced
foreground operations, so the floor trails the traffic it reclaims instead of competing
with it. The horizon resolves, from the inventory and independently of custody, every
Pending exchange duty whose obligation reached a delivery-duty ending — in bulk, up to 64
per batch (`opResolveDuties`), so its writes stay a small fraction of the deliveries it
trails — which is what lets a fresh process, after a crash between a completion and its
resolution, resolve it; and it executes only once the scanned span reclaims at least
`max(32, 2 x relocations)`: relocation writes are then at most half the reclaimed
positions, amortized, and a prefix of long-lived duties is crossed as soon as enough
history lies behind it rather than rewritten for nothing.

**The ended-lineage veto has an exit.** `endedLineages` records each ended lineage with
the identifier its exchange held. An entry is pruned, under the session lock after the
register read, only when no pending projection on the session object names the lineage (an
AckRoute is installed only from a projection's removal), no resume is in flight (one that
captured the register earlier could still create a projection), and the register subject
`(gen, PI)` no longer names it (non-resurrection makes that absorbing). The prune runs in
every floor unit, so any later ending or resident ledger read drives it; entries do not
keep the floor ticking on their own, so a session with no further traffic keeps at most
the entries it had and goes quiescent. Memory is bounded by the ended lineages whose
register still stood, or that the object still projected, at the last floor run.

**Cost.** A resume, a census, an exclusivity check and a shared release fence read `[Lo,
Hi]`: O(outstanding work plus what has not yet been reclaimed), not O(history). "Not yet
reclaimed" is not small: the floor is a background writer that yields to every
foreground delivery, so during a burst it does not advance and the span grows with the
burst; at rest it retires history down to `mqttFloorSlack` (32). It yields WITHOUT
WAITING (`tryAdmitBackgroundAuthority`): the floor unit runs on the session's shared
custody dispatcher, where a waiting admission would hold every other custody unit —
hints, owed withdrawals, the hold releaser — behind the foreground for the burst's whole
length, so a refused step backs off and is retried by the dispatcher instead. Every
admission reads every duty in the span
(overlapped through the multi-read) and, since the duty carries the identifier, only the
exchanges that could collide. What stays permanent is stated in "Storage this mechanism
accepts".

### Resume restores from the inventory, and ownership is the entitlement's (issue #107 7b)

Tracked in [issue #107](https://github.com/nberlee/mqtt-nats-broker/issues/107).

**One root per question.** Each question a resume answers has exactly one root:

| question | root |
|---|---|
| which ordinary obligations exist, and their custody (charge, identifier) | the generation's **duty inventory**: the ledger's `Lo` and `Hi`, read after the accepted CONNECT's finalize, then every duty entry `Lo..Hi` at its exact address (batched), TERMINAL entries included, then the exchange each exchange duty names (`traverseGenerationInventory`, for the resume and the background reconstruction alike) |
| which identifiers are occupied | the **register enumeration**, still: it is the only superset that covers affine, unreadable, illegal-shape and terminal-not-yet-deleted occupants |
| slot-only (experimental affine) continuation | the PUBREL scan, still; an ordinary PUBREL record authorizes nothing by itself |

A duty entry that is missing, unreadable or undecodable below `Hi` is UNCERTAIN by its own
address (the custody ledger holds a charge and withholds allocation until an individual
re-read decodes it); a re-read that finds a resource duty discharges the custody
uncertainty and concludes nothing about the resource. An absent ledger is an empty
inventory: it is created inside the first allocation's own batch and nothing deletes a
live generation's ledger. With a complete census an ordinary register whose exchange the
inventory did not reach is refused — its identifier reserved, nothing acting on it —
because restoration never manufactures admission; a pure cancellation tombstone is exempt,
being the cancellation fact itself. **Cost:** a resume reads `[Lo, Hi]` — what is
outstanding plus what the floor has not yet retired — not the generation's history
("The inventory floor",
[issue #114](https://github.com/nberlee/mqtt-nats-broker/issues/114)).
`TestResumeReadsFromTheFloor` pins that it reads exactly the span, and
`TestResumeInventoryReadsEveryOrdinal` that a floor at 1 reads every ordinal.

**Ownership is the connection's entitlement, and the register claim decides nothing.** The
property, applied to every ordinary mutation: > A mutation is **owner-dependent** when its
justification requires this connection's right to > decide for the session; it compares
the connection's captured accepted entitlement with the > serving authority INSIDE the
committing authority batch. A mutation justified entirely by > evidence bound to the
existing exchange or action is **owner-independent**: it keeps that > evidence's fences
(identity, phase, token, transmission, sequence) and never requires the > originating
tenure to still serve. An exact sequence or an unsent marker is not, alone, an >
authorization to cancel.

| class | operations |
|---|---|
| owner-dependent | admission and replacement; action acquisition; abandonment of a denied delivery; a withdrawal the connection chose (`opWithdrawUnsent`, under a LICENCE: the deciding connection's entitlement — the zero licence authorizes nothing, and an unlicensed withdrawal never falls back to a destruction); a cancellation tombstone without whole-exchange evidence (`tombstone-register`, `opTombstoneRegister`: the untokened publish occupant with `Cancelled` set, or a create-only tombstone for an allocation whose store is in flight); the disconnect and teardown void, which reaches the register only through those two; a canonical re-bind (`rebind-canonical`, below); the advance that must precede deleting a serving-generation pending fence (`fence-pending-disposal`, [issue #121](https://github.com/nberlee/mqtt-nats-broker/issues/121)) |
| owner-independent | the captured acknowledgement's advance (an old connection's PUBACK completes under its successor's standing authority, bound to exchange, slot, phase arrow and `Acq`); exact-token drains; the evidence-backed PUBREC re-phase; the proven-finished terminal advance and terminal cleanup; reaping a proven cancelled or complete occupant; the ordinary retirement mark (it records a successful-PUBREC suppression) |

Every owner-dependent call carries the licence of the connection WHOSE DECISION it
executes — `c.outboundEntitlement()`, immutable per connection — never a freshly read or
current one. The normal close passes the closing connection's (its `sess.c` is already
cleared by then); the parked close carries it in `mqttDeferredDisconnect.lic`. The
register's `Claim`/`ClaimSeq` stay written and structurally validated (dropping them would
be a schema refusal), and no ordinary ownership, admission, takeover or cancellation
decision reads them; the experimental slot-only class keeps its claim machinery
(chapter P).

**The sole current-binding exception
([issue #121](https://github.com/nberlee/mqtt-nats-broker/issues/121)).** The
licence `runExclusionReclaim` captures
under `sess.mu` from the session's current connection and passes to
`reclaimPendingFenceStep` — and nowhere else — is not a deciding connection's: reclaim
makes a FRESH decision to dispose of a positively identified pending fence; it neither
replays the exclusion installer's cancellation decision nor ends an obligation. For a
serving-generation fence that disposal requires the quiescence proof over this same
session object's generation-matching custody ledger, then a confirmed authority advance
whose predecessor matches the captured connection's accepted generation and tenure; the
predecessor CAS fences a concurrent displacement. The proof covers every held admission of
the fence's nonce whose ladder has not returned, including admissions retained across a
resident rebind and resume reconstruction; an admission's retries keep their original
connection's entitlement, and a nonce is never restarted. The advance excludes attempts
already prepared, the proof excludes further attempts by the represented serving tenure,
and the entitlement compare excludes every other tenure. A missing or displaced
entitlement, a generation-mismatched ledger or a failed proof keeps the fence for retry,
and a captured licence is never refreshed inside the advance; a fence of a generation the
stored authority no longer serves takes the separate no-advance branch. This exception
authorizes no other use of the current binding's licence, and the licence census matches
it by its exact shape.

**The nonce verdict is the third durable representation of a cancellation.** Across
session objects it is arbitrated by the session record CAS (every save carries a record
transaction, and a successor's accept batch rewrites the record). Within ONE object the
verdict map is shared, and a later save marshals it, so a new verdict is staged only
through `stageVoidVerdictLocked`, which requires the deciding licence to be the
object's `boundEnt` — the entitlement of the connection most recently ACCEPTED on it, set
beside the accept loop's `setOutboundEntitlement`, kept across a normal detach, replaced
by the next accept. A refused staging is the caller's no-verdict arm. Replay of an
already-durable verdict (record hydration, a fork merge) is not a decision and does not
pass through it.

**Displacement is observed durably.** The resume reads the client authority right after
the custody reconstruction and again immediately before apply, and refuses the CONNECT
when the serving tenure is not this connection's; apply re-checks the local binding
(`sess.c == c`) under its lock. A read is not a lock: a takeover after the second read
cannot make any owner-dependent write of the walk land, and it displaces this connection,
whose teardown discards what it installed. The walk's pre-apply session mutations are
owner-independent or unwind on refusal; the drain register observations are computed
before apply and installed only by it.

**An ordinary projection that recovery installs is a view over custody.** Invariant: an
ordinary pending projection the resume installs, retains or reactivates exists only while
the custody ledger holds its lineage. Install and release both run under `sess.mu`, so for
any pair one precedes the other. The recovery gate (`ordinaryProjectionHeldLocked`) takes
the VALIDATED register (never a lineage string) and refuses an unheld lineage, whatever
kind the entry it would install has; it gates every recovery install and every
reactivation, the entry's evidence comes from its constructor, and a refusal installs
nothing (the identifier is the ledger's if it is held and nobody's if not; only a
lineage-less occupant — an unreadable record, or an ordinary register the inventory did
not reach — keeps an opaque reservation, which confers nothing). A resident "in-memory
wins" keep needs no check of its own: a same-object resume keeps the held ledger entries,
and every accepted ending removes its lineage's projections under the same lock. **An
undecided inventory is not an ended exchange.** When the resume's inventory could not
decide a lineage's membership — the traversal failed, a duty ordinal was unreadable (which
names no lineage), or that lineage's own exchange is uncertain — a validated,
non-tombstone ordinary register seeds a PROVISIONAL held entry on its identifier before
the gate runs (`recoveryRestoreRefusedLocked`). The register proves its one-batch
admission landed; the holder creates no admission, overrides no complete inventory (one
without the lineage took the unpaired refusal) and authorizes no transmission by itself.
It keeps the delivery and its source mapping, so a redelivery returns the original
identifier rather than admitting a second exchange for one source, and it makes the
lineage an observation target: a live read adopts it without a second charge, an ended
read releases it with its projections. An ending accepted while any resume is in flight
vetoes the seeding (`endedDuringResume`, emptied when the last resume ends), so a resume
that captured the register before its ending never recreates a holder after the release.
`acceptExchangeObservationLocked` is the one place a decoded exchange observation is
applied — census merge, target observation, uncertain re-read — and the ledger there
reports the LINEAGES it released (independently of any charge: an abandoned exchange's
charge went long before its ending); every projection of a released lineage is REMOVED,
with the `cpending` mappings it owns. An accepted ENDED observation releases an existing
holder even from a census. Nothing removes a projection on an absence, on a charge-only
release, or by packet identifier. A durable ending not yet observed here leaves the
lineage held; the capacity and identifier gates request a re-observation pass when they
withhold, and that pass observes it. The LIVE paths that promote an entry to actionable
ordinary work are gated by the entry's kind: see "A pending entry's authority is its
kind".

**A vanished canonical PUBREL is re-materialised.** An ordinary `pubrel_ready` slot whose
named record point-reads absent while its exchange, read afterwards, still stands at
PubRecObserved (a PUBCOMP ends the exchange before any record disposal) is enrolled by the
resume in a continuation (`outbound_pubrel_rematerialize.go`) — for the SLOT, whether the
pass installs its PUBREL entry, finds one resident (a same-object reconnect) or finds the
scan's placeholder (a crash after a candidate was published, before its rebind). The named
record is "present" only at the slot's exact canonical sequence: an identity match elsewhere
is a non-canonical duplicate. The slot is never re-phased
— `pubrel_intended` is no arm a PUBCOMP accepts — so a PUBCOMP completes it at any moment.
Each attempt re-derives everything: eligibility (the PUBREL resource LIVE, ready for use,
carrying this exchange's canonical-pubrel edge, whose discharge needs the exchange's
ending, so the resource cannot be deletion-authorized while a rebind can land; otherwise
withheld, and no consumer is created); a new record published with an empty message ID and
proven by readback; a `rebind-canonical` batch under the recovering connection's
entitlement moving only the slot's canonical sequence; and settlement through the attempt
handle, a rejected rebind disposing of its candidate only after proving the register does
not name it. A ready PUBREL acquisition carries the canonical sequence its delivered
record was validated against and refuses a base that names another, so a callback for the
old record cannot acquire against a re-bound slot; the intended-to-ready direct arrow
still installs its tuple.

### A pending entry's authority is its kind (issue #107 pending-entry structural closure)

Tracked in [issue #107](https://github.com/nberlee/mqtt-nats-broker/issues/107).

**The property.** Every entry has a KIND, and the kind decides what it may do:

- **Hold** (the zero value) occupies an identifier and authorizes nothing. Its sub-state
  is the reservation flags (`regPending`, `regCancelled`, `regForeign`, `markerOpaque`,
  the recovery provenance flags, `terminalReconcile`), which no other kind carries.
- **Ordinary** is an ordinary exchange's projection, and exists only while the custody
  ledger holds its lineage in this generation.
- **Retained** is a retained send's register-backed exchange with no source (before its
  admission lands the allocation is a Hold), and **Affine** a slot-only-class exchange
  (chapter P), classified so neither is mistaken for the others.

Which obligation an entry stands for is its EVIDENCE (`mqttPendingEvidence`: generation,
lineage, exchange nonce), produced by exactly three functions from a fact the caller holds
— a validated register, a landed admission, an acquired action — never from a caller's
string, and otherwise copied only from another entry's evidence in a constructor (a
successor of the same exchange) or from an abandoned-ACK binding (built from its record).
A Hold may carry evidence too: a reservation over a named exchange.

**Construction, promotion and the one writer** (`outbound_pending_kind.go`). Kind and
evidence are assigned only by constructors; a promotion builds a NEW entry and replaces
the old one, so holders of the old pointer (`h.entry`, an intent resolution's placeholder)
fail their identity comparison closed. Both maps are written by one function,
`setPendingLocked`, whose every call states its EXPECTATION at the identifier — empty,
exactly a pointer the caller captured where it decided the replacement was eligible, or
ANY at two recorded sites (the PUBREL callback's commit, which validated the resident
itself under the same lock, and the rollback reinsertions, which put back the exact entry
their caller removed). A mismatch leaves the resident exactly as it was; callers commit
what goes with an entry (its mapping, the
[issue #95](https://github.com/nberlee/mqtt-nats-broker/issues/95) handoff, an
exclusion adoption) only after
it succeeds. For every expectation the writer refuses an Ordinary entry unless custody
holds its obligation (`ordinaryHeldLocked`): the ledger holds its lineage, or — for an
admission whose attempt landed behind a lost response and which the reconciler has not yet
adopted as the exchange — still holds the allocation's OWN admission, provided no ending
of a lineage that admission's attempts carry was accepted (`holdsAdmission`,
`endAdmissionsFor`); such an ending, accepted after the install, is reported released like
a holder's, so the projection the admission licensed goes with it. 7b's recovery gate
still gates every recovered ordinary-class record before its install, whatever kind the
entry has. Install and release both run under `sess.mu`, so either order is safe.

**The release.** An accepted ending takes the DELIVERY-phase entries carrying the released
lineage's evidence — actionable projections, allocations, the landed marker-opaque Hold,
placeholders — and not the TERMINAL-phase ones, whose job is to hold the identifier
through the slot's cleanup, which the ending precedes: a terminal reservation ends
nonce-keyed (`releaseTerminalReservation`, the reconcile continuation), never by lineage.
A delivered Ordinary PUBREL whose PUBCOMP this connection still owes
([issue #91](https://github.com/nberlee/mqtt-nats-broker/issues/91)'s wire debt)
is not removed but CONVERTED to a released delivery (`mqttNewReleasedDelivery`): a Hold
that acts for nothing — no transmission, no resume NAK, no drain — keeping the ACK
subject, the slot binding, the evidence and the ledger charge, so the PUBCOMP handler
(deliberately not kind-controlled) still settles the slot through it and Receive Maximum
reopens at once. Its lifetime is its connection's: once that owner is no longer live by
[issue #91](https://github.com/nberlee/mqtt-nats-broker/issues/91)'s predicate
(the bound connection, or one a two-phase retirement is still
detaching), `retireReleasedDeliveriesLocked` — run at every allocation and at every bind —
retires it, handing a slot cleanup the completion worker still owns to the worker's
terminal reservation and otherwise removing the entry with its mapping; each retirement
replaces exactly the entry it examined, and a PUBCOMP whose captured entry was retired
meanwhile removes nothing. The conversion is made only for a PUBREL possibly emitted on
its owner, and a released delivery whose last owed unit was a prevented attempt is retired
at that attempt's end rather than at its owner's
([issue #118](https://github.com/nberlee/mqtt-nats-broker/issues/118); see the
send-registry rules).

**The action path.** An acquired PUBREL action becomes an entry through
`bindActionToPubRelLocked` (ordinary and affine) or `bindRetainedPubRelLocked`
(retained). The retained binder requires the resident to be that exchange's Retained
entry under the action's nonce and custody to hold its lineage, and maps nothing. The
ordinary and affine binder validates before it mutates anything: the resident
PUBREL entry is absent or carries the action's nonce, the resident PUBLISH entry passes
the [issue #95](https://github.com/nberlee/mqtt-nats-broker/issues/95) handoff's
ownership test, and the action is one the session may act on — an
ordinary action while custody holds its lineage, an affine one (no exchange, no custody)
in this generation. Only then is the entry built from the ACTION's evidence and slot and
committed with its mapping and the handoff. A refusal changes nothing; the drain armed at
admission gives the action back and AckWait re-offers the record. A resident that is this
exchange's terminal reservation (`answeredByPubComp`) is refused too: the exchange was decided
complete after the callback's own check ("A PUBREL exchange decided complete is not admitted
again"). The acquisitions create
no entry; they refresh only the PHASE (sequence, state, acquisition, action fields) of a
resident whose captured slot names the same subject and nonce, which is the freshness
fence a later terminal delete is checked against. The PUBREC route's phase advance
likewise rewrites only an entry carrying its own slot's nonce. At write entry the callback
re-checks that the entry still ACTS for the exchange (Ordinary, Affine or Retained of the
action's nonce).

**Terminal conversions.** A PUBCOMP converts the delivered entry it completes into its
terminal reservation, marked `pubCompAnswered` by its one constructor, in the handler's own
critical section (`pubCompConvertLocked`): the
entry captured after the lock is re-taken, its latest ACK subject returned for
acknowledgement, its exact mapping removed, its evidence and ledger charge kept, no ACK
subject carried; a Retained entry, whose evidence is its slot, converts the same way. The
recovery and
reconcile installer keeps its contract: a fresh reservation into an empty identifier (it
names only the slot nonce and is released nonce-keyed, never by lineage), a replacement of
this exchange's resident that carries no delivery ACK subject, a refusal otherwise.

**Marker-opaque reservations.** The conversion of an allocation whose marker could not be
read classifies first (an affine allocation keeps HEAD's reservation, no custody
condition). An ordinary LANDED conversion requires custody to hold the admission's own
lineage. An ordinary OCCUPANT conversion (a withheld same-delivery replacement) stands
over a lineage the ledger did not hold at allocation (the allocator never hands out an
identifier the ledger holds), and that fact is carried forward by the allocation's FENCE —
generation, connection, ledger and the ledger's `holderEpoch`, which
`ensureExchangeLocked`, the only place a holder is created, advances. An unchanged fence
proves no lineage became a holder in between, so none can have been released; any change
refuses. A refusal is local cleanup of the attempt's own allocation and mapping. The
incomplete identifier space is marked in the same critical section as the reservation, so
a mark cannot land after a resume that already read the pair whole. An occupant
reservation's lifetime is HEAD's: a resume reading the pair whole may replace it; it is
not claimed to end then.

**The enforcement set.** The selectors that grant an action consult the kind:
`beginSendLocked`, the `trackPublish` resident arm, `mqttPendingRedeliverable`, the
resume's PUBREL re-offer, the duplicate-PUBREC NAK, `drainClaimEligibleLocked` (which lets
an ALLOCATION Hold through only to its cancel disposition), the PUBREL write entry,
retained PUBREL admission (exactly Retained — authority never inferred from shape), and
the PUBACK/PUBREC handler's settlement inferred from the resident entry. The
evidence-backed routes — the abandoned-ACK binding, a captured slot's terminal settlement,
the cancelled-reservation and terminal-reservation releases, disposal, recovery release —
act on evidence the client or the store supplies and are not kind-controlled; a Hold is
counted by the scheduling-map term of `receiveMaxOccupancyLocked`, as before.

**Structural closure.** `pending_entry_structure_test.go` type-checks the package against
export data and fails closed on any load or type error, scanning every function body and
every package-level initializer. It refuses a map write outside `setPendingLocked`, a
whole-map assignment other than `make`/`nil`, an expectation that is not a direct
expectation call, ANY outside its recorded sites, kind, evidence or identity fields
written outside a constructor, an evidence literal outside a producer, a field pointer, a
pointer-receiver method on a pending field, an interface conversion, a function-value or
channel escape, and a `reflect`/`unsafe` reach; it records every other field write (by
function, field and class: constructor-internal, detached snapshot or resident), escape
and kind reference, so a new one fails until it is justified. Its engine is self-tested
over a fixture declaring one function per bypass form.

**Not covered, stated.** An UNPROMOTED lineage-less placeholder whose exchange completes
elsewhere stays a Hold (it acts for nothing) until the nonce-keyed terminal release or the
gate-driven pass removes it, as before. Affine behaviour is unchanged (chapter P).
Retained QoS 1/2 is converted by 7c ("Retained delivery through the manifest", below): its
acting kind `Retained` is custody-gated exactly as `Ordinary`, and before its admission
the allocation is a Hold.

### Recovery: a bounded sweep with a two-part cursor

Any broker serving the account may resume a duty. There is no owner election, because an
election is an availability dependency on exactly the state being recovered. A claim on a
duty entry coordinates work and authorizes nothing: an expired claim proves nothing, a
held claim never authorizes deletion, and neither proves completion. Every duty execution
is therefore written to be safe under CONCURRENT execution, because a paused claimant
resuming after its lease expired cannot be excluded — only made rarer.

Generations are enrolled in a sharded directory, PAGED: a header carrying the shard's
high-water and traversal position, plus one entry per root. A root is ENROLLED only when
its shard has a header and its ordinal falls within that high-water — a root record
outside it is a record at an address no traversal reaches. A single record per shard would
grow with the account until the enrolment batch no longer fit, and reading it whole would
multiply the work budget by the number of roots it found.

#### Closure commits with a reachable root

The root is allocated by the CLOSING BATCH: the permanent transition outcome, the
generation
closure, the enrolment's resource and duty members, the SEALED ledger, the directory shard
header
taking the next ordinal, the root at that ordinal, and the authority record last. Every
[issue #107](https://github.com/nberlee/mqtt-nats-broker/issues/107)
class lives in the `$MQTT.inflight.` space of one stream and the closing is one atomic
batch, so all of it commits together or not at all.

A second write after the closure would leave a crash window in which a sealed, enrolled,
CLOSED
generation has no root — which the release gate refuses for ever, and which could only be
repaired
by discovering unrooted closed generations, the enumeration the paged directory exists to
avoid.

The invariant is therefore stated exactly: **closure commits with a reachable root, and
thereafter
recovery ownership stands as that root or as a valid completion certificate.** Not "a
closed
generation always has a root" — retirement removes it.

The closure RECORDS that root's address, and the release gate reads it there. An
enumeration of a
shard's roots can come back short — the server caps a subject listing — and a root it
missed would
read as "no reachable root", making the gate's answer depend on how many subjects the
filter
happened to match. An exact address cannot be short.

The rules are keyed on the CLOSURE rather than on the members a batch happens to carry,
because
the bypasses they exclude are omissions: a closure carrying no ledger member over a
generation
whose ledger stands open, a first enrolment that seals directly and allocates no root, a
closure
whose recorded address names an ordinal nothing writes. A transition that writes a closure
must
seal that generation's inventory and allocate exactly one root for it; a transition that
writes no
closure may carry neither.

What the boundary does NOT establish is that the enrolment is COMPLETE — that every
durable the
retiring session held is named. It cannot: the membership lives in a session record the
accepted
batch has already displaced, and `$MQTT_sess` carries `MaxMsgsPer: 1`, so the
predecessor's body
is evicted by the write that displaces it. Completeness is the closing caller's assertion,
and the
handoff intent carries the targets so they survive that eviction. See "The trusted
producer set".

#### Which durables a closure enrols, and the selector is the DISPOSITION

The shared group durables of the retiring membership are NOT enrolled: they are not
resources of this authority. Their release is the shared closing's: the generation's
acquisition ledger is sealed and every acquisition it lists released against the group
record, before the record goes on the teardown routes and by the recovery executor under
the discarding closure for a clean-start handoff ("A group durable is held by arbitration,
not counted by a scan"; "A discarded generation retires through its recovery owner").

The AFFINE consumer is enrolled by every closure, because every closure discards
([issue #133](https://github.com/nberlee/mqtt-nats-broker/issues/133)): a generation that
continues is not closed, so its affine consumer stays with the incarnation that continues
(the affine generation outlives incarnations, which is why no session-generation fact
could ever authorize deleting one,
[issue #40](https://github.com/nberlee/mqtt-nats-broker/issues/40) course E). The
enrolment rides the closing batch: the teardown claim, or a Clean Start's handoff.

Ownership is therefore per TARGET: exactly one mechanism owns each durable, and which one
is a durable fact rather than a property of whichever code path runs. A closure REQUIRES
the enrolment of a named affine target, and its batch is refused without it.

The affine resource carries the PUBREL durable as a FIELD. Securing the PUBREC proofs
reads the
records that consumer carries, so the readiness work needs its name after every transient
teardown
object is gone. Enrolling it as a resource would have given it provisioning and cleanup
duties
nothing here performs, and a generation carrying one could never certify. A name is data;
nothing
has to finish a field.

The affine target is therefore named WHOLE OR NOT AT ALL: the affine durable, its affine
generation and the PUBREL durable that carries its proofs, or none of them. Every producer
of a retirement's descriptor — the clean start's discarding handoff request and the
session-end teardown claim — projects through `mqttAffineRetireDescriptor`
(`outbound_authority.go`), which drops the PUBREL name when the retiring generation holds
no affine consumer, and `mqttValidateAffineDescriptor` stays strict: a PUBREL durable
named alone is refused. An ordinary QoS 2 session's PUBREL consumer is not an affine
target at all; it is a provisioned resource enrolled when it was created and retired by
the recovery executor from that record. The clean start's TEARDOWN target still carries
the PUBREL durable, because the post-acceptance classification partitions it; only the
retirement's descriptor is projected.

#### The cursor, the cycle and the horizon

The sweep cursor is four fields — where this sweep began, the next ordinal to examine, the
bound
captured when the sweep started, and THIS sweep's accumulator of unresolved ordinals. The
accumulator is kept apart from the restart point and reset when the next sweep begins. A
single
accumulated minimum can only fall: an ordinal unresolved once would hold the cursor
forever and
the generation would never retire.

A sweep completes at `bound + 1`, because the resume position names the NEXT ordinal to
examine.
Retirement then needs all four of: everything below the sweep's start previously
established
terminal and unable to reopen, every ordinal from there through the bound examined, an
empty
accumulator, and a SEALED ledger whose sealed high-water EQUALS the captured bound.

The shard header carries a CYCLE and a HORIZON beside its high-water. A cycle walks
ordinals
`1..Horizon`, where the horizon was the high-water when the cycle began, so an allocation
during
the cycle does not move the wrap: without it a busy shard could advance for ever and never
revisit
ordinal 1. The transition table is total:

| the walker holds | the stored header says | what it writes |
|---|---|---|
| a position in cycle `C` | cycle `C` | `Next = max(stored, local)`, keeping the stored `Hi` and horizon |
| a completed walk of `C` | cycle `C`, its position past the horizon | CAS `C -> C+1`, horizon = `Hi` as re-read, position 1 |
| a completed walk of `C` | cycle `C`, position NOT past the horizon | merge only: a cycle ends when the HEADER's progress reaches the horizon, not when one worker personally visited it |
| anything from `C` | cycle `C+1` or later | discard the local position entirely and adopt what stands |

A walker's own cycle is only ever one it read from a COMMITTED header, so a stored cycle
below it
is unreachable rather than merely unhandled.

#### Bounded work, with capacity reserved for progress

One budget covers the work a pass does, counted in UNITS rather than in raw store
operations: counting invocations bounded nothing, because one classification can read
several records, so a unit is charged where work is DISPATCHED and its price is set by
what that dispatch costs at worst. What a unit is NOT is one round trip. An authorization
spends two units and then calls `opAuthorizeDeletion`, which reads twice and whose
`commitAuthorityTransition` performs further predecessor and resource validation reads
before publishing its batch; a cleanup completion and a provisioning seal likewise carry
nested reads their caller does not itemise. So **`mqttRecoveryOpBudget` is 512 work units,
not 512 store calls**, and the operation count is that figure multiplied by a bounded
per-unit constant. The bound is still a bound — every helper a unit dispatches performs a
fixed, statically known number of reads and at most one batch — but it is work-unit
accounting, and describing it as a store-operation limit would claim a precision the code
does not enforce at the store-call boundary. The readiness walk is exempt from even this,
for the reason stated below. A RESERVE is held back for the progress writes
and is
sized for what they cost under contention: the cursor CAS, its re-read after a lost CAS,
and a
bounded number of such conflicts. A pass begins only with enough budget for one complete
unit.

Three ordinal states are distinguished, because two of them are not "unresolved": examined
and
unresolved enters this sweep's accumulator, below `Resume`; read but DEFERRED does not
advance
`Resume`; not read at all is the same. An OVERSIZED unit — one whose classification and
execution
cannot fit a minimum pass — is examined and unresolved on EVERY sweep that passes it,
atomically
with the advance. Not "recorded once": rolling a sweep RESETS the accumulator, so a
once-recorded
ordinal would be skipped by the next sweep and the root could finish with an empty
accumulator and
certify while that duty was still pending.

Fairness is scheduled rather than assumed. The shard walk RESUMES where it stopped rather
than
restarting at shard 0, which a per-pass budget would otherwise starve; within a shard the
walk
always advances past a root it visited, whatever that visit concluded, so a permanently
withheld
or unreadable root is revisited on the next cycle rather than consuming every pass; and a
per-root
budget stops one large generation spending the whole pass.

**The readiness walk is exempt from the operation budget, and the exemption is the only
way it converges.** The walk it performs — securing an affine generation's PUBREC proofs
and discarding its assignment claims — is account-wide and cannot be filtered: assignment
claims are keyed by GROUP DURABLE, not by client, so there is no subject a narrower scan
could use. Charging that walk per record would not bound it, it would STARVE it. A claim
population stably larger than one pass's budget means the budget expires before the end,
every pass re-reads the same prefix and readiness is never published for any generation,
so the seal never happens and the consumer is never reclaimed. The bound is therefore a
COUNT — ONE attempt per pass, run to completion — and what protects the sweep goroutine is
CANCELLATION rather than accounting.

The cancellation granularity is stated exactly, because the useful contract is narrower
than "every store operation". The shutdown check runs between the enumeration's own reads
and before each record's PROCESSING UNIT begins. A unit already entered runs to its end:
it performs nested reads, up to `mqttQ2AffClaimAttempts` load/CAS rounds, and its
mutations — and on the discard side one reap, which re-reads the claim and may itself
perform another bounded advance and a delete. So cancellation is a stop between units, not
a transactional prohibition on writes the unit in progress has already licensed, and the
elapsed wait is that unit's bounded operations at their own timeouts. That is what the
sweep goroutine needs: shutdown waits for one bounded unit rather than for the whole
account. It is also distinct from the pass's own shutdown, which still performs its
bounded progress bookkeeping. An interrupted walk leaves exactly the durable facts it
already committed; those are repeatable, so the next pass walks from the start and loses
nothing but the work.

**The assignment walk carries a FINITE HORIZON, and that is what makes it terminate
at all.** Bounding how many walks a pass performs bounds nothing if one walk never
returns, and the unbounded form reads from sequence 1 until a read reports no next
message — so concurrent writers arriving ahead of the reader keep it running, and the
one-attempt cap and the pass-end rule are both powerless because neither is reached
again until the helper returns. On the shared maintenance goroutine that is not a slow
pass; it is session expiry and both orphan sweeps stopped with it.

A fixed horizon alone would be WRONG, and the reason is the stream's own shape.
`$MQTT_Q2AFF` is `MaxMsgsPer: 1`, so advancing a claim REWRITES it at a higher sequence,
and `confirmSourceAckAndRecord` advances a claim with no owner scoping at all. A claim of
the generation being discarded can therefore be moved ABOVE a fixed horizon by an
unrelated contender, and a walk that stopped there would report completion having never
seen it — licensing the seal, the consumer's deletion, and a started delivery being
redistributed instead of dying with its session ([MQTT-4.8.2-5]).

So the walk takes an authoritative horizon, walks strictly increasing sequences within
it, and then READS THE END AGAIN. Completion is asserted only when that later read finds
the tail exactly where the segment ended, in the same stream incarnation. Reaching the
horizon does not establish it alone, an initially empty stream included: it leads to the
verification read. "No next message" does not lead there at all — it is INDETERMINATE and
fails the segment, because the pinned server answers a failed store read the same way
([issue #110](https://github.com/nberlee/mqtt-nats-broker/issues/110)), and a
read that asks whether the tail MOVED cannot tell an enumeration that
finished from one that gave up. A tail that moved is followed into a new fixed segment
beginning at the old horizon plus one, for at most **two extensions**; two is a policy
choice rather than a correctness threshold, because what correctness this walk has comes
from the verification read rather than from the number of tries — and that read is not
authoritative today either
([issue #110](https://github.com/nberlee/mqtt-nats-broker/issues/110)), so the
number is not load-bearing in either
direction. Records a next-message read returns from ABOVE the current segment are
neither processed nor
advanced past. Horizon reads are cancellable like any other store operation, and a failed
or unusable read, a horizon that went backwards, a recreated stream, an enumeration error
or exhausted extensions all WITHHOLD readiness rather than assert it.

What that argument reaches for — CONDITIONALLY, see below — is the MONOTONE DISCARD
PREDICATE, not an atomic inventory snapshot. A
rewrite lands at a higher sequence, never behind the cursor, so an owned claim rewritten
during a segment landed at or below the horizon read after it and the next segment visits
it; when the final read shows no movement, every surviving owned claim was either visited
here or carries a discard an earlier visit wrote, because the `SourceAcked` update
preserves `Discarded` and a claim already reaped need not still exist. The conclusion
rests on the closed generation admitting no fresh undiscarded claim — the stable-tail
check supplies no admission fence of its own.

**THAT ADMISSION PREMISE DOES NOT HOLD AT HEAD, and the proof above is therefore
CONDITIONAL.** `beginQ2AffOp` admits a shared QoS 2 move against LOCAL session state, and
the claim it creates is a subject-only CAS that never contends with the generation's
durable closure. A mover admitted before the closure and paused can resume after this
walk's final verification read and install a fresh undiscarded claim — reachable
cross-broker, where a successor closes the generation remotely and the old owner's
in-memory closing flag is never set. So what this section documents is the EXECUTOR: given
an admission closure that accounts for every previously admitted producer, the pass
establishes readiness and completes the cleanup from persisted evidence alone, without an
owner teardown. The missing half is
**[issue #109](https://github.com/nberlee/mqtt-nats-broker/issues/109)** in
`docs/ROADMAP.md`, which lives in **chapter P** because session-affine shared-subscription
QoS 2 is not an alpha release feature and the premise
[issue #109](https://github.com/nberlee/mqtt-nats-broker/issues/109) supplies is consumed
only by this AFFINE half. It is therefore a prerequisite of EXPERIMENTAL affine recovery,
not of [issue #107](https://github.com/nberlee/mqtt-nats-broker/issues/107)'s cutover step
2. Until it lands, this mechanism is a non-shipping checkpoint and not an independently
safe production cleanup transfer.

**A SECOND premise is missing too, and it is independent of the first: the walk has no
authoritative completeness evidence.** The horizon comes from a `STREAM.INFO` whose `State`
and `Cluster.Leader` are sampled INDEPENDENTLY, so an election between the two samples
returns a lagging follower's state carrying the new leader's name; refusing a leaderless
answer does not close that. And the forward reads cannot tell an empty suffix from a FAILED
STORE READ, because the pinned server maps every error from `LoadMsg`, `LoadNextMsg` and
`LoadLastMsg` to `JSNoMessageFoundErr` — so this walk now treats a no-message response as
INDETERMINATE and withholds, which is safe and costs it availability on a sparse or empty
suffix that it can afford only because it does not run in production.

**There is therefore no established repair to name here.** An acknowledged control marker
bounding each segment is not one: a corrupt record is SILENTLY SKIPPED below the API
boundary the marker protocol reasons about, and a later record, the marker included, is
still returned SUCCESSFULLY. The requirement is a read contract in which an unreadable
candidate cannot silently disappear from a successful enumeration while genuine exhaustion
stays distinguishable. **No client-side protocol satisfying that has been ESTABLISHED
under the present constraints**, which is not a claim that none can exist, and this
document does not make the stronger one. Two narrower error-reporting paths exist, a
direct multi-last get and a direct ordinary batch, and neither is an approved enumeration
primitive. See **[issue #110](https://github.com/nberlee/mqtt-nats-broker/issues/110)**,
which carries the evidence and is an upstream data-layer defect tracked in
`docs/known-upstream-issues.md`, filed as nats-server#8632.

What is demonstrated here is therefore execution over the exercised fixture populations,
conditional on BOTH premises — not affine recovery.

The residual is a LATENCY one and it is stated plainly: sustained movement of the
assignment stream postpones readiness indefinitely, and a single write inside every
verification interval is enough — the writers need not outpace the reader. While readiness
is withheld the physical cleanup is delayed and the recovery state is retained; no MQTT
client observes an error for it. The bound is finite for the horizons it captured, given
that store calls terminate, but it is not a population-independent operation or wall-clock
bound: the attempt occupies the shared maintenance goroutine for its whole duration and
may delay that goroutine's other work substantially. Cancellation still waits only for an
entered bounded unit plus the pass's own progress bookkeeping. This applies to the
RECOVERY PASS's charged walk only; the uncharged callers — the owner teardown, resume and
the orphan inventory — keep the behaviour they had, where an incomplete result means
something different. That leaves a known limit: **this does not establish that the
maintenance goroutine as a whole cannot hang**, because its pre-existing orphan scan walks
the same stream unbounded and can still keep recovery from being reached.

**The single attempt is made FAIR by ending the pass with it.** The attempt is spent before
either helper can succeed, so a root whose proof resolution fails permanently would take it
on every pass, and because roots are visited in ordinal order the sibling visited after it
would never get one — a stable starvation rather than an incidental one. The pass therefore
ends after the root that spends the attempt: that root finishes its bounded visit, the
shard's traversal position is advanced past it and PERSISTED, and no further root or shard
is visited. The readiness quantum is the traversal quantum. The shard then resumes at the
sibling, which meets a fresh attempt, and the failing root comes back on the next cycle.
This uses the existing `Next`/`Cycle` state and its existing CAS — no new persisted shape,
no separate fairness record — and costs only root throughput in a pass that attempts
readiness. The cost is honest and pre-existing: this
is the same walk the owner's teardown already performs inline for the same generation, so
the pass takes on no cost the broker was not already paying, only a different actor.

There is **no progress guarantee** to claim. A duty blocked on external evidence stays
unresolved
across arbitrarily many sweeps, and under unrestricted growth of the root population there
is no
latency bound, only eventual visitation. What the mechanism guarantees is bounded work per
pass
and no permanent skip.

#### What a pass may DO, named rather than inferred

The classifier says what a duty owes; it says nothing about whether this actor may do it.
The set
a background pass performs is therefore written down, and everything else is withheld by a
stated
rule:

| verdict | the pass |
|---|---|
| `authorize-deletion` / `cleanup`, for an AFFINE resource | performs it: the physical delete, then the completion and the duty's resolution in ONE batch |
| `may-resolve` | continues the entry to terminal |
| the readiness work and the provisioning SEAL of an affine resource | performs both. The seal is one unit under the budget; the readiness WALK is bounded by a count instead, for the reason given under Bounded work above |
| `authorize-deletion` / `cleanup`, any other kind | WITHHELD. `source`, `pubrel` and `payload` are deleted by paths not converted here; a shared group durable is not a resource of this authority (its deletion is the group record's, "A group durable is held by arbitration, not counted by a scan") |
| `deliver`, `release` | WITHHELD: both need an action acquired under a SERVING authority, which the pass holds none of |
| `drain` | WITHHELD by rule. Acquisition fences delivery and release; it does not by itself prove a background drain impossible |
| `provision` | WITHHELD: the materialization half is not built |

A retired generation's disposal runs under the CLOSED authority the client still carries:
`dispose-resource` is permitted under any authority state and may name an EARLIER
generation,
which is the whole reason that kind exists. Nothing deletes the authority record; an
ABSENT one
WITHHOLDS every duty rather than licensing anything.

The cleanup outcome is derived from the delete call's own result — `removed` when it
succeeded,
`gone` when it reported not-found — and an AMBIGUOUS delete records nothing at all. The
next pass
re-acts, which is safe here because the affine durable's name carries the affine
generation: a
late or duplicated delete names a consumer no live session can hold, since a fresh session
mints a
new affine generation and a new name. That property is what makes the affine transfer
separable
from the shared one.

#### The affine cleanup's prerequisites, and who performs them

Deleting the affine consumer destroys the records that carry the only evidence a client
answered
PUBREC. So the consumer's cleanup is not authorizable until two acts are done — the proofs
are
secured into their assignments, and the assignments' discard disposition is established —
and the
mechanism that says so is the PROVISIONING AXIS, which already states exactly this: a
resource
whose provisioning is unsealed may not have its deletion authorized, because a delayed
create may
still land under its name.

The affine resource is therefore enrolled PENDING, and the seal is gated on a READINESS
record: a
create-only assertion naming the client, the account recovery epoch, the generation, the
affine
generation and the durable. The write boundary admits `PENDING -> SEALED` for an affine
resource
only against one that matches exactly.

**Readiness is a TRUSTED ASSERTION, not a fence**, and both halves of that matter. The
boundary
establishes WHOM the assertion is about and that a seal cannot be written without one; it
cannot
establish that the acts ran, because matching identifiers are not evidence of work. A
premature
record written by a producer that skipped them would satisfy the rule. It also does not
prevent a
delayed JetStream create: a creator that read the record as absent and then paused can
still land
its create afterwards, because a read cannot invalidate a request already in flight.

Two producers may write it — the teardown, which is the fast path, and the RECOVERY PASS,
which is
the finisher for the window where no teardown ever runs. A discarding finalization
replaces the
predecessor's metadata, so no marked record anchors a teardown for it, and "the
successor's
acceptance will do it" names a live caller rather than a restartable one. Both write the
same
create-only record, so whichever arrives second reads it as done; a conflicting one is an
error,
because one generation has one affine consumer.

#### Retirement: the certificate, then the root

A generation whose four conditions hold is retired by writing its completion certificate
FIRST and
deleting its root second. The certificate is what satisfies the release gate after the
root is
gone, so writing it first is the fence: a crash between the two leaves both, which
converges — the
next pass re-derives retirement, validates the standing certificate and deletes the root
again.
The other order would leave a generation with neither.

An ABSENT read after a timeout is not proof the certificate never landed: the original
publication
may still commit, so absence means retry the IDENTICAL certificate, and only a present,
validated,
matching one settles success. A standing certificate is validated rather than overwritten;
a
conflicting bound is an error, because one sealed inventory has one bound.

A HOLE at an ordinal within the high-water is an empty traversal slot and never evidence
that a
generation retired — `Hi` never decreases, so a retired root leaves its ordinal behind,
and the
certificate is the only claim.

#### The trusted producer set

Three assertions in this mechanism are trusted rather than enforced, and they are listed
together
so the three stay distinct and none drifts into being described as proof:

| assertion | producers | what the boundary enforces |
|---|---|---|
| a cleanup OUTCOME | the duty executor's two composers, which derive it from the delete call's own result | the value is legal, the resource stands DELETE_AUTHORIZED, the member is a legal step at its CAS expectation, the batch carries the TERMINAL cleanup duty naming that resource in that resource's own generation (`mqttRequireCleanupDutyEnding`: a cleanup completes only together with its duty), and the duty's ending is judged against the state the batch RESULTS IN. NOT the physical fact |
| affine READINESS | the teardown routes and the recovery pass | the record decodes, every member is present and non-null, and it names exactly this client, epoch, generation, affine generation and durable. NOT that the acts ran |
| target-set COMPLETENESS | the closing caller, carrying the targets in the handoff intent | every member is attributed, decodes and carries its duty; shapes match; nothing outside the declared set. NOT that the set is the whole set |

An arbitrary batch cannot forge STATE-MACHINE SUPPORT — an unrelated or invalid member, a
wrong
CAS expectation, a duty ending no member and no record supports. A batch that IS
structurally
legal can still assert a physical result that did not happen. That is a trust boundary,
not a
proof, and it is named rather than implied.

### Retained replay material is immutable and separately identified

Retained QoS 1/2 has no register bypass. A retained send never builds its frames from the
LIVE retained slot: the material an obligation replays is the material the client was
promised, not whatever that slot happens to hold later.

Material becomes a **manifest** plus create-only **chunks**, under a payload identity
minted per materialization and never shared with the retained topic slot. The manifest
carries the MQTT 5 properties, the absolute expiry deadline and the authenticated No Local
origin marker as well as the topic and QoS — material without them replays a DIFFERENT
message once the slot has changed, losing a Response Topic or a Correlation Data and
outliving the Message Expiry Interval its publisher set. The deadline is stored absolute
rather than as an interval, because an interval would restart at every materialization.

The manifest also names the resource incarnation that OWNS its cleanup, and that owner
must already exist or be created by the same batch. Naming an owner does not reserve
one: material whose owner never existed is material the duty sweep never discovers,
because discovery runs through the owner's predeclared entries. The naming runs BOTH
WAYS: the owner must be a payload resource whose own name is this materialization's
payload token, and it must not be SEALED. Material landing after a seal is material the
seal already said would not exist, and the agreement in both directions is what makes
the seal answerable at all — a resource whose name did not address its manifest could
be sealed while material stood under it, because the boundary would be reading an
address nothing occupies. The chunk fence is an atomic
manifest CAS together with the chunk creation in ONE batch: reading the manifest and then
publishing a chunk leaves a window in which the manifest is sealed or closed, and the
chunk lands against a payload already declared whole or already being deleted.

The manifest's written count rises by exactly the chunks its batch carries, so it is a
durable trace rather than an assertion, and READY requires every chunk to have landed
through the fence.

**Material is written by a kind of its own.** `materialize-payload` carries manifests and
chunks and nothing else, and is governed like provisioning: NEW WORK under a SERVING
authority. The RESERVATION is the one exception, and it is provisioning's: the batch that
provisions a copy's owner resource also creates its manifest, empty and PROVISIONING,
because an owner and the material it owns are created together or not at all. Every chunk
and the seal after it are `materialize-payload`'s. Disposal cannot either: disposal is
permitted under a CLOSED authority because cleanup must outlive closure, and writing bytes
must not. Material landing in a closed generation is material nothing may admit against
and nothing will finish.

**The SEAL verifies the material, inside the transaction.** `Written == Chunks` proves
every chunk landed through the fence; it proves nothing about the bytes, and READY is what
an ADMISSION relies on. So reaching READY reads the payload's chunks and checks them
against the manifest being sealed: the length and the digest, over the material as the CAS
fences it. There is no evidence RECORD, because a record that says "I verified" is a claim
rather than a verification.

The cost is proportional and it is paid once: an ADMISSION reads the manifest and nothing
else, while a SEAL happens once per materialization, immediately after the material was
written chunk by chunk. Replay verifies again before emitting a byte, because material can
rot after it was sealed.

**Only the kinds that are ABOUT their members may carry any.** Six transition kinds
provision, materialize, dispose, admit or advance, and their members are their purpose.
The rest install, freeze, cancel or close OWNERSHIP, and carry nothing: a closure that
could carry an inventory allocation would take an ordinal in the generation it is
ending, in an inventory about to be sealed shut behind it, and no rule about allocation
asks which kind is taking the ordinal. The set is closed and stated once, so a kind
added later is refused by default rather than inheriting the permission by being
forgotten.

**The enrolment rides in the transition that CLOSES the generation, and that is the one
permission a closing kind has over members.** The enrolment must outlive the session
record, because the record is what names the durables and the metadata release is what
deletes it; what outlives it is a cleanup duty, a duty needs an ordinal, and only the
ledger allocates one — which the seal forbids after. Closure is the last act able to
take one, so the enrolment rides in the batch that closes or it cannot exist at all.
That batch SEALS as it allocates, in one act, which is what makes the enrolment's
completeness a fact rather than a snapshot: after it no further ordinal can be taken.
The permission is narrow in every direction. The generation is the one the CLOSURE names
— not the transition's own, since a discarding finalization installs its successor
while closing its predecessor — and the cross-generation exception is reachable only by
a transition that actually writes that closure. The resource must be the affine
consumer. Every duty the batch allocates must name a resource the same batch enrolled,
which is the reverse of the coverage rule and closes the same hole from the other side.
Anything else is refused: an exchange would admit work into a generation that is ending,
a source consumer would provision under an authority about to stop serving, and a
continuation would advance an entry whose sweep may already have passed it.

**The closing batch carries the SEALED ledger, and the boundary requires it.** The
enrolment's claim to completeness is that the act which allocates is the act which
seals, so no further ordinal can be taken afterwards. Checking only the ledger member's
generation would leave that to whoever composed the batch: an otherwise valid enrolment
beside a ledger body still OPEN closes the generation with its inventory unsealed, and a
later disposal — which may legitimately name an earlier generation — then allocates into
an inventory the closure was supposed to have shut. What the release gate reads off that
generation would be a snapshot again.

**An allocation never starts TERMINAL, and a closed generation takes no further
ordinal.** The first is the write boundary's own rule and not the composer's: the thing
a duty is predeclared for is created by the same batch, so it cannot already have ended,
and an entry that arrives terminal is one the bounded sweep advances past forever while
the obligation is still owed — the same defect as asserting an ending later, reached by
allocating it instead. The rule that requires an ending to be EARNED cannot catch it,
because that one runs only where a duty is being continued. The second closes the case
the seal cannot: a seal speaks only for a generation that HAS a ledger, and one closed
before it ever allocated anything has none, so the allocation path reads the closure and
refuses — and refuses equally when that read fails, because what licenses an allocation
is the ABSENCE of a closure and a failed read establishes no absence. Once the
generation's retirement purges the closure, the write boundary's generation rules refuse
the allocation instead: the generation is neither current nor outstanding at `open`.

**A shared group durable is not a resource of the authority at all.** A group durable is
held by acquisitions counted in its GROUP record in `$MQTT.shared.`, its name carries a
physical incarnation no successor reuses, and its deletion is authorized by the release of
the group's last acquisition ("A group durable is held by arbitration, not counted by a
scan"). The teardown seals the generation's acquisition ledger, releases what it lists and
gates the record's release on the empty seal, before the authority's own metadata-release
gate is consulted, so the two gates ask different questions of different records and
neither rides on the other's vacuous arm.

**The enrolment makes a duty DISCOVERABLE; it does not by itself make the release
PERMITTED.** The metadata-release gate asks two different questions — what this generation
holds, and who will come back for it — and the enrolment answers only the first. The
second is answered by a reachable recovery root or a completion certificate, and neither
is a thing a transition can carry: root and shard are deliberately not obligation classes,
because a sweep cursor authorizes nothing and belongs to no authority's batch, and a
certificate is written by the sweep that COMPLETES rather than by the act that enrols. So
a generation may be fully enrolled and still be refused release on durable recovery
ownership, which is the fail-closed direction and the honest answer while no broker can be
shown to be coming back for the duty. Shared group durables are outside this: they are
released by the shared closing above, never enrolled.

**A RESERVATION IS AN ACT OF MATERIALIZING, so only a materializing kind performs one.**
The chunk rule — material is written under a serving authority, and the kind is what
says so — applies equally to the act that brings a payload into existence. A disposal
legitimately carries manifests, because closing one precedes deleting its material and
cleanup must outlive closure; it never CREATES one. Without that rule a disposal could
reserve material in the same batch that sealed its owner's provisioning, and each half
of the seal, reading the other's record from the store, would have seen nothing to
refuse.

**A payload resource's provisioning seal is ANSWERABLE, so it is answered.** A seal says
nothing can materialize this resource any more, and a deletion authorization rests on
it. For a consumer that fact settles in the JetStream API and the caller is the only one
who can state it. For replay material it does not: the manifest is in this stream, at
the address the resource names, so a seal taken while it is still PROVISIONING is a
claim the store refutes. Left unchecked it authorizes deleting a name that is not free,
and the material is then refused removal forever, because removal requires a manifest
that reached CLOSED. The read is by identity: a record standing at that address under
ANOTHER materialization is refused rather than interpreted, because reading another
materialization's record as this one's is the class this protocol keeps closing. And it
reads the STORED material, never the material the sealing batch is itself writing: a
seal rests on a cessation that is ALREADY ESTABLISHED, and one act that closed the
manifest and sealed the resource would be consuming its own closure as the seal's
evidence. The recovery order is therefore CLOSE THE MANIFEST, THEN SEAL THE RESOURCE,
which is always available: a manifest may go from provisioning to closed, so a
materialization that crashed mid-write strands nothing.

**Cleanup seals before it deletes.** A delayed chunk writer arriving afterwards finds a CLOSED
manifest and its batch fails, so it cannot recreate material already removed. Closing is terminal.

**Removal requires two facts and announces itself first.** Deleting material needs the
EXACT cleanup owner's deletion authorization AND the manifest's closure — they answer
different questions, and neither implies the other. Without the authorization a deleter
destroys material an obligation still needs; without the closure a delayed writer
resurrects material after an apparently completed cleanup.

Reading a chunk therefore comes in two named forms. One requires the materialization the
record must belong to and refuses a blank identity; the other reads WHATEVER stands at
an address, for the two cleanup callers whose question is exactly that — a re-delete of
an announced interval and a confirmation establishing that its own chunks are gone, both
of which may legitimately meet a later materialization's record. A single reader taking
an empty token to mean "do not check" would make the permissive read an accident of a
blank argument rather than a deliberate call.

Every chunk records the MATERIALIZATION it belongs to, because a subject can be reused
and a record cannot be un-deleted. Without it a paused cleanup resuming after a
replacement materialization reserved the same payload token would delete the newcomer's
material by subject. Each delete loads the record anyway, to learn its sequence, so
identifying it costs nothing.

A JetStream delete cannot ride in the atomic batch, so a removal is TWO counts and three
acts. The manifest's ANNOUNCED count rises first, in bounded intervals; the chunks that
interval covers are then deleted; only then does the CONFIRMED count rise to meet it. A
resumed cleanup re-deletes everything announced and not confirmed — deleting an absent
chunk is the one operation that is safe to repeat — and only then confirms.

A CONFIRMATION IS EVIDENCE, not arithmetic: accepting one reads the interval and refuses
while a chunk of this materialization still stands, because two counters agreeing say
nothing about whether anything was deleted.

The manifest goes LAST and goes by its exact SEQUENCE. While it stands an interrupted
cleanup can be resumed from it; and deleting whatever currently occupies the address would
let a paused worker destroy a LATER materialization's record, one with a live cleanup owner
and obligations already admitted against it.

### Two tagged unions, because a fabricated value is believed

An ordinary delivery has a source consumer and a sequence; a retained send has neither.
Satisfying one shape for both means FABRICATING a durable and a sequence, and those values
then flow into every reader that believes it is looking at a delivery — a
source-completion classifier asks the consumer about a sequence that was never delivered.

A missing value refuses; a fabricated one is believed. So the source is a union whose
retained arm FORBIDS the delivery coordinates rather than leaving them empty by
convention. The ordinary arm carries the source consumer's INCARNATION as well as its
stream, durable and sequence, because a consumer NAME can be recreated: coordinates alone
cannot distinguish the source an obligation was delivered from and a successor occupying
the same address. The canonical PUBREL reference is a union for the same reason: an
ordinary exchange's release lives on a consumer at a sequence, a retained one at an
exchange-specific subject — different KINDS, not different values — and the in-flight arm
carries an IDENTITY beside the subject, because a subject locates an address and a record
read back from a rewritten subject is a different record.

### The ownership protocol's deadline

[issue #55](https://github.com/nberlee/mqtt-nats-broker/issues/55)'s deadline does not
cover this. `mqttAdmitConnectLocked` STOPS that timer before authorization and ownership
processing, so without a budget of its own a CONNECT could sit in the ownership protocol
indefinitely while the client waited for a CONNACK.

The ownership budget is anchored at exactly that stop. It is ONE absolute budget, never
reset by a retry, and the remaining amount is derived from the anchor rather than
decremented as steps report back — a decremented counter measures work that came back, and
the client is waiting on the wall clock, so a step that hangs must still spend it. Steps
are gated before they begin, and under
[issue #107](https://github.com/nberlee/mqtt-nats-broker/issues/107) the budget also caps
every REQUEST the protocol makes: its deadline (anchor plus total) is carried by the
JetStream assistant VIEW the protocol runs on (`mqttJSA.withDeadline`,
`outbound_connect_deadline.go`), so the acceptance batch, the bind and every resolution
and re-attempt nested in them wait at most until that instant. One instant, not a
duration per call: N requests
each handed "the remaining budget" would spend N times it. A request after the deadline is
refused before it is queued (certain: nothing was sent); a reply wait the deadline cuts
off is ambiguous exactly as a per-request timeout was, and is resolved from durable state
like one. What the deadline does NOT cut off, and the budget only spends: the restore, the
uncertain-record resolution and the incarnation retirement, which keep their own bounds
(the per-request timeout, the re-drive cycle admission, the drain ceiling).

Expiry refuses the CONNECT before CONNACK, and what it leaves is decided by the batches
themselves, never by the error: an acceptance that never landed left nothing; one that
landed and was not bound stays PENDING, and is abandoned by the lifecycle sweep or
superseded by the next acceptance (see "An acceptance is one batch"); an unresolved send
is one of those two, and the authority's nonce says which. No disposition deletes an
arbitration record, so an expired attempt leaves the client servable by the next
acceptance — which is **not** a promise that the next acceptance succeeds.

### A refused acceptance never activates (issue #107 8a)

Every refusal that wrote no success CONNACK certifies its connection closed through the
external protocol — seal the gate, close the transport outside the writer lock, cross the
writer barrier, record the certificate — after whatever failure CONNACK it wrote. An
acceptance that landed but never bound can never serve: its bind is the only way out of
PENDING, and an abandonment or a later acceptance that wins the authority CAS makes that
bind lose. A failure after the success CONNACK is left to its caller, which owes the
client a v5 DISCONNECT with the reason, and is certified by `closeConnection`, which
certifies every teardown instead of closing the transport bare. A connection that
attempted an acquisition also persists its certificate ("A closure certificate outlives
its process"). A pending-discard finisher that finds its object evicted (a foreign record
resolved before any join ran) resolves the drained tracker itself, since that object will
never reach `destroy`.

### Retained delivery through the manifest (issue #107 7c)

Tracked in [issue #107](https://github.com/nberlee/mqtt-nats-broker/issues/107).

A retained QoS 1/2 delivery is an exchange like any other: a register, an exchange, an
action, an acknowledgement advance, a terminal cleanup. What it has that an ordinary one
does not is its MATERIAL — a per-subscriber copy in a manifest and chunks — in place of a
source delivery, so the register is a union: the retained arm (`payload`, `digest`) or the
source arm (`dur`, `seq`), never both. Every ordinary-source sink (the source cache,
source state, completion, terminal settlement, restoration matching, the drain
recomputation, the terminal-source owner) refuses anything that names no ordinary source
at its entry and counts the refusal (`outbound_retained_sink_guard.go`); the dispatch
routes every retained register away first, and the behavioural tests assert the count
stays zero. "Names no ordinary source" is judged by the coordinates as well as the shape:
a record synthesized from a retained slot's empty `(dur, seq)` carries no payload or
digest, and a shape-only test would pass it to a consumer lookup on an empty name, which a
server with permissions never answers.

**Snapshot under the SUBSCRIBE locks, execution after SUBACK.** The SUBSCRIBE takes its
snapshot where it always did and allocates each QoS 1/2 item an identifier as a Hold (it
acts for nothing). The items are staged on the subscription's replay object, whose GATE
holds the raw QoS 0 subscription's live deliveries until the replay is done, so a live QoS
0 message never overtakes a retained frame of that subscription (QoS 1/2 live deliveries
ride the durable consumer and are not gated, `docs/CONFORMANCE.md`). After the SUBACK the
staged items are transferred to the session's REPLAY worker, off the read loop. A same-sid
replacement INHERITS the object — nothing departs — and adds its own snapshot behind the
inherited items; an UNSUBSCRIBE, its connection's close or a takeover DEPARTS it, which
also drops any live QoS 0 delivery parked on its gate rather than leaving it parked until
the worker retires the object.

**Materialization, admission, transmission.** For each item the worker reserves the copy
(the provisioning batch creates the owner resource and the manifest, bound to the
producing tenure), writes its chunk batches through the manifest's fence, seals it READY
(the boundary re-reads and verifies the chunks), and ADMITS it in one batch: the exchange,
the retained register and its unsent marker, the owner's `retained-material` edge, the
exchange's duty, and the manifest's `admitted` — so an admission and a close arbitrate on
the manifest's sequence. An admission whose create-only register meets an occupied subject
re-allocates the identifier under the session lock, only once every earlier attempt is
proven never landed. The send section then judges the frame BEFORE
acquiring: the subscribe deny over the copy's topic, then the Maximum Packet Size on the
frame as built. An acquisition under this connection's tenure would make the delivery this
connection's quota, which no abandonment may then release. The first send writes the
snapshot's bytes already in memory; no acquired action ever reads material. A copy that
cannot be acquired has no source redelivery to retry it, so the worker re-attempts while
the connection serves and closes the connection after the budget (the reconnect's resume
replays it).

**One exit door.** Every retained obligation this connection created,
observed or possibly landed — a PUBLISH, a PUBREL, a withdrawal, a PUBREL installation, a
copy's material — stays OWNED, its allocation's identity kept, until its own durable
settlement is confirmed, the session serves another connection (whose resume restores it
from the records), or its connection is effectively closed with the records intact. A path
that can show none of the three hands the obligation to the continuation worker
(`oweRetained`, keyed by the allocation's identifier and nonce), whose only exits are
those three: it re-attempts with capped backoff and, exhausted, requests the connection's
close and keeps the obligation until the close has taken effect. A refusal, a missing
local entry, an unreadable record, an indeterminate verdict or an exhausted retry is none
of the three, so none of them ends an obligation; a write the connection refused while it
stays open wrote nothing. An abandonment decision past the same budget closes its
connection and is still stepped. A materialization step whose attempt stays unresolved
past the bound may have landed a copy: the copy is the reclaimer's and the connection is
closed, so the next CONNECT's discovery finds it. ONE named exception: the
POSITIVE-STORE-ANSWER RECOVERY QUARANTINE. A resume may be accepted with a retained
exchange unowned only when answered reads, after the consistency re-reads, establish a
specifically enumerated unusable or contradictory persisted condition — its exchange
absent or naming another identifier, a phase the register contradicts, its copy absent,
contradicting or not verifying, its marker another allocation's, its canonical PUBREL
absent or mismatched, its abandonment fact contradicted — recorded with its reason against
that exact register and allocation; or when the register's own persisted shape is one this
broker refuses (the walk's unreadable-register reservation). The identifier stays
reserved, and the quarantine authorizes no replay, completion, abandonment or cleanup.
Every surviving continuation stands down for it — an owed obligation, an abandonment
decision, and a PUBREL installation, which is also fenced on the serving connection so a
previous connection's intent resolver never installs over a resume — and on a same-object
resume a resident retained entry over a register of a refused shape is demoted. An
unanswered read, an exhausted reclassification, an incomplete walk or a refused
installation is never the exception: each refuses the resume before CONNACK.

**Acknowledgements.** A PUBACK advances the exchange to Terminal and the register to
`publish_terminal` with no source settlement, and wakes the copy's reclamation. It
installs no terminal-source owner — the acknowledgement handler installs one only for a
slot that names a source (`namesSource`), here and for a late acknowledgement of a
retained abandonment — so the identifier's terminal hold is released by the terminal
attempt itself. An owner installed for a retained slot could never settle: its attempts
would ask the consumer lookup on an empty name, each holding foreground authority for the
full API timeout, starving this session's retained replay worker and holding the
identifier for the session's life. A successful PUBREC is ONE advance: the exchange to
PubRecObserved, the register `publish -> pubrel_ready` carrying `rel_subj`/`rel_id`, the
create-only CANONICAL PUBREL (`ob.rel.<idHash>.<gen>.<nonce>`, class `rel`) on
`$MQTT.inflight.`, and the manifest at its read sequence, unchanged and READY — so a copy
cleanup has closed forbids a late `rel`. The PUBREL is acquired on the register and
written directly; nothing is stored on `$MQTT_out`. A duplicate PUBREC acquires a new
PUBREL action and re-emits it; a PUBREL that could not be acquired is the continuation
worker's to re-attempt. PUBCOMP terminalizes as an ordinary exchange does, and the
terminal finalization removes `rel`. A PUBREC with a failure code rejects the exchange.
The advance stays tenure-agnostic — a client's answer crosses tenures — but its boundary
admits a retained slot's arrow only when the standing register and the exchange's
predecessor, read whole at the member's expected sequence, agree by the same consistency
definition (a PUBREC validates the predecessor without the canonical it creates; a PUBCOMP
requires the standing canonical), so an advance already in flight cannot carry a
contradiction a resume quarantines.

**An unservable replay is withdrawn or abandoned, by what the marker proves.** Proven
unsent (the allocation's marker stands): withdrawn, WithdrawnUnsent, through the RETAINED
door (`outbound_retained_withdraw.go`), which is also the departure's. It captures the
allocation and EXCLUDES its identifier before the first attempt — the custody observer
removes the entry the moment the landed withdrawal ends the exchange — then withdraws
before it deletes the register, re-reading the register on every attempt so a retry
consumes OUR cancellation tombstone at its own sequence. The obligation is the register,
not the entry: a refused delete is owned by the continuation worker, and the exclusion is
lifted only by a subject-confirmed release. The ordinary proven-unsent door, which
untracks first and ignores the delete's outcome because a source redelivery repairs it,
is never used for a retained exchange. Possibly sent: ABANDONED, through the retained
arm of the abandonment fact — `{reason, tenure, alloc, acq, payload}`, reasons `acl-deny`
and `packet-too-large`, no source coordinate, no source settled; the charge goes, the
identifier stays until a valid completion or the generation's discard. An indeterminate
deny verdict decides nothing and is OWED: the PUBLISH is judged again by the continuation
worker, and a verdict still indeterminate after the budget closes the connection. A late
PUBREC on an abandoned retained exchange takes the
material-free ABANDONED arrow: the same `rel`-creating advance without the manifest
member, fenced instead by the generation's closure — a boundary read of it, itself fenced
by the authority CAS, since a Discard rewrites the authority. The
abandonment is the CONTINUATION worker's until it stands in memory: an unresolved attempt
is settled before anything is re-submitted, the durable abandonment is applied only once
it reads back, and a decision whose captured entitlement no longer serves is passed on.

**Reclamation is material-only, and one protocol.** `reclaimRetainedPayloadStep` performs
one bounded step and is re-entrant from any landed predecessor: close the manifest,
release the edge, seal the owner's provisioning (the seal requires the manifest CLOSED),
authorize deletion, purge the chunks and the manifest, then record CleanupComplete and
resolve both duties. The close's boundary arm decides eligibility, never an earlier read:
an admitted copy closes only when its exchange ended, carries the retained abandonment
fact, or its generation was discarded — the first two only when the allocation's own
register agrees with the exchange by the ONE consistency definition recovery restores
pairs with (`retainedPairVerdict`: identity and identifier, the legal pairs of register
state and exchange phase, the abandonment fact, the canonical PUBREL), read in the same
batch. The register is located by the copy's ADMISSION ADDRESS (`admitted_pi`, written
with `admitted` by the admission batch, bound there to the exchange, the register and its
subject, and immutable), and the exchange's PI must equal it before an absent register —
legitimate only for an ended exchange, whose cleanup deletes it — or another allocation's
occupant counts; a register present in a shape this broker refuses agrees with nothing, so
a contradiction a resume quarantines never authorizes a close; an
unadmitted one under a successor serving tenure, a standing closure, or the producer's own
entitlement — "not serving" and an unreadable authority refuse (`retainedCloseArm`). No
drain proof is needed: no acquired action reads material. The exchange's own records — the
register and `rel` — are not this protocol's; they go with the exchange, and on a
discarded generation the recovery executor's discard census deletes them (7d). The
reclaimer is a worker of its own, woken
by every retained PUBACK, PUBCOMP, withdrawal and abandonment. It drops a copy only on a
POSITIVE answer: after the bound, a copy whose close boundary says its exchange may still
need it (`errMQTTRetainedMaterialNeeded`), whose exchange's ending is the wake that brings
it back — every wake restarts the count, so an answer older than the copy's last wake
never reaches the bound; a step that failed on the store keeps the copy while this session
object is resident, and a payload wake whose manifest cannot be read is read again rather
than dropped. The recovery executor dispatches a payload's duties to the same step BEFORE
classification; and CONNECT's inventory traversal collects the payloads its resource
duties name (and an uncertain duty's later resolution enrols its payload) so a copy whose
producer died is reclaimed at the next CONNECT or closure.

**Recovery replays from verified bytes.** The resume dispatches a retained register before
every ordinary-source route, reads the exchange FRESH with its sequence (the census
decides membership only), and for a PUBLISH reads and verifies the copy's chunks before
any acquisition, holding the bytes on the restored entry; `pubrel_ready` restores the
PUBREL from `rel`; `delivery_abandoned` restores the ACK-only identity with no material
read, seeding custody provisionally when the inventory could not decide the exchange (as
every restored entry does), so a late PUBREC's PUBREL entry is not refused for want of the
lineage; OUR cancellation tombstone over an ended exchange — a withdrawal whose delete did
not land — is consumed like a terminal register. Terminal cleanup the resume continues is
retried while the session object serves the generation. A material failure is reclassified
before it withholds: if the register or the exchange moved the pass re-runs and dispatches
on the fresh phase, and if both are unchanged the exchange is withheld, deterministically.
Withholding is reserved for a POSITIVE answer (an absent or contradicting record, material
that does not verify): a read the store did not answer — the exchange, the manifest, a
chunk, the marker or `rel` — refuses the resume before CONNACK instead, since a withheld
exchange has no owner and its client would be owed its PUBLISH or PUBREL; the reconnect
classifies again with the records intact. So does a consistency re-read that goes
unanswered (it is not a move). And EVERY success of the walk that installed nothing is
checked, not each exit that produces one: the conservative successes — the identifier
space withheld after an enumeration, a batch, a marker or a PUBREL scan failed, or an
exhausted reclassification — apply nothing, which is sound for a source-backed delivery
its consumer re-offers and would leave a retained exchange owned by nothing. Such a
success is refused unless the inventory rules a retained exchange out: a complete, certain
census, no live exchange carrying the retained abandonment fact, and no retained copy
still standing among the resources it names (`retainedObligationsUnexcluded`). A copy that
VERIFIES is not a fresh phase either: an answer on another broker after the pass's reads
(a PUBREC) leaves the copy intact, so the pair is re-read once more after verification and
a moved pair re-runs the pass. The pass re-checks the entitlement before its exhaustion
fallback, for both arms.

**Foreground priority over the background authority writers.** Every outbound authority
transition of a client CASes its one authority record, so this broker's own writers
serialize on it, and the background writers produce bursts of such writes: the retained
workers (replay, continuation, reclaimer) right after a SUBSCRIBE and after every retained
acknowledgement, and the account's recovery of a previous generation after every close
whose retirement it performs. A foreground operation (the SUBSCRIBE's name claims, the
PUBREC, PUBACK and PUBCOMP advances, the ordinary and shared delivery admission
ladder, [issue #114](https://github.com/nberlee/mqtt-nats-broker/issues/114), and the
CONNECT's acceptance and its bind, which a generation's retirement would otherwise outrun
on every attempt, and the connection's own teardown claim,
[issue #133](https://github.com/nberlee/mqtt-nats-broker/issues/133)) ANNOUNCES
itself before its first relevant read and stays announced across every attempt; every
background authority-transition ATTEMPT is admitted on its own and is granted only while
nothing is announced (`outbound_foreground_priority.go`).

The handshake is the CLIENT's, not a session object's. The authority record is per client
identifier, and a clean-session reuse builds a fresh session object while the previous
object's workers and the previous generation's recovery still run, so a per-object
handshake gated neither. The account manager therefore holds ONE coordinator per client
identifier (`mqttAccountSessionManager.foreground`), looked up by identifier at every use
under one account-level mutex (`fgMu`) that guards every counter of every entry: lookup,
check and update are one critical section, and no session object holds a reference. An
entry exists only while it carries state (an announcement or a registered actor) and is
deleted under `fgMu` the moment it carries none, so a recreated entry is indistinguishable
from the deleted one whichever object last touched it.

Background ACTORS register with their client's coordinator for their lifetime: the five
single-flight session workers (the retained driver, the retained continuations, the
reclaimer, which also steps the source retirement owner, the custody dispatcher, which runs
the [issue #114](https://github.com/nberlee/mqtt-nats-broker/issues/114) floor
unit, and exclusion reclaim) at their entry, each recovery visit of a root, kicked or
periodic, for the visit, the lifecycle sweep and the shared-verdict sweep for each client
they visit, the verdict kick for its pass (it waits for an announcement to clear rather than
being refused, since the PUBACK that ends a dependant both announces and kicks it), and each
background Will-anchor transition (the removal loop, the outbox scan's discharge, shutdown's
last removal) for the transition, and the kicked lifecycle drive for its pass (issue #133).
An announcement snapshots the registered actors as
its ALLOWANCE and returns a handle carrying it. An attempt admitted just before an
announcement may still commit, each actor is single-flight and holds at most one admitted
attempt, and an actor registering after the snapshot is not admitted while it stands, so a
continuously announced foreground operation loses at most `allowance` attempts to admitted
background work, however many session objects or recovery visits of the client are
running. `foreground_priority_census_test.go` pins it against the source: every admission
belongs to a registered actor, each worker registers as its first statement and each
launch site runs its single-flight guard, rendered and compared. Every production function
that writes the client's authority (a transition, a shared-ledger batch, which carries the
authority as its fence, or a record created beside it) is classified, and every one a
background root reaches (the recovery visit, the lifecycle sweep, the anchor removal loop,
the outbox scan, the delayed-Will passes, the shared-verdict sweep and kick; a name-based
over-approximation of their call graphs) must be admitted per attempt or write no client
authority: the admission dominates every attempt inside its loop, the registration spans
it, and every call of a helper that takes an admission passes one at a background site and
nil only at a listed foreground or excluded site; no
function that builds a transient session object outside CONNECT (the adopted teardown,
record-driven expiry, the affine readiness) reaches an
admission except through a registered actor.

Budgets are DERIVED from the allowance. Every announced loop on
`mqttForegroundAcquireAttempts` (6) or `mqttSubscribeClaimAttempts` (8) runs
`handle.budget(base) = max(base, allowance + base - mqttBackgroundAuthorityWriters)`:
never fewer attempts than the base, and always the margin over the allowance that the base
had over the five session workers (1 for the acquisition loops, the CONNECT's acceptance
and bind and the teardown claim, 3 for the claims). The acceptance and the bind charge by
cause: a recomposition after the authority moved is contention and draws only on that
budget and the ownership deadline; a re-send of an unchanged batch charges the CONNECT's
re-attempt allowance, and a moved session record returns to the CONNECT's own restore
cycles. A loop
that receives its budget from its caller takes the handle as a parameter;
`bounded_reattempt_census_test.go` refuses a raw base budget anywhere in a function body
and a handle that was neither announced in the function nor handed in by such a caller.

**Recovery yields to the client's foreground and never waits.** A recovery visit
(`visitRecoveryRoot`) registers and then checks its client's coordinator before anything
else: before the finished-sweep branch that rolls or concludes, before any cursor write,
before any duty. An announced client's root gets no root work at all from that visit, and
the visit reports itself REFUSED. Passing the check grants nothing: every authority
attempt past it admits on its own with the non-waiting form (`admitRecoveryAttempt`)
before its reads, once per duty step in `executeRecoveryDuty` (no step performs more than
one authority attempt, and none re-attempts one; the hold release that `opResolveDuty`
re-composes is authority-free) and once per floor advancement in `concludeRecoveryRoot`,
admitted immediately before `opAdvanceFloor`, after the position deletes, so an
announcement landing between the two refuses it and the next visit repeats the deletes as
already gone. The shared closing's seal, closes and releases, the completion certificate,
the affine readiness and each generation-retirement control are admitted before every
attempt, retries included, because each rewrites the authority (issue #133). A refused
step leaves its duty outstanding; a refused floor leaves the root
unconcluded and unrolled. A refusal is sticky for the visit: it admits nothing more, and
it ends REFUSED whatever its later bookkeeping does.

A refused visit is resumed, not charged. The prompt drive (`outbound_recovery_kick.go`)
counts an attempt against its kick's 32 visits unless a coordinator check inside that
attempt actually refused it; a closure or root it cannot read before the visit's entry
keeps its charge (an announcement standing then exempts nothing), so a persistently
unreadable key still exhausts and leaves. A refused key ends its turn and is requeued
behind a not-before time, 50 ms doubling to 1 s and reset by a charged visit; the worker
serves due keys in FIFO order with its per-quantum fairness, sleeps outside its mutex only
when none is due, and a new kick of a queued key never postpones it. A refused PERIODIC
visit kicks its root into the prompt drive (which visits only a discarding generation's
root; a full set leaves it to the periodic pass, as any kick does). Continuous foreground
traffic on one client therefore delays that client's cleanup without bound, as it delays
its background writers, and nobody else's.

The SUBSCRIBE claims' base budget is eight, spaced by the shared authority-contention wait
before each re-attempt's fresh reads. A delivery's send-section acquisition
(`acquirePublishAction`) is foreground as well, unless it is the retained driver's own,
which stays background and admits each attempt; its base budget is
`mqttForegroundAcquireAttempts`, one more than the five session workers, with the same
spacing. The acknowledgement's terminal release (`attemptTerminalRegisterRelease`: a
PUBACK or refused PUBREC's `publish -> publish_terminal` advance and its cleanup) has the
same budget: a contended advance re-runs the WHOLE attempt — deferral, generation, epoch
and ACK-owner checks, a fresh read and every premise on it — after the contention wait, so
an advance that landed behind a lost response is adopted through the `publish_terminal`
arm rather than advanced twice; exhaustion falls back to the continuation at
`mqttActionReconcileDelay`. The delivery admission
ladder (`admitThroughAuthority` running `runInflightAdmission`) has the same budget
([issue #116](https://github.com/nberlee/mqtt-nats-broker/issues/116)): the
entrance passes `fg.budget(mqttForegroundAcquireAttempts)`, and an attempt
whose operation reached `commitOp` — it carries a handle beside its error, which is where
a same-session commit can defeat it, though a boundary refusal or a transport failure
there reports the same — is followed by the contention wait BEFORE the ladder's reread, so
the classifier and a replacement's CAS read what stands after it; a refusal decided before
the commit is re-attempted unspaced. The pre-announcement attempts of the client's
registered actors alone therefore cannot exhaust an admission to an empty identifier. On
an occupied one the ladder spends attempts on its own classification (the first create
meets the occupant, and that collision is spaced too) and cleanup (marker, tombstone and
complete-source reaps), and only the remainder stands against them. A failed attempt also
resets the record's QoS with its lineage: a replacement preserves the occupant's QoS, and
the create that follows a refused one admits a fresh exchange whose dependencies were
assembled for the incoming QoS. The chapter-P entrance (`storeInflightRegister`) keeps
three unspaced attempts. Exhausted, the delivery is abandoned and its source deferred, and
the deferral is NAKed when the admission's custody reservation is released, so it is
re-offered at once when every attempt settled and at AckWait at the latest.

The remaining foreground authority loops are spaced the same way
([issue #116](https://github.com/nberlee/mqtt-nats-broker/issues/116)): each announces
itself for its whole span, takes the budget derived from `mqttForegroundAcquireAttempts`,
and waits out the contention after an attempt whose batch reached its commit (the
operation's outcome carries a handle, which `commitOp` freezes before the boundary checks
and the send, so it proves neither; a refusal decided before it is re-attempted unspaced).
They are the PUBCOMP terminalization (`mqttTerminalizeOnPubComp`); the recovered PUBREC
(`recordRecoveredPubRec`, before CONNACK on route B, at the drain resume and from the
PUBREL callback), whose route-B exhaustion quarantines the slot and marks the identifier
space incomplete, so nothing new is allocated session-wide until a later resume completes;
the cancellation's withdrawal or tombstone (`markInflightRegisterCancelled`, from CONNECT,
SUBSCRIBE, UNSUBSCRIBE, close, the deferred-disconnect discharge, settled uncertain
writes, the resident sweep and the admission ladder's cleanup), whose exhaustion leaves
the exchange at Publish holding its Receive Maximum unit and identifier until a later
resume honours the verdict; and the PUBREL acquisition's foreground arms
(`acquirePubRelThroughAuthority` from the PUBREL callback and the PUBREC handler's
retained emission). The withdrawal reports the handle through `withdrawUnsentHandled` (its
other callers keep `withdrawUnsent`), and `storeCancellationTombstone` returns it beside
its error. The cancellation and the PUBREL acquisition announce only when their caller
passes no admission: a licence or function that admits each attempt is a background
caller's (exclusion reclaim, the retained withdrawal, the retained continuation), which
keeps the plain budget, unannounced and unspaced, because announcing would make its own
admission wait on itself. The PUBREL callback's redispatch (`admitStoredPubRel`) is
announced across its whole loop: between two acquisitions it re-reads and re-classifies,
and an announcement per write would let every background writer admit a fresh attempt in
each gap; its own three-attempt budget stays, unspaced, and it rests on nothing reached
from it passing an admission. Nested inside the announced admission ladder, the
cancellation's announcement is one more count and its six attempts are spent inside one
cleanup attempt, which the ladder's bound already excludes.

The bound counts attempts lost to the pre-admitted actors and nothing else: iterations a
loop spends on its own classification or cleanup (the ladder's, a PUBREL acquisition's
certified-token clearance, the redispatch's recovered PUBREC and custody transfer) are not
covered. The cost is time with the client's background actors held: at most six attempts
(more only when more than five actors were registered at the announcement, one per extra
actor) and five 10-25 ms waits per converted call; on the PUBREL callback's acquisition
path at most eighteen acquisitions and fifteen waits; per route-B slot, six attempts and
five waits per walk pass, under contention only. The store requests and settlements
between them are not bounded by this. A cancellation call can also leave up to six durable
ABORTED outcomes, one per attempt whose landing was unresolved; the
PUBCOMP, recovered-PUBREC and PUBREL loops abort nothing, they re-read.

Writes outside the handshake are not covered by any of these budgets: another broker; the
one recovery exclusion, the adopted teardown's completion (`finishAdoptedTeardown`'s
settlement and close); background code that writes without an admission, namely the
retained PUBREL action drain's completion (`startActionDrain`), the ACL-denied delivery's
disposal timer step (`(*mqttDisposal).step`, from `armDisposalLocked`),
`abandonOwnProposal`'s asynchronous settlement, record-driven expiry's clear
(`settleDiscardAuthority`) and the custody dispatcher's units other than the floor unit;
foreground operations of the same client contending with each other; and store failures.
Continuous foreground traffic can delay background work without bound. Every loop on
either budget is classified in ONE table, `bounded_reattempt_census_test.go`: what its
attempt writes, whether this session's background writers can exhaust it, what exhaustion
costs, and its disposition. The test pins each listed function's references to the three
budgets (`mqttInflightStoreAttempts`, `mqttForegroundAcquireAttempts`,
`mqttSubscribeClaimAttempts`), its `for` and `range` headers and its budget bindings, and
each ladder entrance's budget argument, so a new loop on any of them, or a second loop
inside a listed one, fails until it is classified.

### The source consumer's lifecycle: ending release, disposal and retirement (#107 7c-lc)

A plain subscription's `$MQTT_msgs` source consumer is a resource an admitted obligation
holds: its replay depends on that physical name. 7c-lc makes the consumer's END the same
kind of fact as its beginning — arbitrated on the resource record, never inferred from a
session record or a timer. Four rules, each enforced at the write boundary rather than by
its callers.

**An ending releases its holds in its own batch — except the client's answer, which
leaves them release-owed.** An exchange carries `holds`, the reverse index of the
source-replay and canonical-PUBREL edges its admission took (written once by the admitting
batch, equal to exactly those edges in both directions, never rewritten). The batch that
moves an exchange INTO a superseded-unsent, withdrawn-unsent or discarded phase, and an
acknowledgement ending of an ABANDONED delivery, must carry, for every hold, the resource
member removing exactly that edge, judged against the ONE set of exchanges the batch ends
(`endedHere`, S-xor-Delta), for these two roles only; the retained-material role keeps its
own rules. An abandonment is not an ending and releases nothing; a pending-drain phase
releases nothing until its drain completes.

An acknowledgement ending (terminal, rejected, from the PUBACK, PUBCOMP, refused PUBREC or
drain completion) of a delivery that was not abandoned releases NOTHING in its batch, and
a release beside it is refused: the source resource is the record every next admission
adds its edge to, so releasing there would make each completion defeat the next
admission's resource CAS. The obligation stands RELEASE-OWED
(`outbound_release_holds.go`): its exchange is at an identifier ending and a resource
still lists its edge, and its delivery duty stays PENDING, because a delivery duty at an
identifier ending may be written terminal only when no hold of it is listed in the state
the batch leaves (`checkDutyEndingIsEarned`, judged per hold on the batch's own resource
member or the stored record; a stored absence is stable, since no batch adds an edge for
an obligation it does not create). So the debt is durable and found by every traversal
that resolves duties, in any generation, with no process memory. An abandoned delivery is
the exception because its duty was already resolved by the abandonment, leaving no pending
duty to carry the debt.

The release is a `release-holds` transition: authority-free always, carrying ONE resource
member per distinct resource (a CAS removing exact hold edges) and the delivery duties it
earns, and nothing else (`mqttCheckTransitionKindRules`). Each removed edge's exchange is
read in the store and must stand at a hold-releasing phase with that hold in its index (an
ending is absorbing, so the read stays true at the commit); no edge is added and nothing
else about the resource changes. It may name any generation of the client, as
dispose-resource may. A partial release (another hold still listed) resolves nothing; a
later batch whose result leaves every hold absent resolves the duty, with or without a
removal of its own. Every resolver composes through `opReleaseHolds`: the session's
releaser (a custody dispatcher unit, `runReleaseUnit`, armed by each landed
acknowledgement ending, running at 16 owed or 200 ms after the first, not slack-gated and
not yielding to foreground deliveries, so the dependents list stays near the in-flight
count during a backlog; it releases only, the duties stay for the floor), the floor's bulk
resolution and the recovery and discard executors (`opResolveDuty`/`opResolveDuties` route
an exchange duty there, releasing and resolving in one batch), and a source retirement
waiting on exactly those edges (it releases the ended holders it finds itself). The
releaser's resource CAS competes with admissions' edge adds once per batch rather than
once per delivery, and a lost CAS is recomposed at once inside the same call from a fresh
resource read (the exchanges it releases for are read once: an ending is absorbing). The
first owed completion starts the dispatcher, so an idle one arms its tick at the release
deadline and a below-threshold release runs on a quiescent session. A resolver that
already read the exchanges (the floor's horizon) hands them over rather than having them
read again.

The ending and releasing kinds (advance, withdraw, discard, release-holds) may carry a
resource member only as such a release, including for an earlier generation's resource
when a G1 obligation ends under G2; and more generally, outside a dispose-resource
transition every resource overwrite is an edge change and nothing else: sealing,
authorizing, completing and disposing are that kind's alone, so no separate resource
change can ride an admission, a pair replacement or an ending; and a dispose batch
overwrites at most one resource, so none can ride a disposal step either. A pair
supersession merges the predecessor's release into the member that adds the replacement's
edge.

**A logical-use consumer is retired only on a route's DISPOSAL decision.** Zero edges is
also what an idle subscription looks like between two messages, so it is never the
decision that a consumer is ended. The resource carries `disposal` — `{txn, reason, gen,
tenure}`, reasons unsubscribed, downgraded, rolled-back, drain-retired,
provisioning-failed, repair-undone — written once by the route that decided, never cleared
or changed. An edge is never admitted against a disposed resource (the disposal and the
admission CAS the same record, so whichever lands second meets the other) and readiness
refuses it; `LIVE -> DELETE_AUTHORIZED` of a source or PUBREL resource requires it; the
cleanup duty of a serving consumer is WITHHELD. The decision is licensed by the
entitlement the route decided under: the batch that introduces it must displace an
authority SERVING at exactly that generation and tenure, so a route paused across a
takeover cannot mark the successor's consumer disposable. A resource is
never CREATED carrying a decision: that would bypass both rules.

**The authorization retires the name in the same batch, both directions.** A logical-use
resource's `DELETE_AUTHORIZED` member rides only beside the `LIVE -> RETIRED` ownership
member naming exactly it, and a RETIRED member only beside that authorization. The sweeps
read the ownership half alone, so the pairing is what lets them trust it.

**One owner performs the retirement, outside every fence.** The routes — UNSUBSCRIBE, the
live and restored QoS 0 downgrades, the SUBSCRIBE rollback and the failed filter, a fresh
consumer's failed CREATE or local subscription, the drain's retirement, the resume
repair's failed CREATE and undo — never delete. Each hands its decision (consumer name
or claimed incarnation, reason, captured entitlement) to the session's retirement owner,
the same live owner that reclaims retained copies, and returns: several run under the
record transaction, which must not block on a JetStream request. The owner's step for a
source item, one bounded step per call: settle the claims of a failed provisioning
(below); resolve the name's incarnation from its ownership (a missing or foreign owner
WITHHOLDS the delete and drops the item — never a raw delete); write the disposal
(idempotent: a lost response or another route's decision is found standing; an entitlement
that moved on drops the item); wait while holds remain (an ending's commit and the
releaser wake it; a hold whose exchange already ended is release-owed, and the step
releases it itself through `opReleaseHolds`); authorize (resource and name, one batch);
delete and classify (removed, gone, or unresolved — which records nothing and repeats,
safe because the name is RETIRED and never reused); record the cleanup outcome and resolve
both duties. A restored subscription's consumer is never disposed of by a local failure:
it is the persisted subscription's durable, and the CONNECT that cannot restore it refuses
instead.

**A failed provisioning is settled by arbitration, never by a read.** A SUBSCRIBE's claim
(and the resume repair's) keeps the handle of every attempt it submitted. On exhaustion
each is resolved — LANDED or SUPERSEDED means it committed, NEVER_LANDED that its abort
won — and an unresolved one is ABORTED on its create-only outcome subject, after which it
can never land. An absent ownership is never the verdict: a queued claim can land after
any negative read. A landed claim's incarnation is disposed of like any other.

**The drain carries its decision's entitlement.** The entitlement of the connection whose
transaction set the removal mark is stored on the drain beside the mark, cleared with it
on a definite failure, and travels through the landed continuation and the queued disposal
(`{durable, entitlement}`), so a disposal executed after the transaction releases — with
no client — is still recorded under the decision's entitlement and never under the one
serving now.

**The sweeps.** The plain orphan sweep deletes only a RETIRED name's consumer: the
backstop for a delayed CREATE that resurrects a retired name after its cleanup completed
(a `CleanupComplete` records an attempt, not permanent absence). The QoS 2 sweep's PUBREL
arm takes a RETIRED ownership as its whole licence (a non-RETIRED name is not deleted
there).

**Readiness checks the consumer's effective configuration.** Beside the stream's limit,
the looked-up consumer's own `InactiveThreshold` must be zero; a consumer an administrator
armed is refused for new obligations. A snapshot, not a fence: see the supported-
configuration boundary in `docs/CONFORMANCE.md`.

**The PUBREL consumer's stable name is sanctioned same-owner rematerialization.** §5.1's
"a replacement uses a fresh name" governs a replacement OWNER: the canonical PUBREL
consumer's name is generation-scoped, and recreating a verified-absent consumer under it
while its ownership stays LIVE for the same incarnation is the legal `LIVE(o) -> LIVE(o)`.
A RETIRED name is still never reclaimed, and recreation recovers no PUBREL records already
lost with the consumer. The ensure refuses when the session's generation and the serving
authority's differ, so the name and its owner are one generation, and unless the resource
the LIVE name owns is a LIVE, undecided PUBREL consumer; an enrolled re-materialisation
continuation calls it to recreate a consumer verified absent (see "A serving generation
settles its displaced tenures").

**What 7c-lc does not do.** Restart completion of an item the live owner did not finish
— the owner not resident, a crash — and the retirement of a generation's consumers at
its teardown are the recovery executor's, which performs both for a DISCARDED generation
(7d, next section): a resource WITH a disposal decision is retired from its record, and
one WITHOUT one is given the closure-licensed `generation-discarded` decision. A resource
WITHOUT a decision in a generation that still SERVES — its route crashed or lost its
entitlement before the decision landed — is indistinguishable by its own record from a
serving consumer; its evidence is the successor tenure's accept, which fences the
displaced tenure's claims and saves, and the next accepted tenure decides it
([issue #107](https://github.com/nberlee/mqtt-nats-broker/issues/107) 7f, "A
serving generation settles its displaced tenures"). So 7c-lc is the mechanism and the
foreground SOURCE routes; 7d adds the discarded generation's half and 7f the serving
one's.

### A discarded generation retires through its recovery owner (issue #107 7d)

Tracked in [issue #107](https://github.com/nberlee/mqtt-nats-broker/issues/107).

A teardown closes its generation DISCARDING before it releases the session record, and
from that moment no connection of the generation exists to decide anything.

**The licence is the closure.** `mqttGenClosure` is create-only, written by the act that
ended the generation (the teardown claim, or a Clean Start's handoff batch), and every
closure discards. Every act below that has no entitlement to act under is checked at the
WRITE BOUNDARY against the member's own generation's closure
(`requireDiscardingClosure`): a positive answer cannot become false between the read and
the write, so there is no window to arbitrate; an absent or unreadable closure licenses
nothing. A bare CLOSED authority, or a successor's entitlement, is
never the licence.

**`Discarded` releases holds and ends the duty; it is not an ending.** A phase
reached only by the `discard-exchange` kind from a phase that has not released its
holds (`Publish`, `PubRecObserved`, either pending drain, `DeliveryAbandoned` — its
abandonment fact preserved), with every hold released in the same batch. An obligation
that already ended keeps its own ending and is never rewritten. The hold rules read a
predicate of their own, `mqttExchangeReleasesHolds`, and `mqttExchangePhaseEnded` —
which decides identifier exclusivity, custody, completion and the abandoned-ACK binding
— does NOT include it: a discard releases the Receive Maximum charge on the authorized
discard ground, but it manufactures no output drain and no handler discharge, so no
identifier, acquired action or acknowledgement binding (`mqttAllocationAckBinding`) is
released by it. Identifier exclusivity is per generation and a discarded one admits
nothing, so nothing is held against anyone.

**The disposal decision of a discarded generation's consumers** is
`generation-discarded`, the one reason no route takes: recorded by the retirement,
licensed by the closure, carrying no tenure (the closed schema makes the tenure
reason-specific). A decision a route already recorded while the generation served — a
drain's `drain-retired` — is the one carried and is never re-requested.

**One executor, and a census that makes it complete.** For a root whose generation's
closure discards (read once per visit), the recovery executor classifies:

| Entry | Work |
|---|---|
| obligation that has not released its holds | `discard-exchange` |
| obligation that released them, its `rel` or own register standing | delete them, the `rel` first |
| source / PUBREL consumer, no decision | the `generation-discarded` decision |
| decided, still held | withheld: its holders are ended through their own duties |
| decided, nothing holds it | authorize deletion, which retires the name |
| deletion authorized | delete, classify, record the outcome and end the duty |

A delivery duty may already be RESOLVED while its obligation still owes discard work —
an abandoned delivery's resolves while it holds, a shared one holds nothing, an ended
retained one may still have its `rel` — so for a discarded root the sweep also returns
resolved exchange duties as CENSUS entries, and the visit counts one as unresolved
exactly while its work remains. No terminal duty is reopened and nothing is allocated
after the seal; the census only decides which ordinals the root may certify past. It is
complete because the boundary admits no obligation without a duty entry naming it in its
own generation. The census reads are charged inside the entry's own unit
(`mqttRecoveryMinimumUnit`, 16), so a visit always classifies at least one entry, and
EVERY early exit — budget or shutdown — truncates the cursor before the first entry it
did not classify. The `rel` goes before the register because the register carries the
`rel`'s identity proof; the teardown's register reap therefore spares a discarding
generation's retained registers. A PUBREL consumer is disposed of only once an enrolled
affine consumer's readiness — its PUBREC proofs secured — stands. An ambiguous physical
delete records nothing and is repeated: the name is RETIRED, so a repeat cannot reach a
successor.

**The prompt drive is a caller, not a mechanism.** The teardown kicks the root as soon
as its discarding closure stands — before, and independently of, the shared closing —
and a worker visits it with the pass's own `visitRecoveryRoot`: at most 32 charged
visits per kick (a visit its client's foreground refused is not charged and is requeued
behind a not-before backoff, see the foreground-priority section), 8 per FIFO turn among
the due roots, a bounded set whose overflow is dropped. The cap counts every root the
drive holds, the one being visited included, so a kick landing while the worker holds a
root cannot take that root's slot, and putting a root back after its turn (a refused one
especially, which has visits left) never drops it. It judges no progress;
whatever it leaves is the periodic pass's, which promises eventual visitation and no
latency bound.

**Teardown transfers rather than deletes.** `classifyTeardownGeneration`'s DISCARDING
class hands the source, drain and PUBREL consumers to the executor exactly as it
already handed the affine one; the PUBREC proofs are still secured first. A named
durable no resource of the generation names is left standing and reported. The VACUOUS
class (no closure, no ledger) and a teardown with no persisted record keep the direct
delete: nothing was admitted or provisioned through the authority there, so no
obligation holds those names and no ownership names them. The owner `destroy`, the
adopted teardown and the Clean-Start predecessor cleanup do not wait on any of it.

**The release gate's root arm is durable ownership.** A reachable root is durable
recovery ownership because an implemented executor owns what it leads to: every closure
discards, so the executor owns the generation's delivery, release and drain. A currently
withheld supported step does not refuse.

**The discarded generation's shared closing is the recovery owner's (7e).** The
clean-start HANDOFF runs no shared closing: its batch writes the discarding closure, shared
groups are not enrolled, and the displaced record carries no verdicts. The recovery
executor runs the closing (seal, then every listed acquisition's sealed release, then the
`sealed && acqs == []` check) for every discarding-closure root it visits, licensed by that
closure, and **a discarded root certifies only when its shared ledger reads sealed and
empty, or is absent for a generation the authority says never acquired**: an absent
ledger cannot become an open one once the authority stopped serving the generation (see
"The shared acquisition ledger is lazy"). The step runs
only after a sweeping visit's duty execution and cursor persistence, or at the certify
point after the roll decision, so its failure gates certification and nothing else; every
dispatch is priced at its full bounded cost (seal and release retry loops, the commit's
prior re-reads, the consumer delete and retirement loop) and at most four release episodes
run per visit. The inline closing on the two teardown routes stays, and the two converge
on the seal and release CASes.

**Each recovery dispatch of the closing pays for its contention retries as it takes them**
([issue #178](https://github.com/nberlee/mqtt-nats-broker/issues/178)). The up-front price
covers the counted attempts; a retry the closing's contention allowance absorbs (above, "A
competing closer's seal or release is the closing's own") is charged from the visit's budget
at the same per-attempt price before it is taken — three units for a seal, five for a sealed
release — and a stop or an exhausted budget ends the visit with the durable ledger left for
the next one.

**What 7d does not do.** A live generation's undecided consumer is **7f** (next section).
A discarded generation's records are not reclaimed by its root's retirement:
[issue #114](https://github.com/nberlee/mqtt-nats-broker/issues/114)'s floor advances only
in an OPEN ledger, and a sealed ledger's floor is frozen, though deletions already
authorized below it finish before its root retires. What reclaims them is the
generation's own retirement, which the root's retirement licenses (see "Generation
retirement" under "Lifecycles and generations").

### One tenure and one closing driver (issue #107 8b)

Tracked in [issue #107](https://github.com/nberlee/mqtt-nats-broker/issues/107).

**One tenure per acceptance.** The outbound authority's tenure and the shared ledger's
tenure are one value: `{id: the authority tenure the acceptance installed, seq: the
acceptance's ordinal plus one}`, read by `mintAcceptanceTenure` from the authority's current
acceptance, which must still be this CONNECT's or the CONNECT is refused. Installation then
runs before CONNACK on every acceptance whose generation has a ledger: installed or already
standing activates; superseded, sealed or unresolved refuses through the ordinary refusal
path, which certifies the connection closed. A generation with no ledger has nothing to
install; its first acquisition creates the ledger under this tenure.

**One closing driver.** `destroy` and `finishAdoptedTeardown` run the teardown claim (the
owner from the discard boundary's load; the adopter finishes a claim already standing) and
then `closeRetiringGeneration`. T3's releases skip the release fence, so the driver seals
only where nothing can depend on an acquisition T3 releases — a dependant needs an
admission, and an admission needs the authority SERVING at the generation:

| state read (closure first, then ledger) | the driver |
|---|---|
| ledger already `sealed` | resumes T3 and T4: every production seal was licensed when written |
| a closure of the generation stands (every closure discards) | seals, releases the SEALED set, T4 |
| no closure, and the generation NEVER SERVED (the authority read absent, or serving or closed at another generation), AND the ledger absent or listing nothing | seals, releases the sealed set, T4 |
| anything else: SERVING at the generation with no closure, an indeterminate read | WITHHOLDS: the record stays MARKED, its release is withheld |

A join landing after the driver's observation can be depended on by nothing; the seal
preserves it and T3 releases it from the sealed set, never from a snapshot taken before the
seal.

**P2: the displaced record names the handoff's retirement targets, and a clean start
never discards behind an unresolved boundary.** A clean start decides ONCE, before the
retirement detaches anything, from the discard boundary's carried load,
and the decision defaults to refusing with the incumbent intact. No record: the discard
arm. An authority not read, indeterminate or malformed: refuse. ABSENT, CLOSED at any
generation, or SERVING at another: the discard arm. SERVING at this object's generation:
the record is proven at the object's exact sequence, write identity and generation, and
the handoff takes the affine and PUBREL targets its batch's discarding closure enrols from
THAT record, never from memory; a record gone or moved past the sequence takes the discard
arm, whose claim is superseded and re-drives against the record that won; no write
identity, an unreadable record, or an undecodable or foreign one at the sequence refuses.
The handoff batch's record CAS at the proven sequence is what makes the record read the
displaced one. Every OTHER discard — disconnect, expiry, gone-retirement, the
pending-discard finisher — marks from the owning incarnation's own state, which is its to
snapshot, unsaved resources included.

### A closure certificate outlives its process (issue #107 8c)

Tracked in [issue #107](https://github.com/nberlee/mqtt-nats-broker/issues/107).

A register's live output token (`ActionToken`) is the one production fact that says an
acquisition may still emit, and only its holder clears it: by its own drain once the write
returns, or paired with the terminal advance in `pubrel_terminal`. A holder whose drain
could not land retries in process; a holder whose PROCESS is gone — a crash between the
certificate and the drain, or before an unresolved drain was retried — leaves the token
standing for ever, and with it the identifier, its Receive Maximum charge and every
successor's acquisition. The process that owned the connection had established,
positively, that the connection could never emit again; the certificate makes that fact
durable and lets it end the token.

**The record.** `$MQTT.inflight.ob.cert.<idHash>.<gen>.<run>.<conn>` on
`$MQTT.inflight.`, body `{id, epoch, gen, run, conn}`: which connection of which broker
run, serving which client generation, can emit nothing more. The connection token is
MINTED per connection, with the server-local number only as a prefix: one process may
construct several servers, each numbering its connections from one, and two sockets
sharing a name would let one's certificate end the other's tokens. A connection acquires
under exactly one generation — its entitlement is set once and refused on replacement — so
the generation scopes it without ambiguity. It is its own class, neither an arbitration
record nor an obligation: a fact about a socket that arbitrates nothing (two certifiers
write one fact), it is never a member of an authority transition, and no class enumerator
matches it. Written create-only and once: an answer that the subject is taken is settled
by reading back the identical certificate. It is kept until its generation retires, like
closures and outcomes, and purged with it; a certificate written after that purge's bound
is the residual in `docs/CONFORMANCE.md`.

**Eligibility before the batch, persistence off the caller's path.** An acquisition
registers its connection's certificate context — the client generation, captured once —
BEFORE its batch is sent (`registerAcquisition` in `opAcquireAction`), so an acquisition
whose answer is lost still has its connection's certificate persisted. Whoever records the
certificate (`completeCertification`, reached by the torn writer and by the external
certifier alike) starts the one persistence attempt when a context stands; a connection
certified BEFORE it registers persists at registration. A connection that never attempted
an acquisition — a refused CONNECT, a subscribe-only client — persists nothing: it can
have left no token. The write runs in its own goroutine with only the captured context, so
no certifier waits a store round trip or takes a lock to state a fact it already
established (the torn writer certifies under the delivery's lock). One attempt, no loop; a
failure is logged and leaves the in-process certificate valid.

**A graceful shutdown joins those writes.** Phase 1 certifies every connection it closes,
and each certificate is written on its own goroutine; Phase 4 then stops the JetStream
request path, under which a write still running failed and left its tokens standing for
the next start's resume, the outcome of a crash. Every write is therefore admitted to a
join (`admitCloseCertWrite`, the `admitPublishSend` shape: a mutex, a closed flag and a
WaitGroup, so no `Add` races the `Wait`), and `joinCloseCertWrites` is the last step of
Phase 3b. The token is taken where the attempt is CLAIMED (`claimPersistLocked`, in the
same `b.mu` section that marks it launched), not where its goroutine starts: a certifier
paused between the two — a torn writer, say — would otherwise hold a write no join could
see, while every other certifier finds the attempt already claimed. `closeCertMu` is a
leaf lock, released before the wait. Each write is one store and at most one read-back,
each bounded by the request timeout. A certificate first claimed after the join closed is
still attempted, unjoined: the one-attempt residual, narrowed to that window.

**The clearance, and its licence.** `clearCertifiedActionToken` ends one register's token
when, and only when, all of these are proven from durable state: the register is ordinary
(a slot-only register has no action record) and carries a token; the action record at the
register's own (lineage, transmission counter) decodes as this client, epoch and
generation, carries the register's identifier, and is of a kind whose token can stand in
the register's state (a PUBLISH token survives a successful PUBREC into `pubrel_intended`
or, retained, `pubrel_ready`; a PUBREL token stands in `pubrel_ready` and
`pubrel_terminal`); a durable certificate names exactly that action's connection; and the
write lands at exactly the sequence the register was read at. Never a rebase: a register
that moved may carry a successor's acquisition, so the whole licence is proven again from
a fresh read. The write is the register with its token, claim and claim sequence cleared
and NOTHING else — not the phase, the transmission counter or the unsent marker. The
certificate proves no further output; it does not say the frame was unsent, so it never
withdraws, never abandons and never releases an identifier: whether the next transmission
is a DUP is decided from the transmitted fact as always. In `pubrel_terminal` the token is
the only thing keeping the exchange pending-drain, so the clearance is the paired drain
completion — token clear and terminal advance in one batch. A write whose answer was lost
is recognized by the identical body it leaves (the holder's own drain writes exactly that
body), and adopted at the sequence it stands at.

**Where it runs.** A resume clears every certified token of its generation BEFORE its
register walk (`clearCertifiedTokensForResume`), gated on a complete listing of the
generation's certificates — none, or a listing that could not be completed, licenses
nothing. The walk then classifies authoritative state unchanged: nothing is reloaded
inside it and no reclassification is spent. A landed clearance moves a resident entry that
still references the exact pre-clearance sequence onto the landed one, as the holder's own
drain write-back does; an entry another writer moved keeps its fact. A PUBLISH or PUBREL
acquisition that meets a standing token runs the same clearance once before it refuses,
and re-proves everything from a fresh read if it lands; a token nothing meets in between
stands until the next resume. Every other gate that refuses on a token is unchanged.

### A serving generation settles its displaced tenures (issue #107 7f)

Tracked in [issue #107](https://github.com/nberlee/mqtt-nats-broker/issues/107).

A persistent session's generation keeps SERVING across every resume: each accepted CONNECT
mints a fresh **tenure** for the same generation, and only a session end discards it (7d).
Every route that ends a subscription records its decision under its own entitlement and
hands it to the session-resident retirement owner, whose custody is in memory. A crash, a
takeover, or an entitlement that moved before the decision landed can therefore leave a
source consumer LIVE and undecided, or a decided one unretired, and neither is reached by
the recovery pass (it never visits a serving generation: its licence is a closure) or by
the plain orphan sweep (it deletes only RETIRED names).

**The licence is the successor's accept.** Once tenure T' of generation G is accepted, the
displaced tenure T can write neither a session record (the accept advanced the record's
sequence, and every save CASes it) nor a claim (every provisioning CASes the authority at
exactly T). So "provisioned under a tenure that no longer serves, AND named by nothing the
serving tenure holds" is a fact no later write by T can falsify. "No record names it"
alone is not such a fact: under the SAME tenure a later save can still name the consumer
after the read (a multi-filter SUBSCRIBE provisions a plain consumer and names it only in
its final membership update).

**The provisioning tenure is on the record.** A source or PUBREL resource carries
`prov_tenure`, the tenure whose claim created it: required on those two kinds and absent on
every other, proved equal to the displaced SERVING authority's tenure by the creation
boundary (a hand-built batch cannot stamp a foreign one), and immutable. A stored source or
PUBREL resource without it is an unsupported shape and is refused.

**Two new decisions, both a source consumer's only.** `tenure-superseded` is a successor's
decision about a consumer a displaced tenure provisioned: the write boundary admits it only
when the resource's provisioning tenure differs from the deciding one, beside the existing
rule that the deciding entitlement is the one serving. `repair-replaced` is the resume
repair's decision about the durable it replaced. Neither may decide a PUBREL consumer. What
the boundary does NOT prove is the naming half — the session record is not a member of the
boundary's batch, though it shares the stream since 2026-11-09 — so that half is the
settlement's, read under a record transaction.

**The settlement.** At the end of every accepted RESUME, after the resume reconcile, a
background job of the resident session walks the generation's resource records — a paged
stream-info subject listing that follows the offset until it reaches the total the answering
page reported, duplicates ignored (resource records are never removed —
[issue #114](https://github.com/nberlee/mqtt-nats-broker/issues/114) reclaims
exchanges and duties, not resources — so between two
pages the sorted set only gains entries and an insertion re-reads one rather than skipping
one) — and classifies each SOURCE resource once:

- decided (`Disposal` stands) and LIVE or DELETE_AUTHORIZED: handed to the retirement owner,
  whose step finds the decision standing and continues from the state that stands;
- undecided, LIVE, provisioned under another tenure, and named by no subscription, drain or
  retained adoption of the session (read under a record transaction, so no route is
  mid-transaction): handed with `tenure-superseded` under this connection's entitlement;
- otherwise (named, this tenure's own claim, CLEANUP_COMPLETE) nothing.

The PUBREL consumer is never settled: it is one stable name per generation, never in Cons
or Drains, reused by the successor's ensure. An unreadable listing or resource leaves the
visit incomplete and the job retries with capped backoff while the session is resident and
its tenure still serves; residency loss, server shutdown or a landed displacement ends
it, and the next accepted tenure runs its own. Nothing durable records the job. A held
unnamed source is the residual stated in
`docs/CONFORMANCE.md` ("A held unnamed source waits on its holds") (an exchange stuck at
`Publish`); the owner waits on its holds as for any route.

**The owner keys its work by tenure.** A source item's key carries the tenure its decision
is recorded under, so a displaced item still pending on a same-object resume cannot
swallow the successor's: the displaced one fails on its moved entitlement and is dropped,
the successor's proceeds, in either order. Every step is an idempotent CAS against the
resource record, so two entries on one consumer cannot interleave destructively.

**The resume repair decides its predecessor.** When the reconcile replaces a vanished
durable, the replaced durable is handed off `repair-replaced` after the confirmed save,
under the connection's entitlement — the 7c-lc rule that every route ending a consumer
records its own decision. An unresolved save decides nothing; whichever record lands, the
next tenure's settlement finds an unnamed predecessor. Both the repair's claim and a
SUBSCRIBE's claim are made under the CONNECTION's entitlement rather than the authority
that happens to stand when they read it, so a connection displaced between its gate and
its claim never labels a claim with its successor's tenure. The repair's claim is
re-attempted on a positively stale expectation, spaced and announced foreground, as the
PUBREL claim is: it CASes the authority, which the session's background writers and a
refused CONNECT's settlement also write, and a stale attempt wrote nothing, so losing one
is contention rather than a reason to refuse the CONNECT. Any other failure ends it at
once, and every attempt's handle goes to arbitration.

**Fork repair never reinstates a decided consumer.** A recognised fork's capsule is this
broker's own erased branch, and a consumer it names may since have been decided by another
broker's tenure (the survivor's settlement disposes of a consumer the survivor's record
does not name). Reinstated into the accepted record, such a consumer would need a
lifecycle of its own; it is kept out instead. Fork repair samples the outbound authority's
sequence FIRST, then reads, for every consumer of ours the merge would install, whether it
still serves (ownership LIVE for this generation, resource a LIVE source consumer with no
disposal); every read completes before anything is merged. A consumer that does not serve
is not reinstated — a membership keeps its grant without the consumer and the resume
reconcile provisions a fresh one; a drain is omitted (the residual in
`docs/CONFORMANCE.md`). An unanswerable read refuses the CONNECT before its accept, the
capsule kept. The accepting CONNECT's own acceptance batch then CASes exactly the sampled
sequence: a disposal writes the authority, so one landing after the reads refuses the
acceptance with `errMQTTForkFenceMoved`, and the accept loop takes the FULL re-drive — the
merged object is discarded and fork repair reads again — never the inner retry, which
would re-drive the same merged state. The record and the authority land in that one
batch, so no disposal can interleave between the merge and the record that carries it.
The expectation survives the acceptance's internal re-attempts and is never refreshed; a
creation accept carries none (with no authority no disposal exists).

**The PUBREL consumer is recreated inside an enrolled continuation.** The ensure also
reads the resource its LIVE name owns and refuses unless it is a LIVE, undecided PUBREL
consumer. The 7b re-materialisation continuation, when its eligibility fails, repairs
exactly one cause: the consumer verified ABSENT under its standing LIVE ownership, with a
LIVE undecided resource and a stream whose inactivity limit cannot reap it (checked
independently — an absence says nothing about the stream). It clears the connection's
verification and calls the ensure, which recreates the consumer under the same owner (the
sanctioned same-owner rematerialization); the next attempt publishes and rebinds. An armed
threshold, a spent or foreign name, a decided resource and an indeterminate read stay
withheld. The promise is scoped to an ENROLLED continuation: a successful rebind ends it,
so a later loss is an operator deleting a broker-owned consumer, repaired at the next
resume.

### Boundaries and stated limits

What the converted broker does is stated in the status paragraph at the head of this
section and in the mechanism sections above. These are its boundaries:

- Acknowledgement processing tests `sess.c == c`: an acknowledgement arriving on a
  connection that is not the session's attached one is refused. One for an identifier
  with no pending entry is resolved only through an allocation's acknowledgement binding,
  a HandBack or an AckRoute (`resolveAbandonedAckLocked`), never by reading an occupant by
  identifier. Ordinary
  capacity and identifier custody belong to the exchange (row 5, the custody ledger), a
  shared-group QoS 1 one's too since 7a, a retained one's since 7c; experimental affine
  ones are still counted from the scheduling maps until chapter P converts them. An
  ordinary obligation destroyed as never transmitted WITH its marker evidence ends
  durably; without that evidence the door refuses the destruction
  ([issue #90](https://github.com/nberlee/mqtt-nats-broker/issues/90)), and an
  exchange that nothing can answer keeps its charge and identifier in the ledger until
  the generation is discarded
  ([issue #108](https://github.com/nberlee/mqtt-nats-broker/issues/108)'s
  accepted cost, `docs/CONFORMANCE.md`).
- The durable directory IS populated and IS walked: every closure allocates a reachable
  root in the same batch, an account-manager pass visits them on the periodic sweep's
  cadence, and the executor performs the affine cleanup family end to end - authorize,
  delete, classify, complete and resolve - then retires the generation with a
  certificate. That affine executor is EXPERIMENTAL and its claim is CONDITIONAL on both
  premises stated above
  ([issue #109](https://github.com/nberlee/mqtt-nats-broker/issues/109), now
  chapter P's, and
  [issue #110](https://github.com/nberlee/mqtt-nats-broker/issues/110)); the
  directory, the pass and
  the retirement machinery around it are supported infrastructure. An admission
  allocates its obligation's duty ordinal in its own batch, and a resume roots custody
  in that inventory (7b). Recovery still walks the in-flight registers by subject filter,
  as the occupant superset, and still scans the PUBREL records (`scanPubRelRecords`) for
  the canonical PUBREL: the inventory roots the restore and those walks complement it.
- The duty CONTINUATIONS classify what an outstanding duty owes, and a pass acts on
  exactly the verdicts named above. `deliver`, `release`, `drain` and `provision` are
  withheld by stated rules; in a DISCARDED generation none of them is owed, and the
  executor performs its retirement instead (7d, "A discarded generation retires through
  its recovery owner"). A SHARED group durable is not a duty of this authority at all: it
  has a group record, an acquisition ledger and incarnation-qualified names, and a shared
  closing is what frees it — the teardown's inline, or the recovery executor's for a
  discarded generation (7e) — so no generation carries a shared cleanup DUTY in its
  inventory; what holds a discarded root open is the certification condition that its
  shared ledger read sealed and empty.
- The metadata-release gate's inputs are a TRI-STATE whose zero value is UNKNOWN, and
  unknown WITHHOLDS release. The gate reads durable records, never the caller: the
  closure (which carries the discard disposition as a mandatory member, written by the
  transition that closes the generation), the inventory ledger, the reachability of the
  recovery root at the closure-recorded address, and the completion certificate
  (`gatherAdoptedReleaseFacts`). It is vacuous only for a generation with neither a
  ledger nor a closure, which admitted nothing. It reads no target enumeration: a
  source, drain or PUBREL durable of a discarding generation that no resource record
  names is left standing and reported (`reportUnenrolledTargets`), never deleted on a
  missing record. Production claims every such name before its CREATE, so it does not
  write that shape.
- Two MIXED emitter sites still reach the transport without passing either output
  boundary: the generic locked emitter `mqttEnqueueProtoLocked` (one raw write) and the
  raw branch of prepared PUBLISH delivery `mqttEnqueuePreparedPublishMsgTo` (two). They
  carry supported QoS 0 and actionless acknowledgements, and beside them the
  obligation-carrying traffic of experimental affine QoS 2 (chapter P's), which is why
  the cutover plan's EMPTY bypass set is not met and is not claimed. Every other emitter
  is on a boundary: CONNACK, the server, displacement and shutdown DISCONNECTs and the
  3.1.1 SUBACK write through `writeActionlessFrameBy`, which validates the bytes (a QoS
  1/2 PUBLISH, a PUBREL, a partial frame or a trailing packet is refused) and takes only
  `wmu`, so each emitter keeps its claim-and-write or write-and-record `c.mu` section
  whole; and any QoS 1/2 frame outside the slot-only class requires its acquisition and
  goes through `writeAuthorizedFrame`, refused rather than written raw without one. The
  structural check parses the package and refuses any raw transport write that is
  neither a boundary nor a recorded site, and
  `TestOutputBypassSetIsTheTwoMixedSites` requires the recorded set to EQUAL the two
  mixed sites by key and count. A count cannot say which traffic a site carries, so
  `TestSupportedObligationsNeverLeaveThroughAMixedSite` watches the frames at both
  sites across live delivery, retransmission, retained replay, shared delivery and the
  resends of a resumed session and a restarted server, and sees no QoS 1/2 PUBLISH and
  no PUBREL.
- Material REMOVAL is enforced in two places with a gap between them. The announcement —
  the purged count, the closure requirement and the exact-resource authorization — is
  enforced in the transactional validator, so no batch escapes it. That nothing is
  DELETED before the announcement lands is enforced only by `purgeMaterialStep`, because
  a JetStream delete is its own call and the validator never sees one. A raw
  `deleteMsg` in `$MQTT.inflight.` outside the named removal functions —
  `deleteChunkInterval`, `finishMaterialRemoval`, `disposeRetainedRel` and the register
  reapers — fails the untagged delete-route check; that check is structural, not a fence.

### Storage this mechanism accepts

Within a generation's life nothing deletes a transition outcome, a generation closure, a
closure or completion certificate, a resource, an action, a ledger or a readiness record.
The only deletes on `$MQTT.inflight.` before a retirement are of registers, unsent markers,
`rel` records, retained material, recovery roots, a discarded obligation's records, and —
since [issue #114](https://github.com/nberlee/mqtt-nats-broker/issues/114) — the exchange
records and duty entries of positions a live generation's floor retired ("The inventory
floor"), each at an exact sequence. That last class is not an expiry: a position is retired
only on absorbing, record-bound proof that nothing can still need it, and an absence below
the floor is classified, never inferred. Everything else of a generation is reclaimed when
that generation retires, and the client's authority and lifecycle-scoped outcomes when its
lifecycle retires
([issue #133](https://github.com/nberlee/mqtt-nats-broker/issues/133); see "Lifecycles and
generations"). Name ownerships, the lifecycle registry, the directory shards and the
shared group records are never deleted within the recovery epoch. So a generation that
keeps serving still grows with its own activity (every transition's outcome, every
acquisition's action, every resource stays until it retires), and no fixed ceiling is
claimed for it; what
[issue #114](https://github.com/nberlee/mqtt-nats-broker/issues/114) bounds is the
exchange and duty history a live generation keeps, and with it what every resume and census
reads.

What that means per event:

- **An accepted CONNECT** writes its acceptance batch (the authority, a lifecycle-scoped
  outcome and the record) and its bind (the authority and a second lifecycle-scoped
  outcome); a teardown adds the claim batch's closing members and outcome
  and the release's outcome. All of them are reclaimed with their scopes. A CONNECT whose
  acceptance landed and then failed leaves a pending acceptance for abandonment.
- **Each admitted QoS 1/2 obligation** adds its exchange, its outcome and its dependency
  records (resource edges, the ledger and its duty entry), and each later authority
  transition on it, its acknowledgement advances among them, adds another outcome. In a live
  generation its exchange and duty entry go once the floor reclaims its position; its
  outcomes and actions stay until the generation retires. A consumer name claim adds an
  `own` record, kept for the recovery epoch, and a certified connection close its
  certificate.
- **Retained delivery (7c) stores a COPY PER SUBSCRIBER**: each admitted retained QoS 1/2
  delivery has its own manifest and chunks, its owner resource and two duty entries, its
  register and marker, its exchange and actions, and for QoS 2 its `rel`. Concurrent
  obligations are bounded by capacity (Receive Maximum and the scheduling budget), and
  NOTHING bounds the total: copies whose exchanges ended wait for their reclamation, a
  failed materialization's material waits for the next CONNECT or closure, and repeated
  SUBSCRIBEs each take fresh copies. The owner resource records are kept at
  CleanupComplete.

**Exposure to the upstream data-layer defects** (`docs/known-upstream-issues.md`). This
states which live operation meets which defect; it does not reopen any upstream
prerequisite and adds no compensation.

- **MAXMSGSPER-REVIVAL** (a limit-evicted version revives at a store recovery; witnessed
  after a crash and, in a second witness, after a clean shutdown, with no cause
  inferred - see `docs/known-upstream-issues.md`). The
  records above, the registry shard and name ownerships among them, remove whole-stream
  emptiness as an escape for every account, single-session accounts included, from its
  first accepted CONNECT. They do not
  establish that a neighbour shares a register's storage block, and that placement is
  not claimed. A revival-eligible register exists only after an admission, and only
  where the ack advance's CAS rewrite (which limit-evicts the previous version), the
  survivor's explicit delete and a store recovery that brings the evicted version back
  all occur. The purged chunks and
  manifests of retained material, and a limit-evicted manifest version, are exposed the
  same way, and so is every record a generation's or a lifecycle's retirement purges after
  it was rewritten, the session record included; the restore deletes a revived session
  record of a noncurrent generation (see "Where a generation stands").
- **[issue #110](https://github.com/nberlee/mqtt-nats-broker/issues/110)** (a
  failed store read answers as the end of a suffix enumeration). The
  supported suffix enumerations are the next-message walks through
  `loadNextMsgFromSeq`: `scanPubRelRecordsCharged` (`unsub_drain.go:3227`), which every
  PUBREL scan reaches - resume recovery (`recoverInflightRegistersOnce`), drain recovery
  (`recoverDrainPubRels`), `findOwedPubRelRecord`, `disposeTerminalPubRelRecords`, and
  the teardown's proof walk (`secureQ2AffPubRelProofsCharged`, run on every teardown
  that holds a PUBREL durable); the orphan sweep (`collectInboundQoS2Candidates`,
  `collectInflightCandidates`, `orphan_qos2_sweep.go`); `walkSessionRecords`
  (`sess_record_walk.go`),
  the session-record walk of `sweepSessionExpiries`, `sweepOrphanedConsumersBefore`,
  `adoptAbandonedTeardowns`, `buildSessionRefs` and `sweepAcqReleaseVerdicts`, in its
  tail above the subject listing's watermark and its whole-stream walk past one page (its
  loads of the listed subjects are point reads: a failed one skips that record);
  and `scanWillOutbox` (`will_outbox.go`). `sweepSharedGroupRetirements` left
  this list on 2026-11-09: it lists the group records (`streamSubjectsComplete`), defers
  the whole pass on an incomplete listing, and loads each record by subject, so a failed
  point read skips that group until the next pass. The two affine
  claim walks (`qos2_shared_affine.go:3820`, `:4008`) are chapter P's. The custody duty
  traversal (`traverseGenerationInventory`) is NOT a suffix enumeration: it reads named
  ordinals at exact subjects through `loadLastMsgForMulti`, bounded by the ledger, and
  an unreadable ordinal is uncertain by its subject. The `STREAM.INFO` subject listings
  (`streamSubjectsComplete`, `enumerateInflightSubjects`) are a different API and are
  not counted here.
- **[issue #111](https://github.com/nberlee/mqtt-nats-broker/issues/111)** (a
  point-read failure answers as absence). The CONNECT ownership reads
  (`loadOutboundAuthority` in the acceptance, the bind and their resolution, and the
  registry shard a creation reads) and the record loads every decision rests on:
  `servingAuthority`, `loadOutboundExchange`,
  `loadOutboundResource`, `loadNameOwnership`, `loadGenClosure`, `loadGenLedger` and
  `loadGenCompletionCert`. Since
  [issue #114](https://github.com/nberlee/mqtt-nats-broker/issues/114) also the
  floor's reads (`classifyFloorPosition`: the
  register subject that must no longer name a reclaimed lineage, the exchange, the
  resources) and the absence classification (`classifyExchangeAbsence`), each of which reads
  an absent record as a fact about the store; and the ended-lineage veto's exit reads the
  register the same way.
- **[issue #112](https://github.com/nberlee/mqtt-nats-broker/issues/112)** (a
  create-only CAS is admitted over an unreadable occupant). Every
  transition's create-only outcome and closure, a creation's authority
  and its first registry shard, a reopen's session record, the first name-ownership claim,
  and the closure and completion certificates (`publishDurableCloseCert`,
  `publishGenCompletionCert`).


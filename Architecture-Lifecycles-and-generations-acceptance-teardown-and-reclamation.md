## Lifecycles and generations: acceptance, teardown and reclamation

A client's metadata on `$MQTT_sess` is reclaimed when the scope it belongs to retires
([issue #133](https://github.com/nberlee/mqtt-nats-broker/issues/133)): a generation's
records when that generation retires, and the client's remaining records, its authority
and its lifecycle-scoped outcomes, when its lifecycle retires. Two record classes survive
every retirement because they are keyed by a physical name rather than by a client: the
name ownership `own` and the shared group record `grp`. What a generation that keeps
serving accumulates until it retires is a stated residual in `docs/CONFORMANCE.md`.

Reclamation needs every reader to tell, from one positive read, whether the scope a record
belongs to has ended. A deleted record reads exactly like one never written, so nothing
here is licensed by an absence: the question is answered by ordinals the authority and the
lifecycle registry carry.

### Lifecycle and generation identity

A **lifecycle** `L` is an ordinal allocated by the client's **registry shard**
`ob.lreg.<n>` (`internal/mqtt/lifecycle_identity.go`): 64 shards, fixed in format 1 and
selected by the same client hashing as the recovery directory, each body
`{epoch, shard, next, active, retiring}`. Membership is explicit. A lifecycle of client
`h` is ACTIVE when `active[h] == L`, RETIRING when `retiring[h].L == L`, RETIRED when it is
below `next` and neither, and unallocated at or above `next`, all from one Valid shard read.
An absent shard means exactly the empty body, because the shard is the only allocator of
its lifecycles; the first creation that needs it writes it create-only.

A **generation** is `(L, GenOrd)`. `GenOrd` is the authority's `NextGenOrd`, taken and
advanced by the transition that installs the generation, so a generation is never reissued
within its lifecycle and a lifecycle never within the account's recovery epoch. Its token
`mqttGenToken(L, GenOrd)` is 22 base-62 characters, ten for `L` and twelve for the
ordinal: a well-formed generation by `mqttValidSessGen`, so every name derived from a
generation (the PUBREL durable, the `$MQTT_qos2in` hold subjects, the outbound records)
keeps its shape. Freshness is arithmetic on one Valid authority: an install must name
exactly `(L, NextGenOrd)` and advance it (`mqttCheckInstallsNextGeneration`). A session
object no acceptance has installed yet carries a placeholder generation, and the record it
writes carries the generation its acceptance installed.

**Every session carries a generation.** A record without one is **rejected** at the
boundary rather than resumed on hash-only names: under the compatibility boundary above a
store holding one is recreated. Accommodating it would not be a smaller version of the same
safety: a hash-only session has no identity to scope an arbitration with, so the inbound
QoS 2 release claim could not be arbitrated for it and the discard would fall back to a
blind hash-wide purge, which destroys a held payload whose releaser claimed it and then
died.

### The authority's lifecycle section

The per-client authority `ob.auth.<idHash>` (see "The outbound obligation authority") carries
one member `life` (`internal/mqtt/lifecycle_authority.go`), so everything reclamation adds
lives in the record every transition already CASes:

| Field | Meaning |
|---|---|
| `l`, `phase` | the lifecycle and its phase: `serving` admits acceptances; `closed` is set by the teardown release when no generation is current; `retiring` is the authority's last write |
| `next_gen`, `gen_acqs` | the generation allocator, and whether the current generation ever acquired a shared subscription (the lazy shared ledger, below) |
| `outstanding` | every generation made noncurrent and not yet retired: `{ord, phase: open, fenced or bounded, bound, acqs, teardown: {kind, nonce, marker_wid, pending, displaced}}` |
| `accept`, `next_accept` | the current acceptance `{ord, at, tenure, nonce}`, by which the shared tenure is ordered (`mintAcceptanceTenure`) and a Will's suppression is dated |
| `pending` | an acceptance not yet bound to a live connection: `{kind: fresh or resume, accept_ord, nonce, at, prior}` |
| `anchors`, `next_anchor` | the delayed-Will anchors (see "Takeover suppression (the delayed-Will anchor)" under "High availability") |

The authority's `State` and `Gen` describe the CURRENT generation, the lifecycle's `phase`
the lifecycle. A closed authority keeps its last generation's name, so a generation is
**current** only while `State` is serving AND `Gen` equals it, never by `Gen` alone. The
section has a closed schema (`mqttCheckLifecycleSection`: no member this broker does not
write, at any depth) and a validator that refuses an outstanding generation the allocator
never issued, a fenced generation whose release is still pending, a current generation that
is also outstanding, a pending acceptance that is not the current one, and a retiring
lifecycle still holding work.

**Capacity is reserved at admission, never evicted.** `len(outstanding)` plus one for a
current generation is at most 32, checked on the RESULT of every transition
(`mqttCheckGenerationSlots`): every generation already owns the slot its discard will
occupy, so a teardown or an abandonment never changes the sum, and only an install (a
Clean Start handoff, a reopen, a displacement) can be refused for it. A lifecycle holds at
most 32 Will anchors; a delay-capable CONNECT at the cap is refused, and a CONNECT without
such a Will is unaffected. `pending` and `accept` are single fixed-size slots. No
completion step (claim, release, abandonment, retirement control, anchor transition,
abort) adds an entry beyond the one already reserved.

### An acceptance is one batch

An accepted CONNECT changes the client's ownership and its session record in ONE atomic
batch (`internal/mqtt/accept_shapes.go`): the authority, the lifecycle-scoped outcome, and
the session record as the batch's last member and its commit. There is no reservation to
finalize or abandon, no metadata receipt recording which half won and no separate
acceptance fact. Each **shape** is a transition kind with its own boundary rule, because
each displaces a different predecessor:

- **`accept-create`**, over no authority. The registry shard's CAS (`next` advanced,
  `active[h] = L`) is the batch's first member, so two creators of one client cannot both
  land, and a creation is refused while `retiring[h]` stands. It installs `(L, 0)`. A
  registry naming a lifecycle whose authority is absent is Inconsistent (a wiped stream or
  the upstream revival defect) and the CONNECT is refused.
- **`accept-handoff`**, over a serving authority with its record present. A **resume** keeps
  the generation, its outstanding set and `gen_acqs`, and installs a new tenure. A **Clean
  Start** installs `(L, NextGenOrd)` and makes the predecessor outstanding in the same batch
  with a `handoff-discard` teardown entry and its closing members (below).
- **`accept-reopen`**, over a closed authority whose record is gone: the same client
  reconnecting after a teardown released, before its lifecycle retired. It installs
  `(L, NextGenOrd)` and creates the record create-only, which proves the record's absence
  in this very batch, so it also discharges every outstanding marker release still pending
  (`mqttReleaseAllPending`) rather than refusing the client.
- **`accept-displace`**, over a MARKED record whose release has not landed, when the
  marker's retirement is durably owned (below). It installs `(L, NextGenOrd)`, CASes the
  record at the marker's sequence, and in the same batch sets the marker's outstanding
  entry `pending` false and `displaced` true: the subject will never again hold that
  generation's marker, so its release is discharged by the displacement itself.

A `retiring` lifecycle refuses every shape. Every shape installs the acceptance as
**pending**, and a new acceptance over a still-pending one supersedes it: the earlier
CONNECT's bind can no longer win, so it refuses before CONNACK.

**Resolving a failed acceptance** (`resolveAcceptance`, `internal/mqtt/accept_drive.go`)
uses the batch's own atomicity: an acceptance landed iff the authority names its nonce.
Same-subject contention (10164) decided nothing, so the SAME frozen batch is re-sent
within the CONNECT's create-retry allowance; an authority past the frozen expectation means
the batch can never land, so it is recomposed against what stands (`mqttAcceptAttempts`
bounds the compositions); an authority still as frozen with the batch refused means the
record moved, and the CONNECT reads it again (`errMQTTAcceptRecordMoved`). A creation
carries an outcome too, for the same resolution, and is never aborted. Fork repair's fence
is kept: the acceptance must displace exactly the authority fork repair read its consumers
under (see "Repairing a recognised fork").

**The bind.** Right before the success CONNACK the CONNECT binds its pending acceptance
(`bindAcceptance`): an authority-only, lifecycle-scoped transition (`bind`) that clears
`pending` when it names this CONNECT's nonce and changes nothing else. Its resolver is its
own: a pending acceptance that is gone after a sent bind is decided by the bind's outcome
(landed or superseded), an authority that moved past the frozen bind is recomposed against,
and a pending acceptance that is not this CONNECT's is `errMQTTAcceptanceLost`, refused
before CONNACK. A CONNECT whose bind does not land never serves.

**Abandonment** (`internal/mqtt/accept_abandon.go`). An accepted CONNECT whose broker dies,
or whose CONNECT fails, before its bind leaves the acceptance pending. The lifecycle sweep
abandons one older than the CONNECT timeout plus four JetStream request timeouts; the age
only triggers the attempt. The licence is winning the authority CAS against the bind: both
name the same pending acceptance with mutually exclusive outcomes, so a paused CONNECT that
loses can never bind or serve, and an early abandonment costs a refused CONNECT, never a
second owner. The form follows the pending kind. A **fresh** acceptance installed its
generation, which holds nothing a client was told about (no SUBSCRIBE precedes CONNACK),
so it is torn down by the teardown claim with an `abandon` entry. A **resume** preserved an
established session nothing authorized discarding, so `accept-abandon` clears `pending`
and rewrites the record at its sequence with the prior lifetime (its expiry and its clean
flag; the grant follows the bind, so the record still carries them, and the boundary checks
the pair), disconnected at the acceptance time: the session is owned by its expiry
exactly as after a CONNECT refused before CONNACK. Both remove the anchors the abandoned
acceptance allocated. A teardown claim of the generation also clears a pending acceptance,
so a CONNECT racing a teardown reads its bind as lost and refuses before CONNACK.

### A teardown is one batch

A session that ends with no displacing successor makes its generation noncurrent in ONE
batch, the **teardown claim** (`internal/mqtt/teardown_claim.go`, called by `claimTeardown`
in `internal/mqtt/sess_teardown.go`):

1. the authority, closed, with the generation added to `outstanding` (`acqs` copied from
   `gen_acqs`, a `marker` or `abandon` teardown entry carrying the marker's nonce and write
   identity, `pending` true), `gen_acqs` cleared, and any pending acceptance cleared with
   its anchors;
2. the generation's closing members (`mqttComposeClosingEnrolment`): the closure, the
   sealed inventory ledger, the directory shard and recovery root, and the affine
   enrolment;
3. the lifecycle-scoped outcome;
4. the marker on the session record, CASed at the record's sequence: the commit.

The retirement request (the ownership retired, the reason, the captured affine targets) is
not persisted. The write boundary checks it against the serving authority and the
enrolment carries its targets; what readers need afterwards is the outstanding entry,
which names the teardown's kind and binds the marker by its nonce and write identity
(`mqttCheckTeardownClaimRules` derives both from the entry the batch adds, and refuses a
claim whose marker is not the one it names).

The claim IS the close: claiming the record and discarding the generation are one act, so
no reader sees a marker whose discard is undecided, or a discard whose record is not
marked. The claim requires an authority serving exactly this generation under the
retirement's ownership; one serving another generation, or already closed, means another
teardown or acceptance owns the record (superseded), and an absent one is Inconsistent.
A rejection is resolved by re-reading both the record and the authority, never from the
error: our marker on the record is landed; the record at our base with the authority as
frozen is contention or our own batch in process, and the same frozen batch is re-sent;
the record at our base with the authority past it means the frozen batch can never land,
so it is recomposed ONCE against the fresh authority, which must still serve this
generation under the same ownership; the record past our base without our marker is a
supersession, and nothing is deleted.

A Clean Start makes its predecessor noncurrent in the handoff batch instead, with a
`handoff-discard` entry: the successor's record replaced the predecessor's, so there is no
marker to release and the entry is never pending.

**The release.** After the teardown's confirmed exact delete of the marked record
(`releaseTeardown`), `releaseTeardownEntry` records it with an authority-only,
lifecycle-scoped `teardown-release`: the one entry's `pending` becomes false and, with no
generation current, the lifecycle's `phase` becomes `closed`. It is idempotent and ends as
soon as the entry reads released, displaced or gone. A crash between the delete and the
release, or a release that does not land, leaves `pending` standing with the record
absent. The lifecycle sweep (`sweepLifecycles`) finishes it from that positive entry and
the record's absence, and a reopen discharges it in its own batch. Until it is recorded
the generation does not retire: the validator forbids a fenced generation with a pending
release.

**The successor displaces a marked record** (`internal/mqtt/sess_teardown_displace.go`)
instead of finishing the teardown inline when four facts are read: the record names only
this session's resources; the authority carries the marker's generation as outstanding
with this marker's release pending; the generation's closure stands; and the release gate
both teardown routes apply authorizes the release. The displacement's own batch arbitrates
it: the authority CAS that discharges the pending release and the record CAS at the
marker's sequence. A continuation that released the record first makes the record CAS fail
and the CONNECT re-drives; one that releases after it reads the release discharged as
displaced. Anything short of the four facts keeps the inline adoption.

### Where a generation stands

`mqttGenStanding` (`internal/mqtt/gen_standing.go`) classifies a generation against one
authority read: **current** (serving, `Gen` equal), **outstanding** (in `outstanding`,
with its teardown entry), **retired** (below `next_gen` and neither), or **unresolved**
(anything not Valid, or a lifecycle the authority has not reached). A generation of an
earlier lifecycle than the authority's, or of a client whose authority is absent, is
retired exactly when the registry shard says its lifecycle is. Noncurrency is monotone: no
transition makes a noncurrent generation current again. The readers:

- **The CONNECT restore.** An unmarked record is resumable only while its generation is
  current. No broker writer leaves an unmarked record of a noncurrent generation, because
  a teardown marks the record in the batch that makes it noncurrent; the store does, when
  a limit-evicted record revives after a restart (`docs/known-upstream-issues.md`,
  MAXMSGSPER-REVIVAL). Such a record is obsolete: it is not resumed and not torn down again
  (that would author a second discard of one generation); it alone is deleted at its exact
  sequence, with a warning, and the restore reads again. An authority that cannot be read
  refuses the CONNECT.
- **The inbound QoS 2 release classifier** (`internal/mqtt/qos2_retire_classify.go`). A
  PUBREL fans out only while the authority serves this incarnation's generation; a
  noncurrent one is refused with the hold released nonterminally and the client answered
  0x92, and an unreadable authority fails closed. The positive retired observation is
  memoized per (client, generation), because it is monotone.
- **The deleted-record retirement of a bound session** (`internal/mqtt/sess_gone_retire.go`;
  see "A deleted record is retired under a licence, not under its absence").
- **The orphan sweep's destruction licence** (`internal/mqtt/orphan_retire_proof.go`): the
  candidate generation reads outstanding or retired. See "Orphan reconciliation".
- **The record-absent create** refuses on an authority or registry shard it cannot read.

### The outcome scope

A transition's permanent outcome is `ob.txn.<idHash>.<scope>.<txn>`, and the scope says
which retirement reclaims it. A **generation scope** is the generation token, for a
transition whose business is one generation's records (admission, acquisition, advance,
provision, disposal, withdrawal, the floor, the custody and retained transitions, the
fences); it names the generation the members belong to, not the one the authority serves,
so old-generation cleanup under a successor is scoped to the old generation. A **lifecycle
scope** is `L.<L>`, two subject tokens, for a transition that changes lifecycle-level state:
the acceptance shapes, the bind, `accept-abandon`, the teardown claim and release, the
anchor transition and the retirement controls. Its one-character first token can never be
read as a 22-character generation token, so a generation's purge filter
`ob.*.<idHash>.<g>.>` never reaches a lifecycle-scoped outcome.

Each composer sets the attempt's scope explicitly, the handle carries it, and the outcome
body carries it too: a body whose scope differs from its subject's reads Corrupt. The write
boundary (`mqttCheckOutcomeScopeMembers`, `internal/mqtt/outcome_scope.go`) refuses a scope
whose lifecycle is not the authority's, a generation scope carrying a member of another
generation, and a lifecycle scope carrying a member of another lifecycle's generation (the
Clean Start's closing members are the predecessor's, of the same lifecycle).

### The write boundary's generation rules

`mqttCheckGenerationBoundary` (`internal/mqtt/generation_boundary.go`) states three rules
over the authority a transition CASes, so they hold for every kind rather than for the
kinds that remember them:

- a transition scoped to a generation needs that generation current, or outstanding at
  phase `open`: once retirement fences it, nothing more is written for it;
- a `retiring` lifecycle takes no transition: its last write was its retirement fence;
- **every noncurrent generation is a discarded one**: a transition that makes the
  predecessor's current generation noncurrent writes its closure and enrols it outstanding
  in the same batch. A preserving close is unrepresentable, and the closure and the
  retirement request carry no discard disposition.

The two authority-free kinds (`advance-exchange`, `release-holds`) write no authority and
are fenced by terminal state instead: each of their batches carries a mandatory member at
a nonzero expectation on a record of the generation that retirement leaves terminal or
deleted (the exchange; the changed live resource or unresolved duty), and none can be
composed fresh from a terminal exchange, an ended resource or a terminal duty.

**A generation's own evidence records are fenced the same way.** The completion
certificate `done` (while the generation is outstanding at `open`) and affine readiness
`rdy` (while it is current or outstanding at `open`) are created by `createFencedGenRecord`
in a batch with the authority rewritten unchanged at the sequence it was read: no revision
moves, a fenced or retired generation or a retiring lifecycle refuses the write, a writer
paused across any authority write is refused by the CAS, and an authority that moved under
it is retried, bounded. **The connection-close certificate `cert` is deliberately not
fenced**: it is written at every connection close, and rewriting even an unchanged authority
advances its sequence, which made every takeover's acceptance re-drive. It stays a
create-only store, as before. A certificate grants no ownership and no completion (the
release gate reads `done`), and token clearance needs the exact client, epoch, generation,
run and connection plus the action and register checks, so a late certificate cannot
revive retired work or clear a successor's tokens; the residual is in
`docs/CONFORMANCE.md`.

### Aborts are fenced, and admitted

`abortTransition` (`internal/mqtt/outbound_transition.go`) writes the ABORTED outcome
create-only in a batch with the authority rewritten unchanged at the sequence it read, and
applies `mqttCheckGenerationBoundary` first: a fresh abort of a fenced or retired scope, or
of a retiring lifecycle, is refused by the rules, and an abort paused across any authority
write is refused by the CAS. Without the fence a delayed abort landing after its
generation's purge would recreate a reclaimed outcome subject, and a committed attempt
would then read never-landed. The body is rewritten as read, so no resolver sees a
transition; an authority that moved under the abort while its outcome subject is still
empty is contention, re-read and retried through the fence each time, four attempts in all
(`mqttAuthorityFenceAttempts`); a taken outcome subject is the answer and ends it.

**A stale attempt needs no abort.** An attempt's batch carries the authority at the
sequence its transition was composed against, and stream sequences only grow, so once the
authority stands past that sequence the batch can never be applied. The resolver reads the
authority first, the outcome second and the authority again last
(`provedNeverLandedBySequence`): an outcome absent after an authority read past the expected
sequence, in a scope that both authority reads show positively live (the standing
lifecycle's, its generation current or outstanding and open), is never-landed, proved
without a write. Read in the other order, a batch landing between the two reads would
itself move the authority; and "not retired" would not do for the last read, since a fenced
or bounded scope may have purged the outcome without having retired yet. A scope that is
not positively live leaves the attempt to the abort and its classification, as before.
The proof matters because the abort is fenced
beside the authority: every abort rewrites it, so settling a stale attempt by abort would
defeat any attempt composed against it meanwhile, and two contending loops of one session
(the admission or acquisition batches of two subscriptions) could keep each other's
attempts stale for as long as their timing stayed in step. An attempt with no expected
authority sequence (authority-free, a creation, or an unknown expectation, all recorded as
zero) is still settled by the abort ([issue #133](https://github.com/nberlee/mqtt-nats-broker/issues/133)).

Every abort attempt, each retry included, is admitted by its holder's own admission,
asked before the attempt; a foreground holder passes none, because it must not wait on its
own announcement, and a refusal (`errMQTTAbortNotAdmitted`) leaves the attempt unresolved
for the holder's retry. An unresolved failed attempt needs no abort when the sequence proof
completes; any other (its authority still standing as expected, an outcome or authority
read that cannot be answered, a zero expectation) may require an abort authority write.
Background abort attempts yield to announced foreground work, so settlement and release
of associated local resources may be delayed under sustained foreground load.
Pending handles retain a retry owner. Admission does not revoke already-admitted requests
or exclude remote writers.

**RETIRED is a verdict of its own.** `classifyAgainstOutcome` answers
`mqttTransitionRetired` for an outcome that is absent in a positively retired scope: a
generation scope whose generation reads retired, or a lifecycle scope whose lifecycle the
registry reads RETIRED. Within a live scope no outcome is ever deleted, so absence there
is Unresolved unless the sequence proof above concludes never-landed. RETIRED says the
scope's work is terminal and no
publication for it can land; it says nothing about whether this attempt committed, so no
holder reads it as landed, superseded or never-landed. Each holder drops the handle from
the set holding it, reports it decided where it returns a decision, and takes neither
consequence: no landing, no never-landed release or re-offer, no retry. Custody drops a
retired attempt without re-offering it (`attemptRetired`); withdrawal, tombstoning and the
pending fence map RETIRED to their unresolved arm, because RETIRED is no deletion licence;
rematerialization disposes of the candidate it already published and stops.

**Readers that would draw a historical conclusion from a purge** get a disposition of their
own. `classifyExchangeAbsence` checks retirement first and answers `mqttAbsenceRetired`,
distinct from an ending the floor proved, so admission continuity retires without a NAK
and rematerialization stops. `classifyTeardownGeneration` answers
`mqttTeardownOwnerObsolete` for a retired generation whose closure and ledger are gone: it
transfers every target and deletes nothing, never the vacuous "nothing admitted" branch,
and it withholds while the generation is fenced or bounded or its authority unreadable.
Vacuous needs positive standing that the records can still stand (current, or outstanding
and open): an unresolved standing, as a lifecycle whose retirement purged the authority but
not yet completed its registry entry reads, or an unreadable registry, withholds too.

### Generation retirement

A noncurrent generation whose work is finished is reclaimed by three lifecycle-scoped,
authority-only controls of one kind, `retire-generation`
(`internal/mqtt/generation_retirement.go`), each moving ONE outstanding entry ONE step and
leaving every other byte of the authority unchanged:

1. **fenced** (`open` to `fenced`). The licence is read from the store at the write
   boundary (`checkGenerationFenceLicence`): the generation's completion certificate stands
   and its recovery root no longer names it. That its teardown release landed is the
   validator's own rule. From here the boundary refuses everything scoped to the
   generation, commits and aborts alike.
2. **bounded** (`fenced` to `bounded`), recording `bound`: the stream's last sequence, read
   after the fence committed, so every record of the generation lies at or below it.
3. **purge**, then **removed**. The generation's filters `ob.*.<idHash>.<g>`,
   `ob.*.<idHash>.<g>.>` (the closure, ledger, completion certificate, readiness and binding
   record; the duties, resources, exchanges, actions, close certificates, material,
   canonical PUBRELs and generation-scoped outcomes) and its shared ledger
   `shl.<idHash>.<g>` are purged below `bound + 1`; then the entry is removed. Generation
   identities are never reissued, so no successor record matches a filter, and `own`,
   `grp`, the registry, the directory and every lifecycle-scoped outcome match none.

Each control's ambiguity resolves from the monotone phase it sets: a driver that cannot tell
whether its step landed re-reads the authority and continues from the phase it finds. The
completion proof before the fence (the certificate, a retired root, the release landed)
means a paused reader that resumes after the purge and observes absence reaches a true
conclusion about obsolete work; the dispositions above keep it from reaching one about
history.

**The drivers.** The recovery visit that retires the generation's root continues into
`retireGeneration` under the same budget, each authority write admitted by
`admitRecoveryAttempt`; the root's deletion is waited for, because it licenses the fence.
What that visit does not finish (a release still pending, an announcement, a crash) the
lifecycle sweep finishes from the phase the authority records.

### Lifecycle retirement

A lifecycle is retirable when one Valid authority read shows it `closed`, no generation
current, nothing pending, nothing outstanding and no anchor
(`internal/mqtt/lifecycle_retirement.go`):

1. **fenced**, one batch: the authority to phase `retiring` and the registry shard moving
   the client from `active` to `retiring{L, fenced}`. The boundary compares the registry
   member byte for byte with the stored shard plus exactly this move
   (`checkRetireLifecycleRegistry`). It is the authority's **last write**: every later
   transition of a retiring authority is refused, a creation is refused while
   `retiring[h]` stands, and every other writer for the client is fenced by having no
   generation current or outstanding and no record.
2. **bounded**, registry-only: `bound` is the stream's last sequence read after the fence.
3. **purge** the client's filters `ob.*.<idHash>` and `ob.*.<idHash>.>` (the authority and
   every lifecycle-scoped outcome included) and `shl.<idHash>.>` below `bound + 1`. Name
   ownership (`ob.own.<stream>.<name>`), the registry (`ob.lreg.<shard>`), the recovery
   directory (`ob.root.<shard>.<ord>`) and the group records carry no client-hash token
   and are reached by none.
4. **complete**, registry-only: `retiring[h]` removed. The lifecycle then reads RETIRED, and
   the client's next CONNECT is a creation under a new lifecycle.

A crash leaves `retiring[h]`, which the sweep completes from its phase. A stale reclaimer
purges only below its immutable bound, which precedes every successor write, because a
successor is admitted only once the entry is gone.

**The lifecycle sweep** (`sweepLifecycles`) runs on the session-expiry ticker after the
orphan sweep. It walks the authorities and, for each, abandons an acceptance that never
bound, drives every finished generation to retirement and retires the lifecycle once
nothing is left; then it reads all 64 registry shards and completes every entry a crash
left retiring. Each authority write it makes is admitted only while the client has no
announced foreground work (`admitForegroundOrIdle`); a refused one waits for the next pass.

**The lifecycle drive is also kicked** (`kickLifecycleRetirement`), because the sweep runs
every 15 minutes and a generation can finish its work with no other prompt driver: its
recovery visit certifies it and deletes its root while its teardown release is still
pending, finds it not yet retirable, and does not come back; and a reopen or displacement
acceptance discharges earlier generations' pending releases in its own batch. A client
reconnecting faster than the sweep runs (a test suite, a flapping device) would fill its
32 generation slots that way and have every further CONNECT refused. So a landed teardown
release and a landed reopen or displacement each kick one drive of that client's lifecycle,
the sweep's per-client body (`driveLifecycleRetirement`) without the abandonment and
without the lifecycle's own retirement, which stays the sweep's: fencing a whole lifecycle
refuses the client's CONNECTs until its registry entry completes, right for a client long
gone and wrong right after an ordinary disconnect. The drive is single-flight per client,
a registered actor that waits for the client's announced foreground work to clear before
every authority attempt (`admitForegroundOrWait`), so the CONNECT that kicked it finishes
first. An acceptance that would still exceed the slots is
refused at composition, with its reason.

### The shared acquisition ledger is lazy

A generation's shared ledger `shl.<idHash>.<g>` exists only once the generation acquired
(`internal/mqtt/shared_ledger_fence.go`). The first acquisition **installs** it, over
absence, in a batch that also sets the authority's `gen_acqs`, and then joins as every join
does; the discard copies the bit into the outstanding entry's `acqs`. Every
ledger-carrying shared batch carries the authority as read (a fence member, no revision
moved): an installation or a join needs the generation current and serving under the
tenure of the lifecycle's current acceptance, and a bump, close, release or seal needs it
current or outstanding at `open`. So an absent ledger means "never acquired" exactly when
the authority says so, and no ledger can appear once the authority stops serving the
generation. A CONNECT projects its tenure only onto a ledger that stands. A seal over
absence is refused at the boundary, and the seal and the closing's completion read an
absent ledger as complete exactly when `acqs` is false. The inventory ledger `ob.led` is not
lazy: every closing seals it, an empty one included, because a recovery root retires only
over a sealed ledger.


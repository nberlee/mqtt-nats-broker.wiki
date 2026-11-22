## A group durable is held by arbitration, not counted by a scan

The two sections above establish that a group durable is *present and canonical* and that
this broker still *owns* the membership. Neither says when a durable may be
**destroyed**. That decision is an arbitration on records, never the answer of a scan over
session records, and a group consumer is deleted only through it. This section is the
mechanism; the release paths are below.

**Two record classes in `$MQTT.shared.`, one verdict list in the session record.**

| fact | instrument |
|---|---|
| which PHYSICAL consumer a logical group uses, how many acquisitions hold it, which retired incarnations still owe a deletion | one **group record** per group, `$MQTT.shared.grp.<qkey>`, CAS-arbitrated, never deleted |
| which acquisitions THIS session generation holds, and whether the generation is closed to new ones | one **acquisition ledger** per session generation, `$MQTT.shared.shl.<idHash>.<gen>`, sealed by the closing, permanent |
| which acquisitions this session has durably decided to RELEASE and not yet confirmed released | `AcqReleases` in the session record, written by the record transaction that removes the membership or cancels an uncommitted join |

A join or a leave commits its group member and its ledger member together in one atomic
batch, and the session record is not in that batch. The two once lived on different
streams, and a JetStream atomic batch is per stream; they share `$MQTT_sess` since
2026-11-09, but the protocol keeps the separation. The answer to that is a division of
authority: **the record CAS on `$MQTT_sess` arbitrates every
DISPOSITION** — the commit of an acquisition to a session, its removal, its cancellation —
while **the ledger CAS arbitrates every ACQUISITION and its release**, and the two are joined
by identity (the acquisition nonce) rather than by atomicity. Both classes live under the
[issue #107](https://github.com/nberlee/mqtt-nats-broker/issues/107) prefix
(`MaxMsgsPer: 1`, `AllowAtomicPublish`), so every register walk already skips
them; their class tokens `grp` and `shl` are not obligation classes, so an authority
transition carrying one is refused as a class this broker does not write.

The **group record** is `{epoch, group, live: {inc, holders} | null, retiring: [...],
next}`. `live` names the incarnation currently served and how many acquisitions hold it,
and `live != null ⇔ live.holders ≥ 1` is a validator rule. `retiring` lists incarnations
whose consumer deletion is OWED; an entry is removed only by the CAS that follows a
classified deletion outcome (removed or gone), and the list is bounded at
`mqttSharedRetiringMax`. `next` is a monotone ordinal counter: incarnations are `1, 2, 3,
…` per group and never reused, so **retirement is a derivation from one record's
contents** — `k < next`, `k != live.inc`, `k ∉ retiring` means `k` passed through live →
retiring → deleted, because no other path advances `next` past `k` — and never an
inference from a consumer not being found. `live` is the one legal null in this
mechanism's records: "nobody holds an incarnation" is a positive state the record has to
be able to say. An empty `retiring` is written as `[]`; a null list is refused by the
decoder and by the write boundary, because a nil slice marshals as null and the two must
not be conflated.

The **acquisition ledger** is `{epoch, id, gen, state: open | sealed, tenure: {seq, id},
acqs: [{group, inc, acq}, ...], closed: [acq, ...]}`. `closed` names the listed acquisitions
closed to new dependencies, the first step of an open ledger's release (7e, "The release
fence"); it is a subset of `acqs`, written as `[]` when empty. `acqs` are exactly the
acquisitions the generation currently holds, no history: a join appends one and a release
removes one, each in the batch that moves the group count, which is what makes the count
exact by construction (**count discipline**: the group's `holders` delta equals the
ledger's entry delta in the same batch, +1 for a join, −1 for a release, 0 otherwise). The
count can only move together with the entry that IS the thing counted.

**The tenure is which CONNECT of this generation may acquire, and it is ordered.** A resume
preserves the generation, so two brokers may legitimately hold one generation at once; the
record CAS decides which of them owns the SESSION, and no `$MQTT_sess` write reaches
`$MQTT.shared.`. The tenure carries that decision onto the ledger, and it is the acceptance's
ONE tenure ([issue #107](https://github.com/nberlee/mqtt-nats-broker/issues/107)
8b): `id` is the outbound authority tenure the acceptance installed, and `seq` is the
acceptance's ordinal in its lifecycle plus one (`mintAcceptanceTenure` reads it from the
authority's current acceptance, and refuses when that is no longer this CONNECT's), and
never the session record's sequence, a slot every later save advances. A later
acceptance of the lifecycle has a higher ordinal, which is the order the rule below needs.
Every acceptance whose generation has a ledger installs its tenure after its accept batch
and before it reconciles or serves, and a generation's first acquisition installs the
ledger over absence (see "The shared acquisition ledger is lazy"), under the
**non-regression rule**, enforced at the write boundary against the prior ledger:

| prior ledger | installation of `T` |
|---|---|
| absent | create-only `open(G, T, [])` |
| `open(G, T')`, `T'.seq < T.seq` | CAS: `tenure = T`, `acqs` preserved verbatim |
| `open(G, T)` | already installed; nothing written |
| `open(G, T'')`, `T''.seq > T.seq` | REFUSED: this CONNECT is superseded and is refused before its CONNACK; a tenure never downgrades |
| `sealed(G)` | REFUSED: the generation is closing and is never reopened |

The installation over absence is the ONLY creator of a ledger: a JOIN over an absent
ledger is refused by the composer and by the write boundary, and an exhausted
acquisition's abort fences only an existing ledger (it reads an absent one as unresolved
and never recreates it). The installation and every join carry the authority, which must
serve the generation under the tenure of the lifecycle's current acceptance, so a
connection whose acceptance was superseded cannot create or join a ledger behind a
successor's back, and a delayed acceptance whose successor already installed learns at
its own installation that it is superseded. Every JOIN and every FENCE is composed under
a tenure and names it, and the boundary refuses composing one whose prior ledger carries
a different tenure. An acquisition attempt and every retry of it keep their original
`(gen, tenure, acq)`; a successor tenure preserves committed acquisitions and executes
their release verdicts but never reissues an old acquisition under its own tenure — a
future acquisition of the same key mints a fresh nonce. RELEASES are exempt from tenure
equality: their authority is a committed verdict or the seal, they remove exactly the
named entry and preserve the standing tenure, and concurrent executors converge through
the CAS. The SEAL is authorized by the teardown claim, not by tenure, and no join, fence
or installation undoes it. Cost, stated: one authority read for the tenure on the critical
path of every CONNECT, one `$MQTT.shared.` installation on it for a generation whose
ledger stands, and one ledger subject per generation that acquired, purged when that
generation retires.

**`sealed` is the generation fence, and it is permanent.** A ledger reads `open` while
its generation is live and `sealed` once its closing has begun; after the closing has
released every entry it reads `sealed` with `acqs == []` and stays there for the recovery
epoch. A stale actor of the generation composing a join against any earlier sequence, or
against absence, is refused for ever, because the subject is occupied and has moved.
Nothing reclaims it, on the ground "Storage this mechanism accepts" gives for closures
and outcomes: there is no proof that every delayed caller has stopped referring to it,
and an expiry would rebuild the inference from absence this mechanism removes.

**Names carry the physical incarnation; the queue keeps the logical group.** The durable
is `$MQTT_SHARED_<qkey>_<inc>` and its deliver subject `$MQTT.qsub.<qkey>_<inc>` — one
token, because `$MQTT.qsub.*` is what the reserved-namespace table and the
service-connection ACL carry, and a two-token suffix would be denied under a `.*`
permission. The queue group stays `$mqttshare.<qkey>`, the LOGICAL identity an
authorization decision recovers from a group durable by parsing `<qkey>_<inc>` and
deriving the queue from `<qkey>` alone. Members of one logical group are always on the
same live incarnation, because `live` changes only when `holders` reaches zero, so the
queue group still load-balances exactly one physical consumer's deliveries.
`mqttSharedGroupNamesFor(key, membership)` is the ONE derivation of the names a key
reaches, from the membership's own acquisition references; `mqttSharedDurablesFor` and
`mqttSharedOwnsDurable` project off it, and nothing else derives a name.

**Invariant I-NAME, the protected interval: while an acquisition on incarnation `X` is
listed by any ledger, no retirement authorization for `X` can exist, and an authorized
delete of an older incarnation can never target `X`'s successor.** A delete is issued
only for an incarnation in `retiring` or derived retired; `X` enters `retiring` only by
the release batch that takes `live.holders` from 1 to 0, which count discipline binds to
the removal of the last listed entry; a join names the incarnation from the group record
it CASes against, so it never joins a retiring or retired one; and a delete for `X`
issued before a join means the join saw `live = null` or `live = Y` and mounted or joined
a fresh incarnation with its own name and deliver subject. This is not perpetual immunity
— `X` is deleted when its last holder leaves, and a disposition by another tenure of the
same generation or by its closing can release a freshly listed acquisition between the
membership save and the consumer create; then the session record has moved, the joiner's
own save or the
[issue #79](https://github.com/nberlee/mqtt-nats-broker/issues/79)/
[issue #80](https://github.com/nberlee/mqtt-nats-broker/issues/80) ownership
write that follows every join is refused, and
nothing is served on that connection. What the interval guarantees is that a delete racing
our own live join cannot reach our consumer, so no verify-create follows the subscribe.

**The membership stops being a holder registry.** `SharedSubs` carries, per key, `{qos,
main: {inc, acq}[, up: {inc, acq}]}` — the session's own configuration plus its acquisition
references, `up` being the level-up companion a `foo.>` filter acquires on the parent group.
A session entry alone authorizes neither serving nor recreating; its absence authorizes no
release; a ledger entry may exist before the session entry commits; release requires durable
settlement of the acquisition, never a comparison of two snapshots. A record whose
`shared_subs` values are the old numeric QoS is a shape this broker no longer writes and is
**refused** at every ingress that reads a record — the CONNECT restore, both expiry paths,
the orphan sweeps, the shared record validator — and `mqttValidateRecordAffinePair` refuses
a membership whose references are malformed, a `foo.>` key without `up` or a `foo` key with
one. No migration, no legacy reader (compatibility boundary).

**An acquisition is made once per key and reused thereafter.** Three arms, decided by the
session's in-memory membership for the key, which the record mirrors:

| arm | when | acquisition |
|---|---|---|
| acquire | the key has no membership — a fresh SUBSCRIBE, or the first occurrence of a key in a packet | J1 mints the nonce, J2 writes the membership |
| refresh | the key has a membership and a live delivery subscription — a re-SUBSCRIBE, a QoS or option change, a duplicate filter later in one packet | none: the membership is rewritten with the packet's QoS and options and its references verbatim |
| restore | the key has a membership and no live subscription — a CONNECT resume | none: the resume validates the references (below); recreating an absent consumer materializes the SAME incarnation and adds no acquisition |

**The join protocol** (`processSubs`, acquire arm): **J0** admits the WHOLE filter ahead of
any reservation — the charge ceiling `tmaxack + Σ maxAckPending` over every consumer the
filter needs and the session is not already charged for, so one remaining charge refuses a
`foo.>` filter before either of its acquisitions, and the ledger bound. **J1** acquires on
`$MQTT.shared.`, once per consumer the filter needs, composed under this CONNECT's tenure:
one batch that appends the acquisition to the ledger (CAS at the read sequence, requiring
`open(G, T)`; a generation's first acquisition installs the ledger just before) and moves
the group (`holders+1` on the live
incarnation, or `live = {next, 1}, next+1` when nobody holds one, finishing `retiring`
entries inline first when the list is full). **J2** is today's eager membership save under
the record CAS, carrying the references; it still PRECEDES the consumer create, so a restore
after a crash here finds an authoritatively absent consumer and repairs it, and a rollback
finds the acquisition it must release. **J2 is the DISPOSITION of the acquisition**: it
commits it to this session under the record CAS, which is what arbitrates it against a
cancellation by another tenure — the two contend for the same record sequence and exactly
one lands. **J3** creates `$MQTT_SHARED_<qkey>_<inc>` idempotently after the
`InactiveThreshold` check, reached only through a landed J2. **J4** subscribes the deliver
subject in the logical queue. The
[issue #79](https://github.com/nberlee/mqtt-nats-broker/issues/79)/
[issue #80](https://github.com/nberlee/mqtt-nats-broker/issues/80) classified
ownership write and the transmission
gate are unchanged.

**J1's settlement loop keeps ONE acquisition identity throughout, and acquisition and
disposition never interleave.** A CAS rejection or a lost acknowledgement re-reads both
records: listed under our tenure ⇒ landed, continue; `open(G, T)` at a sequence past
every one an attempt was composed against and unlisted ⇒ every issued attempt is
excluded, re-attempt the IDENTICAL batch (the only branch that re-appends, reached only
while no disposition of the acquisition has begun); sequence unchanged, or absent after a
first-ever attempt ⇒ the batch may still be in flight, re-attempt at the same expectation
so at most one lands; another tenure ⇒ this CONNECT is superseded in `$MQTT.shared.`,
the filter fails, no fence and no retry (a stale tenure never acquires again); `sealed` ⇒
the generation is closing, the filter fails. Bounded at `mqttSharedAcquireAttempts`.
**Exhausting it fails the filter and enters abort settlement, after which no attempt of
that acquisition is ever issued again.** The abort needs a fence that EXISTS ("An
ambiguous transition is decided by a record that EXISTS"): over a present ledger under
our tenure a **bump**, a byte-identical body CASed at the observed sequence; over absence
the **init fence**, create-only `open(G, T, [])`; under another tenure or a seal no
fence, because the successor's installation or the seal already excludes every attempt of
ours. Then the abort table over the re-read ledger: unlisted past every issued attempt ⇒
settled, the filter fails; listed under our tenure ⇒ an attempt landed after all, so a
release verdict is written into the session record and executed, exactly as a failed
membership save is compensated; another tenure or a seal ⇒ the successor or the closing
owns the release, nothing written here. A refused fence is not settlement: it means the
subject moved or exists, and only the re-read decides.

**The release protocol is a VERDICT, then an EXECUTION, and the order is the
recoverability.** The record transaction that removes a membership — UNSUBSCRIBE's
removal, the 3.1.1 forced leave's aggregate write, a failed filter's compensation, a
SUBSCRIBE rollback's restoration of the pre-packet membership, a resume's cancellation of
an uncommitted join — writes the released acquisitions into `AcqReleases` under the
record CAS. That is what makes the release RECOVERABLE (a crash after it leaves a verdict
any later reader executes) and ARBITRATED (a tenure that has lost the record cannot write
it). The execution, **L1**, is one batch per acquisition: ledger CAS removing exactly
that entry, group CAS `holders−1`, and when that reaches zero `live = null` and `retiring
+= [inc]`. Every member carries a nonzero expectation, so an ambiguous or rejected L1 is
settled by re-attempting at the observed sequences and is SETTLED when the re-read ledger
no longer lists the acquisition — sound because the only writers that remove an entry are
executors of its own verdict and the closing after it sealed. **L2** follows when L1
moved the incarnation into `retiring`: `CONSUMER.DELETE $MQTT_SHARED_<qkey>_<inc>`,
classified removed / gone / ambiguous exactly as the affine executor classifies a delete,
then the group CAS removing the entry; ambiguous stops there and leaves the entry
standing for the sweep. The entry is the durable marker of unfinished reclamation, and
`retiring(X)`'s duty survives the move to `live(Y)` because it is a member of a record a
later join mutates but never clears. Once settled, the next record save drops the
verdict, on the positive fact that the ledger no longer lists it — never on a failure to
find it. Any broker that reads a record may EXECUTE its verdicts, because L1's CAS on the
exact entry makes concurrent executors converge (one lands, the others read it unlisted
and stop); only the record's owner may WRITE or CLEAR one.

**Three settlement questions, three answers, and an unreadable ledger is inconclusive for
all of them.** Is a release settled? — the ledger, read after our batch or its refusal, does
not list the acquisition. Did a join attempt land? — the settlement table above, which never
reads "unlisted" as landed and never re-appends once disposition has begun. Is a closing
complete? — the ledger reads `sealed` with `acqs == []`. A listed entry for incarnation `inc`
while the group reads `live == null || live.inc != inc` is a contradiction count discipline
forbids, and is REFUSED with a diagnostic; nothing is released or deleted on it.

**The closing fence is a production write in the teardown, on both routes, through ONE
closing driver** (`closeRetiringGeneration`,
[issue #107](https://github.com/nberlee/mqtt-nats-broker/issues/107) 8b) — and,
for a clean-start handoff,
which has no teardown of its predecessor, in the recovery executor under the discarding
closure (7e; "A discarded generation retires through its recovery owner"). A T3 release
from a sealed ledger runs no release fence ("The release fence"). Between the teardown
claim and `deleteTeardownTargets`, composed from the RETIRING generation captured before
the reset (`clear()` re-mints `sess.gen` before its deletions), the teardown runs **T2 —
seal**: CAS `open(G, ·) → sealed(G)` preserving `acqs` and whatever tenure stands; a
standing seal reads as already sealed. A generation that never acquired has no ledger
(the ledger is lazy, see "The shared acquisition ledger is lazy") and nothing to seal: an
absent ledger is complete when the authority says the generation never acquired, and is
an inconsistency, never sealed over, when it says it did. From here no join for the
generation can land and no installation can reopen it. **T3** releases every listed
acquisition (L1 and L2 per entry, skipping none;
an entry whose group record cannot be read is skipped and reported). **T4**, the shared
closing gate, requires the ledger to read `sealed` with `acqs == []` and withholds
`releaseTeardown` on anything else — a gate of its own, evaluated independently of the
[issue #107](https://github.com/nberlee/mqtt-nats-broker/issues/107) release
gate's vacuous arm. Seal versus a concurrent tenure installation, both
orders: the seal lands first ⇒ the installation and its CONNECT are refused; the
installation lands first ⇒ the seal's CAS is refused, the closing re-reads and seals
what the installation preserved, and T3 releases it. A crash anywhere in T2–T3 leaves
the record MARKED and the adoption repeats T2–T3 from the ledger; a join whose save
races the teardown claim on `$MQTT_sess` is refused by the claim's CAS, its compensation
is refused too, and it then finds the seal and discharges its local state only, the
closing owning the release of whatever the ledger lists. Shared durables are not enrolled
into the closure and the retirement descriptor carries no shared field; the closure's own
sealed-ledger member (`mqttSealGenLedgerMember`) does not depend on shared state. The
driver runs the generation's discarding closure (the
ADMISSION fence) first and the seal (the JOIN fence) second, and the seal runs only
under the licence described in "One tenure and one closing driver
([issue #107](https://github.com/nberlee/mqtt-nats-broker/issues/107) 8b)": the seal
stays its own record, so the exclusion of delayed writes to the ledger subject is
preserved and is never replaced by a lookup of the closure.

**A competing closer's seal or release is the closing's own**
([issue #178](https://github.com/nberlee/mqtt-nats-broker/issues/178)). One discarded
generation has several closers writing the same target states: the inline teardown, the
recovery visit it kicks, the periodic pass, a peer's pass and the orphan sweep's adoption.
A standing seal reads as already sealed and an unlisted acquisition as released, so the loser
settles by the re-read that sees the winner. On a clustered stream that re-read cannot see
the winner while its proposal is in process: JetStream answers the loser's CAS with 10164
until the entry is applied, and the ledger still reads as it was. So a refusal for
contention alone — the store's 10071 or 10164, or the write boundary's stale prior — spends
no settlement attempt; it waits the authority-contention backoff and re-reads, within ONE
allowance per closing (the JS API timeout, five seconds) shared by the seal and every release
episode. The allowance is this broker's patience, not a bound on the store, since a timed-out
request abandons its reply and not its write: once it is spent, contention counts again, the
four counted attempts end the episode, and a closing that ends unsettled leaves the record
marked for the adoption as before. Only the closing has the allowance; the verdict executors
on a client's path keep their counted episodes. On the clean close the gate is
released before the shared closing, so no CONNECT waits on it; the expiry route and an
adopted teardown hold the client's gate across it, so a CONNECT for that client ID can wait
up to the allowance longer, and only while a competitor's write is in process.

**CONNECT restore and resume run every destructive act from a VERDICT, never from a
snapshot**, because two brokers may legitimately resume one generation. After the accept
batch lands (the tenure is ordered by the authority's current acceptance,
[issue #107](https://github.com/nberlee/mqtt-nats-broker/issues/107) 8b), the
resume (1) installs its tenure, on a ledger that stands, per
the table above, refusing the CONNECT before the CONNACK when superseded or sealed; (2)
executes the verdicts the record carries; (3) reconciles the ledger AS THE INSTALLATION
LEFT IT: an acquisition listed that neither `SharedSubs` nor `AcqReleases` names is an
uncommitted join — a crash between J1 and J2, or a stale tenure's J1 whose J2 cannot land
now — and is CANCELLED by a record write, not a ledger write: since the installation
follows the accept save, the cancellation cannot ride that save, so it is a SUBSEQUENT
record CAS writing the acquisition into `AcqReleases`, and it precedes any execution;
exactly one of that cancellation and the originator's J2 lands, both being CASes on one
record sequence, and a record acquisition the ledger does not list is impossible by
construction and refuses the CONNECT; (4) checks group consistency — every committed
acquisition's `inc` equals its group's `live.inc`, anything else refusing the CONNECT —
and keeps the REPAIRABLE arm for a committed acquisition whose consumer is
authoritatively absent: recreate by idempotent create, after the `InactiveThreshold`
check that guards every materialization. Release authority is the committed verdict,
never "the broker that minted the nonce": a restored membership may carry an acquisition
another broker minted, and it is this session's by the record that names it.

**The orphan sweep obtains retirement AUTHORITY from the group record, and executes
verdicts.** For each `$MQTT_SHARED_` consumer older than the grace window it reads the
group record and classifies the ordinal: the old shape without an ordinal is REFUSED and
retained with a warning (a persisted shape this broker no longer writes, never migrated);
a group record unreadable or absent RETAINS the consumer (a consumer is created only
after its J1 landed, so an absent record attributes nothing and licenses nothing); the
live incarnation is retained; a retiring one gets L2; a derived-retired one — the delayed
`CONSUMER.CREATE` that landed after retirement — is deleted under the record's authority.
A second pass walks the group records and finishes any `retiring` entry a leaver's crash
left inside L2. A **third pass of its own** — not an arm of the consumer sweep, whose "no
candidates" early exit must not suppress it — walks the session records and executes the
release verdicts they carry, connected or not (`DisconnectedAt` is irrelevant: the
verdict IS the release authority, and a hard crash leaves `DisconnectedAt == 0` on a
record nothing else revisits when the session never expires), once a verdict has been
STABLY OBSERVED, the same verdicts on two consecutive passes whatever the record's
sequence did meanwhile (7e: a connected session's unrelated saves move it on every pass).
The sweep never writes the record; the owner clears the verdict on its next save. All
passes act only on records they read, exhaustion of a walk authorizes nothing, and neither
`$MQTT.shared.` class is ever deleted.

**One writer, seven batch shapes, every rule at the write boundary.**
`commitSharedLifecycleBatch` frames every batch through `newAtomicBatchRequest` and
validates it first against the PRIOR records it was composed from, compared with the
store before sending, so every rule is about stored state: **join** (group + ledger,
under a tenure, exactly one entry added, the group moved by one on the live incarnation
or mounted at `next`), **release** (group + ledger, any tenure, exactly one entry
removed, the count down one, `live = null` and `retiring += inc` at zero), **tenure
installation** (ledger alone, the non-regression table), **seal** (ledger alone, `acqs`
and tenure preserved verbatim; a seal over absence is refused), **retirement
completion** (group alone, exactly one `retiring` entry removed), **bump** (ledger alone,
our tenure only, body byte-identical at the observed sequence), **init fence** (ledger
alone, create-only `open(G, T, [])`); a join that would mount with a full `retiring` list
is refused before anything is sent. Common rules: `tenure.seq` never decreases and
changes only by an installation; stream confinement to the two class prefixes; each
subject once; count discipline; `live != null ⇔ holders ≥ 1`; `next` monotone; a ledger's
`gen` equals its subject's; both bounds; every body carries the account's recovery epoch
and agrees with its subject; a nonzero expectation wherever a prior record exists and
create-only only over absence; no null list in either class. Decoders follow the
[issue #107](https://github.com/nberlee/mqtt-nats-broker/issues/107)
closed-schema rule, and the ledger state enum numbers from 1 so a missing member never
decodes as the permissive value.

**Storage this mechanism accepts.** One fixed-size group record per logical group ever
created in the epoch, never deleted within it; one ledger per session generation that
acquired, kept until that generation retires (a generation that never acquired has none,
and its teardown writes no seal); and, for a generation whose ledger stands, one
`$MQTT.shared.` installation on the critical path of every CONNECT that resumes it.

**What remains, stated in `docs/CONFORMANCE.md`.** A delayed `CONSUMER.CREATE` for a
retired incarnation exists until the orphan sweep's grace window; a `retiring` entry
whose delete was ambiguous waits for the sweep; a release verdict left by a crash is
executed by the next resume or by the verdict pass after two stable observations, during
which the consumer stays alive; and ONE client-visible refusal — a join that must mount a
new incarnation while the group's `retiring` list is full fails its filter (retryable),
reachable only after sixteen consecutive ambiguous retirements of one group.


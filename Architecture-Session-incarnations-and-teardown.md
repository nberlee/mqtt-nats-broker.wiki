## Session incarnations and teardown

A client ID hashes to a stable token, but the hash is reused: a clean start, a session
expiry and a takeover-discard each destroy one session and let a later one adopt the
same hash. A deterministic name is therefore **not an identity**, and a resource named
from the hash alone could be deleted by a teardown issued by a superseded broker just
after a fresh session had created it.

**Incarnation generations** (`internal/mqtt/sess_incarnation.go`) fix that
structurally. Each session carries a persisted generation (record field `gen`) that
scopes every otherwise-hash-only name: the PUBREL durable, its `$MQTT_out` subject
and its delivery subject; the `$MQTT_qos2in` hold subjects and the filters a
discard purges; and the outbound records. It is installed by the acceptance that
creates the session, by a Clean Start and by a reopen, each taking the lifecycle's next
generation (see "Lifecycles and generations" below), and `clear()`, which every discard
path runs, resets the object to an unaccepted placeholder until its next acceptance; a
plain reconnect or resume **preserves** it, because a resumed session must still
find its own PUBRELs, QoS 2 holds and Will. The invariant this buys is exactly one
thing: a late delete from a retired incarnation cannot name a FRESH incarnation's
resources. It does not establish that no live resource exists under the retiring
generation — a resume preserves the generation, so a peer may still be serving it. Where a
late removal had to be made safe against that peer, the bound came from the removal rather
than the name: on `$MQTT_qos2in` every hold purge carries the highest sequence its remover
could prove it was entitled to destroy
([issue #66](https://github.com/nberlee/mqtt-nats-broker/issues/66)). On
`$MQTT.inflight.` the answer is the same in kind
([issue #38](https://github.com/nberlee/mqtt-nats-broker/issues/38)): the
teardown's register pass carries the watermark its own enumeration returned, and conditions
each delete on the identity it loaded at the sequence it loaded.

This is the conclusion the QoS 2 move protocol and the affine delivery path share, and it
is why the fix is naming rather than a lock: a nonce re-check before each delete is a
check-then-act, and no in-process lock arbitrates anything against another broker.

**The teardown claim** (`internal/mqtt/sess_teardown.go`) covers what naming
cannot: two brokers tearing down and resuming the same record at once. Before
deleting anything, a discard CASes a `Teardown{Origin, Nonce, StartedAt}` marker
onto the record at the sequence it resolved against, in the one batch that also makes the
generation noncurrent (see "A teardown is one batch" below), preserving the record's
content so any broker can finish the job and so the orphan sweep still reads its
durables as referenced. Losing that CAS means the claim is not ours, and the loser
deletes **nothing** — a complete outcome, not a failure. Releasing is a
sequence-targeted delete whose result is classified by **re-reading**, because
`MaxMsgsPer: 1` may already have removed that sequence on a peer's behalf: absent
means done, our own nonce means retry, and a foreign nonce or no marker means the
release is not ours to make. The release is always confirmed even on the no-wait discard
path, since an unclassifiable release is not a release.

Nobody resumes a marked record. Every CONNECT that can interpret the record (and the
record-driven expiry path) **finishes** the teardown when it finds a marker —
repeating the generation-scoped deletions and releasing the record — and
only then starts a fresh session with a fresh generation and Session Present false.
Repetition is safe for names nothing can re-occupy. The inbound QoS 2 hold walk purges by
subject, so a repeat can name a subject re-occupied since: what makes it safe is the bound
each call carries, per walk, which naming alone never gave — see
**[issue #66](https://github.com/nberlee/mqtt-nats-broker/issues/66)** for what that
bounds and what it deliberately does not. It is **not** claimed for the deletion set as a
whole on naming alone; the `$MQTT.inflight.` register pass is bounded too, an
enumerate-load-classify pass carrying its own watermark
(**[issue #38](https://github.com/nberlee/mqtt-nats-broker/issues/38)**).
That also makes a crashed teardown self-healing instead of leaking until the orphan
sweep. The exception is a record the restore boundary refuses outright — a subscription
in the reserved `$MQTT.>` namespace, or a missing or malformed generation: the CONNECT
is refused without adopting the marker. What finishes it then depends on which refusal
it was, and only one of the two is recoverable:

- **Reserved namespace, generation valid**: the expiry path and the orphan sweep's
  adoption both still act on the record — the deletions they issue are
  generation-scoped and the record's generation is sound — so the marker is finished
  and the state is reclaimed without a CONNECT.
- **No valid generation**: nothing adopts it. `expireSessionFromRecord` refuses to act
  on a record it cannot validate, `mqttValidateTeardownTargets` rejects it through
  `mqttValidateSessionRecord`, and the orphaned-consumer sweep counts the consumers the
  record names as *referenced*, so they are not reaped either. The record, its
  consumers and its marker persist until an operator resets the `$MQTT_*` stream
  bundle.
  That is the pre-existing consequence of the generation refusal — there is no
  generation to scope a safe deletion by — and it is why both refusals prescribe
  recreating the streams rather than offering a way to work around the record.

Shared group durables stay outside all of this: they are not owned by one session. The
teardown seals this generation's acquisition ledger, releases every acquisition it lists
(retiring the incarnation whose last acquisition it was), and only then — behind a gate
that requires the sealed ledger to be empty — releases the record. See "A group durable
is held by arbitration, not counted by a scan".

A session object can also leave the account maps WITHOUT being torn down: a takeover
through another broker evicts it, as do a foreign disposition, the expiry hand-off to the
record path, a re-drive detach and the CONNECT path's refusal removals. Its generation and
tracker stand, so its background work continues until that work resolves; the retention
this leaves is a stated residual (`docs/CONFORMANCE.md`, "A session object removed without
its reset keeps working while its work is unresolved", and
[issue #138](https://github.com/nberlee/mqtt-nats-broker/issues/138), D1).

### A clean close releases the client-ID gate once its retirement is durably owned

A clean-start CONNECT for a client ID whose previous connection is closing finds the
client-ID gate (`asm.sessLocked`) held by that close. Until
[issue #155](https://github.com/nberlee/mqtt-nats-broker/issues/155) the close held it
across its whole teardown — every claim, closure and deletion, the inbound QoS 2 hold
walk included — and the CONNECT polled it ten times, 100 ms apart, and then closed
without a CONNACK. Paho allows 0.3 s.

**The gate wait** (`internal/mqtt/sess_gate_wait.go`) waits for the RELEASE. The wakeup
channel is registered in the same `as.mu` critical section that observed the gate held,
and every release closes it in the critical section that deletes the gate
(`releaseSessGateLocked`, the one release path), so a release cannot be lost. The wait is
bounded by the CONNECT's absolute ownership deadline, anchored where the CONNECT deadline
stopped (see "The ownership protocol's deadline") and never restarted by a wakeup; the
deadline is re-checked under `as.mu` first on every pass after a wait — before the
flapper check and before the gate is taken — so a waiter delayed on the mutex past its
deadline refuses rather than taking a gate that happens to be free or sitting out the
flapper jail; a waiter that does meet the jail sits it out only until its deadline. The
wait, and that jail, also end on the arriving connection's abort latch, which a transport
close and a server shutdown fire. Exhausted, a v5 client is answered CONNACK 0x89 with
the Reason String "session is still completing the previous connection's teardown"; a
3.1.1 client is closed.

**The close's order** for a session that ends at close (Session Expiry 0):

1. **The Will action, first**, with the gate held and before the teardown opens its
   record transaction — the gated order is "end the record transaction, Will action,
   release the gate". Every arm of the clean discard owed the Will anyway, so this moves
   it only relative to the deletions, which it never depended on. The Will is immediate
   on this path: the DISCONNECT that sets the lifetime to zero also sets the expiry the
   close classifies the Will with, so an owed-delayed disposition does not reach it. It
   is acted on under the incarnation and record sequence captured before the teardown
   re-mints them. The order is this broker's: another broker can adopt the marker before
   the Will is acted on, as the expiry path and the sweep always could.
2. **Drain, prepare, and the teardown claim**: one batch carrying the marker, the
   generation's outstanding entry and the discarding closure with its recovery root (see
   "A teardown is one batch" below).
3. **Release the gate.** From here the retirement is durably owned: the claim's write
   boundary checked the exact ownership retired, the authority holds the generation
   outstanding and noncurrent with its marker, and the closure roots its recovery
   executor and licenses the orphan sweep.
   Released once, whichever comes first, this point or the close's own deferred release,
   so the deferred release can never release a gate a successor has since taken.
4. **The continuation**, without the gate: the shared closing, the classification, the
   deletions and the hold walk, the affine prerequisites, the release gate and the record
   release. It is the same work `finishAdoptedTeardown` already runs with no gate from
   the expiry path and the sweep: every name is the retiring generation's, it acts on the
   removed and re-minted object or on durable state, its deleters carry their own bounds
   (issue #66, issue #38), and the record release is sequence-targeted and classified by
   re-reading, so a successor's record, which carries another generation, is left alone.
   The two error arms that restore residency
   (`errMQTTClearDrainTimeout`, `errMQTTClearRefusedUnresolved`) are produced only before
   the claim; after the release they are refused outright rather than reinstalling the
   retired object beside a successor.

**The successor displaces the marked record** (`internal/mqtt/sess_teardown_displace.go`)
instead of finishing the teardown inline when the marker's retirement is durably owned:
a parentless `accept-displace` on the lifecycle's next generation at the marker's
sequence, with Session Present false, described with its four facts under "A teardown is
one batch" below. Anything short of them, or an undecidable read, keeps the inline
adoption.

**The continuation's hold walk runs narrower once the gate is released.** From the
release no CONNECT waits on that walk, so its width no longer shortens anyone's
CONNACK and only makes it compete with every other CONNECT's JetStream requests.
`destroyReleasing` sets the target's walk width to `mqttQoS2DiscardWalkWidthReleased`
(8) right after the release; every teardown that keeps the gate to its end — session
expiry's plain `destroy`, an inline adoption, the orphan sweep's — keeps
`mqttQoS2DiscardWalkWidth` (32). This bounds ONE invocation, not the
generation's cleanup: an adopter or the sweep may walk the same generation at 32
beside it. Measured on one rig (a single-node file store on NFS syncing every write,
1024 holds, three interleaved runs): the walk took the same time at 8 as at 32, about
1.3 s, because it is server-bound; the CONNECTs made after the disconnect fell from a
mean of about 115 ms to about 93 ms (idle is about 90–100 ms), and with two such walks
overlapping from about 149 ms to about 107 ms; a graceful shutdown during the walk
took about 6% longer. The width is provisional: replicated and remote stores were not
measured. Its cost is on holds whose release is in flight on a peer: they share the
walk's one release-wait deadline, and with eight of them occupying every slot, later
ones get less of it and are preserved for the orphan sweep rather than resolved by the
walk (`TestQoS2ReleasedWidthWalkPreservesContestedHoldsPastTheDeadline`). The walk
still returns nil, and uncontested holds are still purged.

**After a crash in the continuation** the predecessor's consumers and exchanges are its
recovery executor's, and its inbound QoS 2 holds and remaining registers are the orphan
sweep's, licensed by the generation reading outstanding or retired even once the successor
displaced the marker (see "Orphan reconciliation").

### The incarnation completion lease

Re-minting a generation protects the NEXT incarnation from the retiring one's late
writes, and it must never happen while the displaced client is still bound and still
admitted ([issue #40](https://github.com/nberlee/mqtt-nats-broker/issues/40)): a displaced
PUBREL derives its hold subject from `sess.gen` at handler time, so once the generation
moved it would look under the FRESH incarnation's subject, find nothing, and answer a
success-shaped PUBCOMP — telling a client an exactly-once exchange had completed for a
payload the same teardown then destroyed. One broker, no crash, no peer.

The property that has to hold is **P**: *a session object's incarnation generation
changes only while no client is bound to it*. What makes P enforceable rather than
asserted is a per-incarnation ownership ledger (`internal/mqtt/sess_lease.go`).

**The tracker, and why identity is the object.** Each incarnation gets a fresh
`mqttIncarnationTracker` — `open → closing → retired`, an owner count, and three
per-close-cycle channels. Every owner CAPTURES the tracker it was admitted by, so a
late release lands on the incarnation that admitted it and can never decrement the
fresh one's count. The channels are recreated by `reopen()`, so a closed channel from
an aborted transition can never satisfy a later transition's drain.

**A lease is a capability, not a bit.** `mqttLease` is a pointer with a released
flag, checked and changed under the same mutex as the count, so a retained copy cannot
resurrect ownership once the drain proof exists. `promote()` converts a self-retiring
caller's own lease into tracker-only debt — so a caller performing the retirement never
waits on itself — and revokes it in the same operation.

**The boundary is local execution, not the transport.** There is deliberately no way to
hand ownership to a QUEUED effect. What the lease owns is execution that can outlive the
retirement and then observe the re-minted session, mutate the reused object, derive a
name from the fresh incarnation, or emit the old route's protocol result. A JetStream
entry whose subject, reply, headers and body were fully captured while the parent lease
was held is none of those: its safety is a property of its TARGET, and those rules are
authoritative and unchanged —

- an **incarnation-scoped or per-consumer-unique** target cannot reach a successor: a
  plain durable is `idHash + "_" + nuid.Next()`, and both the plain and the drain
  consumer deletions are restricted to such names;
- an **exact stream sequence** is never reused;
- a **session-record write** that times out leaves the write UNCERTAIN, and
  `prepareClear` refuses the retirement until a readback classifies it — which is why
  an ambiguous record write blocks a discard rather than racing it;
- a **shared-group** target is arbitrated by the group record: a group ack names a
  physical incarnation, and a `CONSUMER.DELETE` is issued only for an incarnation the
  record has moved into `retiring`, whose name a successor incarnation never reuses — the
  group-scoped arbitration the lease was never the instrument for;
- a **user subject** — the derived Sparkplug publication — is a session-independent
  application publication that a takeover may legitimately not retract.

So a JSA timeout abandons the WAITER, not necessarily the already-queued operation, and
the retirement owes no wait beyond the synchronous owner's return.

**Where ownership is acquired.** Not a list of sites — four structural boundaries:

- **Per packet**, at the single pre-dispatch point in `mqttParse`, against
  `c.mqtt.tracker`: the incarnation this CONNECTION was bound to, captured at both
  bind sites and never cleared. That is the whole discrimination — after a re-mint the
  displaced connection still names the RETIRED tracker and is refused, while the
  replacement names the fresh one. The read loop holds no standing lease, so a quiet
  displaced connection cannot hold a takeover off, and the DISCONNECT route releases
  its own lease before entering the teardown that drains it.
- **Per delivery**, inside `sess.processSub` — the one wrapper every session-scoped
  delivery callback reaches its NATS subscription through, so the boundary covers the
  class by construction, including an ordinary QoS 1/2 delivery passing its own
  `sess.c == cc` check and then lazily RECREATING a map `clear()` had nilled. A refusal
  skips without acking, so JetStream re-offers to whoever owns the consumer next.
- **Per timer fire**, never per timer delay. A pending expiry timer holds nothing —
  otherwise a ten-minute deadline would hold every clean-start reconnect off for ten
  minutes — and acquires when it fires, BEFORE it takes the client-ID gate, so a fire
  against a retiring incarnation returns without ever holding the gate a retirement
  needs. Each timer carries an immutable install token, so a callback that fired and
  then lost `as.mu` to a cancel-and-re-arm cannot consume the replacement's entry and
  expire a session it never named; and a fire that finds its incarnation retiring
  re-arms **only if its own view is still current** — same resident object, same
  tracker, no timer already installed. An unconditional re-arm there is a fresh
  session's data loss rather than a nicety: a callback descheduled across a re-mint
  would replace the new incarnation's deadline with a one-second retry, and the retry
  would expire a session that had just connected. Where the check refuses, the sweep
  re-arms a finite expiry from the record.
- **Per queued inbound job**, at its first session-observing step and in FIFO order, against
  the same connection tracker and with the packet's parking rule. A PUBLISH or PUBREL run
  inline uses its packet's lease; one queued on the inbound acknowledgement pipeline takes
  its own only when every earlier job has taken one or finished, so a job parked on a
  closing tracker holds nothing and nothing leased waits on it. See "The inbound
  acknowledgement pipeline".

An in-route bounded wait is cancelled by the retirement too. The QoS 1/2 transmission-gate
wait selects on the tracker's per-cycle closing signal, because its cap is up to thirty
seconds, far past the drain ceiling: a
delivery admitted just before a takeover would otherwise hold its lease long enough to
make the takeover refuse, repeatedly, for a reason unrelated to the contender. The
answer on that arm is the one an armed gate already gives — WITHHELD, recorded without
acking, so the redelivery is still a first transmission.

A parked retirement obligation is watched by a worker admitted **eagerly, when the
obligation is armed** — never spawned later by whichever release happens to drain the
tracker. A release does nothing but close the cycle's drained channel; the worker was
already inside the server's shutdown lifecycle before it could run. Where admission is
refused because shutdown has begun, the discard completes SYNCHRONOUSLY on the arming
goroutine rather than being left in memory: a clean session's record carries expiry
interval zero and the expiry sweep skips exactly those, so there is no recovery anchor
to defer to.

The obligation's identity is the pair **{session object, its tracker}**, not the client
ID. While a finisher waits, an uncertainty resolver can evict its object and a CONNECT
can install a replacement under the same ID; a client-ID claim would then delete the
replacement's map entries and leave its live connection bound to a session no lookup
finds. Both manager indexes must still name that object, and the object must still
carry that tracker, before the claim is taken — and the eviction that completes it is
`removeSessionIfCurrent`.

**Two-phase retirement.** `clear()` is split: `prepareClear` (both uncertainty
refusals and the record fence — nothing mutated on any path through it), then the
permit, then `destroy` (today's destructive body). Every caller closes the tracker and
drains it under a wall-clock ceiling before preparing, and `setIncarnationLocked`
REQUIRES a permit that only `retireIncarnationLocked` mints, over `sess.c == nil` and
a drained tracker. On the one caller with a client bound, the order is: close, drain,
capture, prepare, **detach**, mint, destroy, bind.

**The capsule.** The detach takes the displaced client and its parked
deferred-disconnect action into a `mqttRetiredBinding`, atomically, because after it
`sess.c` is nil and every later arm would otherwise rediscover nothing: a bare early
detach silently drops the connection's close, its notification, its Will, its disconnect
stamp and its expiry. The success, superseded and teardown-incomplete arms all consume
the capsule; nothing reads `sess.c` after the detach.

**Failure is refusal, never disposal under a live owner.** A drain ceiling or an
unresolved-state refusal REOPENS the tracker, wakes the parked routes, leaves the
incumbent bound with its Will, socket, expiry and disconnect state untouched, and
refuses the contending CONNECT. `destroy` arms the retirement resolution by defer at
entry, so every destructive outcome — success, superseded, teardown-incomplete, any
post-reset error — releases parked ingress exactly once.

**A clean session's discard is owed even when it cannot run.** `[MQTT-3.1.2-6]`
requires it, and the expiry sweep skips expiry-zero records, so the close path may not
simply leave the object resident: on a ceiling it parks a **retirement-pending**
obligation (the tracker stays closing, which is what makes the session
non-resumable), restores residency for reachability, and completes the discard either
from the drain trigger — scheduled off the tracker mutex, because the finisher
reacquires the client-ID gate — or from a CONNECT that finds the mark, JOINS the
existing cycle rather than closing a second one, and claims the obligation under the
gate it already holds. The claim is the arbitration; the loser finds it gone.

**The record epoch is not a substitute for the drain.** It invalidates transactions
opened before the generation ended. The completion drain additionally prevents an
already-admitted continuation from resuming after the reset, opening a NEW transaction
at the new epoch, recreating cleared state, or deriving a target from the re-minted
object — which is why every discard path drains, not only the two that hand the object
back as a fresh session.

**What it does not subsume.** `sess.c != c` still discriminates the wrong CLIENT on a
live incarnation; the lease discriminates the wrong INCARNATION. The record fence still
serializes record writers and classifies ambiguity — it does not cover pre-fence map
mutation, which is precisely why the lease exists. The inbound-release and affine
fences still serialize their own in-flight windows for all six callers. Send
reservations still hold identifier custody, and
[issue #91](https://github.com/nberlee/mqtt-nats-broker/issues/91)'s rule that a displaced
connection's PUBCOMP debt survives the discard is preserved by making that connection
the authority for its own holds while nothing is bound in its place — self-clearing at
the rebind, which is the event that retires the debt.

### A deleted record is retired under a licence, not under its absence

The session-record watch converges every MOVED record, bound sessions included. A
DELETED one on a BOUND session is the shape it cannot finish
([issue #40](https://github.com/nberlee/mqtt-nats-broker/issues/40)).
`reconcileResidentOwnership` recognises it — a resident session holding a
non-zero sequence whose subject is authoritatively empty — and ARMS the ownership marker,
because absence IS an ownership fact: only a party that first CLAIMED the record at the
sequence it believed current can remove it.

Without this route nothing consumes that marker for a bound, silent client. The
settlement's bound half runs PRE-DISPATCH on the connection's own read loop, because a
QoS 1 PUBLISH served from a displaced connection is acked and unretractable; its unbound
half claims the client-ID gate as NOBODY and so is refused while a client is attached. A
client that negotiated Keep Alive 0 and then went quiet satisfies neither, and would hold
a session another broker had torn down for the whole remaining life of the connection —
the split-brain `[MQTT-3.1.4-3]` forbids.

**The licence, and it needs no new durable state**
(`internal/mqtt/sess_gone_retire.go`): this session's generation reading noncurrent in its
authority (outstanding or retired, see "Where a generation stands"), PLUS the record
authoritatively absent, PLUS a full in-fence revalidation. Each conjunct earns its place:
a teardown makes its generation noncurrent in the batch that marks the record, before any
deletion; a landed local write keeps the generation current while an ambiguous one arms
`seqUncertain`; and no transition makes a noncurrent generation current again. **Absence
alone is NOT the licence**
([issue #40](https://github.com/nberlee/mqtt-nats-broker/issues/40)).

**The ordering**, and the reason it cannot be the obvious one: the proof must run BEFORE
the detach, because afterwards `sess.c` is nil and the permit is already minted, so there
is no binding left to check. `retireBoundIncarnationChecked` therefore takes a PRE-DETACH
callback and pauses after `prepareClear` has opened the record transaction. An off-gate
prefilter refuses the ordinary case without ever contending for the gate; the gate is then
claimed as the exact resident object AND the exact bound client — **both** manager
indexes, which is the identity set `finishPendingDiscard` already requires, because a
CONNECT looks up through `as.sessions` while the record watch's eviction worker resolves
through `as.sessByHash`, and checking one would let this route and that worker each
believe it owns the object. Inside the callback the durable reads run with neither manager
nor session mutex held, the authority is read BEFORE the final record-absence read so the
last fallible observation is the one establishing absence, and the in-memory identity —
both indexes, the owner, the sequence, the generation, the armed marker, the uncertainty
flag — is then re-checked under `as.mu` with `sess.mu` nested, as ONE observation.

**Failure is refusal, never disposal under a live owner.** Every arm before the detach
aborts the transaction, reopens the tracker and leaves the incumbent bound with its Will,
socket, expiry and disconnect state untouched; the marker stays armed and a later pass
asks again. The unwind guard lives inside the helper rather than in the caller, because at
that point the caller has not received the prepared clear, so a panic or `runtime.Goexit`
escaping the callback would otherwise leave an open record transaction and a closed
tracker with nothing holding a reference to either — a session that refuses every write
and every packet for the rest of the process's life.

Because the record is gone, `destroy` normally returns the superseded error after
resetting the incarnation: its own claim cannot land against an absent record, which is
the very fact that licensed the retirement. **That is the expected outcome here**, and it
reports `ownership unsettled` — never a takeover, because no record shape demonstrates a
successor ([issue #86](https://github.com/nberlee/mqtt-nats-broker/issues/86)).
**The Will is not suppressed**: the disposal is unlicensed, so a
noncurrent generation proves a TEARDOWN and not a successor connection, and the remote
teardown owned the durable session retirement rather than this broker's TCP connection or
its connection-local Will. A successful retirement here also captures no parked action,
and that is an invariant rather than a hope: parking consumes the connection's Will and
nils `sess.c`, so the pre-detach owner check refuses a parked session outright.

Everything owed after the detach is armed by DEFERRED wrappers over mutable variables
before `destroy` runs, and read at execution time — the construction `mqttProcessConnect`
already uses. Straight-line code fails silently there: an abnormal exit escaping
`destroy` or the Will phase lets `destroy`'s own defers close the record transaction and
retire the tracker, and the caller's defer release the gate, while the disposition, the
Will, the notification and the socket close are all skipped — leaving the client
connected against a RETIRED tracker. The connection tail is armed BEFORE the Will runs,
so an exit from inside the Will phase still closes the socket; and because closing alone
is not enough, a **Will BACKSTOP** retries the discharge.

**The backstop's claim is exactly one thing: recovery from an exit BEFORE
`mqttTakeWillLocked` has consumed the live Will.** It is not general recovery from a
partial application. Before the take, a retry discharges the Will normally — which
matters because a detached connection's own teardown takes the rebound path through
`mqttPublishOwedWill`, which publishes only an IMMEDIATE Will, so a Will carrying a
nonzero Will Delay Interval would otherwise be neither published nor enqueued and would
be lost silently. AFTER the take, the retry is harmless but recovers nothing: the take is
exactly-once under the client lock, so the retry simply finds no Will. The window between
the take and the durable handoff is therefore a **stated residual**, not something the
backstop closes, and `docs/CONFORMANCE.md` records it as one. Production has no post-take
abnormal-exit source on this route, and a genuine uncaught panic terminates the process.
Closing it properly would need a claimed/completed handoff with a stable outbox identity
— a fourth variant of this mechanism, refused as disproportionate for a window no
comparable route in this broker survives either.

**What this does not close**, both stated in `docs/CONFORMANCE.md`: a record GONE while
the authority is unreadable or undecided, or still reads this generation current, has no
licence, so the marker stays armed and the client may strand until it sends traffic, which
then drives the pre-dispatch settlement exactly as before; and the take-to-durable-handoff
window above,
where an abnormal exit loses the Will the backstop cannot recover.

For the same reason this route exists at all, the periodic pass sends a BOUND armed
session to the ownership backstop instead of the unbound settlement. Otherwise the first
refusal would be final: from the moment the marker is armed that branch owns the session,
and the backstop that re-reads the record would be unreachable.


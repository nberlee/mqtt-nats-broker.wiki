## The restore gate: the CONNACK follows a complete restoration

On a resuming CONNECT there is no SUBACK, `sess.update` is skipped, and a per-filter
failure only sets a local result and continues, so a restoration failure after the CONNACK
would reach nobody: the record keeps the membership with no queue subscription or group
consumer, and a client that is not required to re-subscribe waits forever
([issue #54](https://github.com/nberlee/mqtt-nats-broker/issues/54)).

**Restoration therefore runs BEFORE the CONNACK, and a filter it cannot install
refuses the CONNECT** through the same abort discipline the section below
describes. Five exits are reachable while restoring a saved filter — the PUBREL
consumer, the session-affine QoS 2 consumer, the raw subject subscription, the
plain or group JetStream consumer, and the level-up companion of the last two —
and `processSubs` already records each outcome in the filter itself, because on a
SUBSCRIBE those bytes become the SUBACK. `mqttFirstUnrestoredFilter` reads that
value; it is **local failure aggregation and nothing more**. It does not arbitrate
ownership, does not prove this broker still owns the record, does not prove a
group durable exists, and does not prove an installed subscription yields
end-to-end delivery. What it proves is that no step of this restoration reported
failure, which is what the CONNACK is about to claim.

One unrestored filter refuses the whole CONNECT: there is no packet on this path
that could say *which* filter died, which is the finding. A v5 connection is told
the reason (0x83, with the filter named) because that refusal is the first packet
and a filter that can never be restored — a subscribe permission revoked since it
was saved is the reachable case — would otherwise be an endless silent close with
no hint that a clean start is the recovery. A 3.1.1 connection has no reason code
above 5 and gets the bare close. Every other refusal **in the post-accept-save,
pre-success-CONNACK window** carries a reason too, and inside that window only the failed
success-CONNACK write is silent. Exits earlier in the CONNECT remain silent and are a
stated residual. See "The pre-CONNACK refusal signal".

**The reorder needs one new fact, and it is a property of the CONNECTION.**
[MQTT-3.2.0-1] makes the CONNACK the first packet a client sees, and restoration
installs live delivery interest, so something must withhold transmission until the
CONNACK is written. That something cannot be per-subscription, for two structural
reasons: a per-subscription flag cannot be armed before the subscription exists —
`ensurePubRelConsumerSubscription` uses a bare `c.processSub`, whose NATS handler
goes live *before* `processSub` returns, so a stored PUBREL can enter its callback
with no metadata attached at all — and a per-subscription gate that has been
released is indistinguishable from one that never existed, so a refusal cannot
express "woken, and still not allowed out" that way.

So the fact is one atomically-published verdict on the session
(`sess_restore_gate.go`), consulted by every delivery callback **before** it
touches `sub.mqtt`:

- **armed**, unconditionally on every accepted CONNECT — clean start, cleared
  session and zero-filter resume included — before the first subscription the
  CONNECT installs, which is before the reconciliation phase rather than merely
  before restoration. **Both the earliness and the unconditionality are defence in
  depth**, and neither is a proved behaviour: the phase's own subscriptions are
  installed closed behind their own gate, and a mutation making the arm conditional
  on the record naming a filter survives, because a refusal leaves the record's
  filters exactly as it found them so the CONNECT after one always has some. They
  are kept so no future path has to re-derive either argument.

- **opened** after a confirmed success CONNACK — but **not immediately**, and the gap is
  deliberate. `[MQTT-3.2.0-1]` forbids opening it any earlier; what pushes it later is the
  3.1.1 forced leave, which can still refuse the connection after the CONNACK is written.
  An opened verdict is *immediate* permission for the delivery callbacks, which run on
  their own goroutines, and a transmission cannot be retracted by a refusal that follows
  it — so the verdict opens only once that leave has settled. It also opens only AFTER the
  resume's restored retained exchanges were re-sent (`replayRecoveredRetained`, run once
  the accept transaction has ended): those PUBLISHes and PUBRELs were transmitted before
  the disconnect, the replay itself does not wait on the verdict, and no JetStream
  redelivery carries it, so this is the one point that orders it ahead of every live
  delivery the restored interest already holds; opened first, a later publication on the
  same topic could reach the client before the owed retained retransmission, leaving the
  client holding the older message last (Spec5 [4.6];
  `TestRetainedResumeReplayPrecedesLiveDeliveries`). The replayed PUBLISH whose send
  cannot complete yet (an indeterminate verdict, a refused section, a failed acquisition)
  is re-attempted INLINE with the owed obligation's budget and backoff (eight attempts,
  about 6.4 s of backoff) while the verdict stays closed; exhausted, the connection's
  close is requested and the verdict is ABANDONED, so the reconnect's resume replays it
  and nothing withheld overtakes it. The cost is that live deliveries, and the CONNECT
  that runs the replay, wait for that section. `opened` is stored strictly before the
  channel closes, so a waiter released by that close reads the final value rather than
  racing it.

- **abandoned** on every refusal, before the client detaches. Two shapes, and the difference
  is the acknowledgement: a **pre-CONNACK** refusal abandons through the abort helper, which
  also discards the Will and clears acceptance; a **post-CONNACK** refusal — only the forced
  leave's settlement arms — calls `abandonRestoreGate` **alone**, because the CONNACK is
  already written and neither the Will ([MQTT-3.1.2-8]) nor the acceptance may be taken back.
  Both shapes owe the wake for the same reason. The verdict is
  **not cleared**: a delivery arriving after the abandon must still be blocked,
  and the abort helper deliberately leaves `c.mqtt.sess` in place, so `sess.c`
  still names this connection. Waking the waiters is what lets a withheld QoS 1/2
  delivery record itself as withheld instead of waiting out its whole
  bound. The refusal returns and releases the ownership gate, so a reconnect can bind
  before a woken callback runs; that callback's offer is still the session's, and the
  withheld-marker writer either records it for the successor's resume or NAKs it once the
  refused connection's delivery subscription is drained ("Delivery subscriptions are
  drained at detach"). A reconciliation subscription the refusal's cleanup unsubscribes
  (`unsubscribePhase`, `sweepUnadoptedPhaseSubs`) is never drained, so its callback woken
  after the successor's resume pass records a marker that waits for a freed slot, the next
  resume or AckWait (`docs/CONFORMANCE.md`). The race itself still stands; its DUP half
  does not follow from it, because DUP derives from the durable unsent marker
  ([issue #76](https://github.com/nberlee/mqtt-nats-broker/issues/76)), so a stale
  woken callback cannot make a first transmission carry DUP.

Both terminal transitions are CAS-guarded. They are exclusive today; the guard is
what keeps that from being an invariant a later caller can break with a
double close, which panics the process.

The four delivery callbacks, and why they differ:

| Callback | Disposition while the verdict is armed and not opened |
|---|---|
| `mqttDeliverMsgCbQoS12` | **waits**, bounded by min(AckWait, `mqttPhaseGateWaitMax`); a withheld delivery is recorded, or NAKed by its writer when it reached a predecessor connection after the successor's resume read the markers ("Delivery subscriptions are drained at detach"), so a freed slot or the resume can NAK it forward; a re-offer of a sequence that already has an exchange records nothing, because that exchange owns its replay ("A withheld marker names an unmapped source"). The recording is shared with the post-verdict re-check arm (a connection that detached, or a subscription closed, after the verdict opened) through one helper, because both owe the client the same thing, and it is written only for a delivery still OWED (`!closed \|\| phaseOwned`), never for a durable being torn down |
| `mqttDeliverMsgCbQoS0` | **drops.** QoS 0 has no redelivery, so parking a NATS delivery goroutine on an MQTT handshake would buy nothing |
| `mqttDeliverPubRelCb` | **waits**, then disposes by WHY the wait ended. A refusal returns silently, so JetStream redelivers on its own schedule and nothing spins against a session with no client. A TIMEOUT **NAKs**: the bound is min(AckWait, cap), so with AckWait above the cap the wait ends long before any redelivery would, and a PUBREL carries no withheld marker — without the NAK an owed one sits unsent for the rest of that AckWait on a resume that SUCCEEDED. PUBREL carries no DUP ([MQTT-3.6.1-1] fixed-header flags are 0010), so nothing further is owed |
| `mqttDeliverQ2AffineCb` | **waits**, then disposes by why the wait ended, exactly as PUBREL does above: silent on a refusal, **NAK** on a timeout. The NAK matters most for a copy that was materialized and never delivered — absent from the resume's pending snapshot, so nothing else re-drives it. No withheld bookkeeping: DUP is the entry's own `transmitted` bit, seeded on resume from the unsent marker ([issue #76](https://github.com/nberlee/mqtt-nats-broker/issues/76)), so a copy refused here before `trackPublish` writes no marker and its next offer is a first transmission. Waiting is what keeps the ordinary case out of it |

Two orderings around it are load-bearing. The **grant point** moves after
restoration, because its own rule is that the requested Session Expiry Interval
and Clean flag are applied only once everything that can refuse the CONNECT has
passed — restoration is now one of those things, and a granted interval of 0 on a
CONNECT that is then refused would have the close path discard a persistent
session. And the **3.1.1 forced leave** stays *after* the CONNACK, so the
pre-CONNACK restore must exclude shared filters for a non-v5 connection
explicitly. Provisioning an affine consumer, a PUBREL consumer and a group join for
memberships the forced leave then removes is what that exclusion prevents.

One thing does move *before* the CONNACK: the leave's memberships are **parsed** there.
A key `mqttSharedDurablesFor` cannot expand names no durable, so a leave that met one would
remove the membership and release nothing — and retaining just that key would not help,
because a key that names no durable holds no acquisition the group record could count.
Corrupt or unsupported persisted state is therefore **refused pre-CONNACK**, where the abort
discards the Will and leaves the lifetime ungranted, rather than discovered after the
acknowledgement.

**What a restore-path failure does not destroy.** On the restore path a per-filter
failure's cleanup is the connection-local subscriptions alone, including for a plain
filter whose level-up companion failed after the main half succeeded: a refused CONNECT's
record still references the durable the main half reached, and its backlog is retained
by its interest. What
the connection did add to `tmaxack` is refunded per
filter, from the amount each group join **reported**: the config comes back
whether a call charged it or reused a resident entry, so refunding by durable
would erase an earlier connection's charge and leave the accounting permanently
short.

The reconciliation phase below relies on the restore gate to hold its backlog: its
subscriptions are installed with `closed` and `phaseOwned` set, adoption clears both,
and `sweepUnadoptedPhaseSubs` keys on `phaseOwned` alone. All of that happens before the
verdict opens, so no delivery ever meets a phase subscription still being decided.

**Pre-CONNACK abort discipline.** Every post-bind failure exit before a
confirmed success CONNACK — the register-recovery error, the reconciliation
refusals, **the restoration refusals above**, the lifetime-grant failure below,
the CONNACK size/write failure
(`sendConnAck` now surfaces its write error, so "a success CONNACK was written"
is a checked fact) — goes through one abort helper that discards this
connection's Will and clears the parser's pre-CONNACK connected flag. Without
it, the readLoop would send a v5 DISCONNECT as the **first** packet
([MQTT-3.2.0-1]) and close handling could publish the new connection's Will for
a session that was never granted. The helper deliberately preserves
`c.mqtt.sess`/`c.mqtt.cp`: for a **local** refusal the ordinary close
bookkeeping must still run — it is what detaches the client and
persists/schedules the expiry.

**The requested lifetime is applied only when the resume is granted.** A
resuming CONNECT does **not** overwrite the session's Session Expiry Interval or
Clean flag at rebind, because the accept save that follows would persist them —
and this CONNECT can still be refused. A record describing terms the client was
never told it has is not harmless: with a requested interval of 0 the close path
would discard a persistent session outright (`doClean`), and the client's retry
would find Session Present 0 with its state gone. So the accept save carries the
lifetime the session already had, which is truthful until something is granted,
and the requested values are applied — and persisted, in the same breath — at
the **grant point**, once everything that could refuse the CONNECT has passed,
the acceptance's bind included (issue #133), and immediately before the CONNACK. The
write happens only when the terms actually changed, so an ordinary reconnect adds none,
and it owes the ordinary
outcome discipline (`applyRequestedLifetime`): a definite failure puts the two
fields back; an ambiguous one puts them back **immediately** and re-applies the
grant only once a readback proves the write landed — because a close happening
while the write is unresolved snapshots the lifetime into its deferred
teardown, so speculative terms there would let a grant that never landed
discard the session, and the landed continuation correspondingly retargets that
snapshot; a 10071 hands the session over — to whoever holds the record, which the
rejection alone does not establish (see "Only a held successor licenses a takeover
claim") — with 10164
resolved by the same bounded re-read the repair save uses. A resume
refused before this point therefore leaves the session exactly as it found it,
in memory and in the record, with no repair machinery at all. A session that
was CLEARED rather than resumed — clean start, a legacy clean session, an
overdue record — takes the requested terms at rebind instead: it has no prior
lifetime to protect and its record is created fresh by the accept save.

### A session's expiry is dated conservatively from its whole-second stamp

The disconnect is stamped in whole Unix seconds (`disconnectedAt` in memory,
`DisconnectedAt` on the record), so the real disconnect lies anywhere in `[stamp,
stamp+1)`. Dating the expiry as `stamp + interval` would end a session up to a second
before its Session Expiry Interval had elapsed (Spec5 [3.1.2.11.2]). One definition dates
every expiry: `mqttSessionExpiryDeadline(stamp, interval)` is `stamp +
interval + 1`, the first instant the interval is PROVEN to have elapsed, and
`mqttSessionOverdue` asks it. The resume decision in `mqttProcessConnect`, the record
restore in `createOrRestoreSessionWithin`, the fired timer's re-read, the remote
reconciliation, the record-driven expiry, the sweep and a parked disconnect's deadline
all ask it, and nothing else adds an interval to a stamp
(`TestSessionExpiryHasOneDefinition`). The close arms its timer to that same deadline
rather than to a relative interval: the fire re-reads the deadline and returns without
re-arming when it is not yet due, so a timer earlier than the deadline would leave the
cleanup to the periodic sweep. The cost is a session that can be resumed, with Session
Present true, up to one second after its interval has elapsed measured from the sampled
stamp; it is never ended early. A Will's `FireAt` is capped by the same interval from
the close observation, which precedes the stamp, so a deadline derived from the stamp
can no longer precede it.

### The DISCONNECT lifetime override is a connection's OBLIGATION

A v5 DISCONNECT may replace the Session Expiry Interval (Spec5 [3.14.2.2.2]),
and the same helper persists it — under `mqttLifetimeFinal` rather than
`mqttLifetimeSpeculative`, which is the whole of the difference between the two
callers.

**Three facts have to stay apart.**

| Fact | Where it lives | Who may act on it |
|---|---|---|
| the session's **confirmed** terms | `sess.expiryInterval` / `sess.clean`, moved only under the ownership gate | anything reading the session |
| a CONNECT's **requested** terms — speculative, still refusable | local to `mqttProcessConnect` | the grant above, and only once it proves durable |
| an accepted connection's **DISCONNECT override** — explicit, unrefusable | `mqtt.lifetimeOverride` | the close, every park the close can take, and a takeover that holds the gate while the connection is still bound ([issue #44](https://github.com/nberlee/mqtt-nats-broker/issues/44)) |

The packet handler writes only the third: it records `mqtt.lifetimeOverride`
under `c.mu` and **no longer touches the session at all**, which is why it needs
no ownership test. A late DISCONNECT from a displaced connection records an
obligation on its own client struct, and its close then finds the session
rebound and does nothing with it. "Late" is defined by one ordering point, below.
The requested terms must never reach the close
— `mqttAbortAcceptedConnect` exists to guarantee that — and because
`lifetimeOverride` is written only by this packet, a connection whose CONNECT
was refused never has one.

**`clean` and the interval are ONE fact**, derived by
`mqttSessionIsCleanForExpiry`. Persisting the interval alone would be strictly
worse than persisting nothing: the resume decision reads `Clean`, `overdue`
requires a positive interval, and the expiry sweep skips zero — so the record
would be both resumable and unreapable.

**The close applies it**, after the entry uncertainty check and before the
never-expire stamp block, in its **own** record transaction (the fence is not
re-entrant) and re-checking uncertainty **with the fence held**, because the
entry check is a check-then-act. The five classifier outcomes are handled per
outcome, not by one shared fall-through: `Proceed` continues on the applied
terms, `Local` keeps them and reports the lost durability, `Unresolved` parks,
and both disposing verdicts terminate through the existing disposal — an
ownership verdict, not a persistence failure, so continuing would run
`purgeSharedPending` and a second finite save against a record that is no longer
ours.

Under `Final` a definite failure does **not** restore the pre-override terms.
No refusal is possible and the client has already been told nothing further, so
putting them back would silently ignore the instruction — which is the deviation
this exists to fix. The terms stand and only the durable backstop is lost.

**A takeover applies it on the close's behalf
([issue #44](https://github.com/nberlee/mqtt-nats-broker/issues/44)).** The
close needs the
ownership gate, and a same-client-ID CONNECT that takes the gate first rebinds
the session before the close ever gets it; the close then finds the session not
its own and returns, and the session the DISCONNECT ended would be resumed with
Session Present 1 (Spec5 [3.1.2.11], [MQTT-3.2.2-3]). So the
resident branch of `mqttProcessConnect`, after the retirement-pending join and
before the resume decision, samples the bound connection under `es.mu` and reads
its `lifetimeOverride` under its own `c.mu` (never `c.mu` inside `es.mu` on this
path). When that override ends the session (`mqttSessionIsCleanForExpiry`), the
takeover performs the close's own step: a blocking `beginRecordTx`, an
uncertainty re-check with the fence held, and `applyRequestedLifetime` under
`mqttLifetimeFinal`, handled per outcome as the close handles it. `Proceed`
leaves `Clean = true`, `ExpiryInterval = 0` durable and in memory, and the
unchanged decision (`cleanSess || es.clean || overdue`) discards. `Unresolved`,
and uncertainty found under the fence, refuse the CONNECT with the incumbent
still bound; its close retakes the gate and parks with the override. The two
disposing verdicts dispose the resident object through the CONNECT's phased
disposal and re-drive from the record. `Local` keeps the terms in memory and
discards; only the durable backstop is lost, as on the close's path.

It is a durable write, not a flag in memory, and it precedes every detach,
because the retirement arm treats a discard as refusable: a handoff that never
landed, or a teardown refused after the detach, leaves the
predecessor record standing and restorable while the displaced close has already
given up. With the pair written first, whatever record survives reads Clean and
the next CONNECT discards it. An unbound object does not prove that nothing is
owed: an ungated park (`parkClose`) detaches a closing connection under the
CONNECT's gate on an uncertain session, so an object with no client, a parked
action and armed uncertainty refuses the CONNECT and leaves the action to its
resolution.

**The ordering point is the recording, under `c.mu`.** Recorded before the
takeover's sample, the override is honored by the takeover. Recorded after it,
the DISCONNECT was sent on a connection the takeover had already displaced, and
the rule above applies: it does nothing. Parsing and recording are separate
steps, so a DISCONNECT already read but not yet recorded at the sample counts as
after. Across brokers there is no shared `c.mu`: the override is never
marshalled, so a CONNECT on another broker sees only the record. Whichever lands
first arbitrates: the close's
[issue #45](https://github.com/nberlee/mqtt-nats-broker/issues/45) write (the
remote acceptance then fails its
CAS or re-drives onto a Clean record), or the remote acceptance (the close's
write then takes a disposing verdict). Both residuals are in
`docs/CONFORMANCE.md`.

**Every park carries the obligation, and every discharge applies it.** A park is
not a refusal, so `mqttDeferDisconnectEx` builds the action's `expiryInterval`
from the override when the connection has one. That also decides the Will at no
extra cost: `mqttWillFireAt`'s cap and `mqttWillIsDelayed`'s classification both
read the action's interval, so an override to zero reclassifies a delayed Will
as due now and a shrink caps the delay at park time. Because the action is built
from the override rather than from the confirmed terms, there is nothing stale
for `retargetDeferredLifetime` to fix — which is why it is called under
`Speculative` only.

`applyDeferredDisconnect` then has exactly two operational branches and **both**
apply the action's lifetime before anything fallible — but only when that
interval **is** a lifetime. `action.expiryInterval` carries two different facts
in one representation: the terms this close ends on, for a park built from a
connection, and a bare discard **instruction**, for the action
`reparkRefusedDiscard` synthesises. That path retries ordinary expiry recovery
for a session whose real lifetime is **finite**, so persisting its zero as
`Clean = true` with `ExpiryInterval = 0` would write over the finite record —
and `sweepSessionExpiries` skips interval-zero records, so a subsequently
refused `clear()` would leave the session unreapable where before it had a
deadline the sweep could retry. `mqttDeferredDisconnect.lifetimeOverridden` is the
distinction, and it is deliberately narrower than "carries a lifetime": it is set
only when the connection actually carried an **override**. An ordinary park with
no override carries the session's own confirmed terms, which the session and its
record already hold — so writing them would add a record store to every parked
close and, worse, let an **ambiguous** store repark a discard that today is simply
attempted. Only an override creates an obligation, and only an obligation is written; a
synthetic discard and a no-override park never apply the action's interval to the
session or write the pre-discard backstop. The surviving branch writes
the pair beside its disconnect stamp, in one save: carrying the override in the action is
not enough, because persisting the session's retained lifetime there would leave a finite
record for a restart to expire after a never-expire override. The discard branch writes
the pair **and the action's stamp**
in a transaction of its own before `clear(true)`, because `clear()` can fail
without deleting anything — a drain timeout reopens the tracker and reparks,
arming no uncertainty, so a CONNECT would find neither `clean` nor `overdue` and
resume a session the DISCONNECT ended. The stamp is not optional there: both
resume checks need a **positive** timestamp to recognise expiry, so a backstop
that writes the lifetime and leaves it at zero leaves an already-expired finite
session resumable — which is the `expiredBy` half of that same case clause. It is
the **action's** stamp, never a fresh sample: the discharge stands in for a close
that happened earlier.

**What this does not do.** It changes no clock source, converts no unit and
rewrites no deadline formula; the expiry-timing residuals are in
`docs/CONFORMANCE.md`. It gives `Clean` no cross-broker ownership semantics —
that predicate is a **resume** predicate, and destructive arbitration stays in
`claimTeardown`. And it does not make the override survive a crash before its
first write, which no durable state can.

**Crash windows.** A crash after a create but before the repair save leaves a
durable with a closed subscription that never transmitted and that no record
names: the next resume repairs again, and the orphan sweep reclaims the
abandoned durable after its grace (the sweep's `Created`-age guard covers the
in-flight construction window). A crash after the confirmed save but before
the CONNACK leaves the record naming the new durable; the next resume verifies
it present. A cross-broker takeover between the accept save and the repair
save CAS-rejects definitively (the later broker accepted *on top of* our
accept sequence) — our consumer never transmitted and is swept; the winner's
own resume verified whatever record it read. Register identity is invariant
throughout: recovery precedes the phase in the same CONNECT, and the old name
stays absent forever, so *Lost* verdicts stay *Lost*.

**Why re-SUBSCRIBE needs no verification.** After this phase, every `cons`
entry on a live connection was verified or repaired at its CONNECT — an
indeterminate verification refused the CONNECT, so no connection carries an
unverified entry — and a successfully adopted filter's consumer cannot be
inactivity-reaped mid-connection, because its delivery subscription holds
interest. The qualification matters: a filter restoration skipped (and the
sweep reclaimed) holds no interest and stays unavailable until the next
CONNECT — a live re-SUBSCRIBE cannot recover it, because the exists-branch
never recreates missing interest. Live re-SUBSCRIBE is **not** a recovery
mechanism; the recovery for anything that slips through is to reconnect. Drain
adoption is untouched: a re-SUBSCRIBE that adopts a drain whose durable was
reaped inherits a dead entry — as today — and the **next CONNECT** repairs it
(the adopted entry is back in `cons` and its filter in the subscriptions),
while `recoverDrains` keeps owning drain-side loss reporting. Both stated in
`docs/CONFORMANCE.md`, together with the delivery-start policy: a replacement
is `DeliverNew`, and no backlog is guaranteed recoverable across a reap.


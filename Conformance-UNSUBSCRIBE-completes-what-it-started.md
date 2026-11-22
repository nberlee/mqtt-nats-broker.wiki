### UNSUBSCRIBE completes what it started

An UNSUBSCRIBE that leaves started QoS 1/2 deliveries behind converts the
consumer into a **drain** rather than tearing it down
(`internal/mqtt/unsub_drain.go`). The durable and its delivery subscription
survive, already-started deliveries keep being redelivered and completed, and
messages published to the filter afterwards are discarded — the client
unsubscribed, so it is not owed them. This is what [MQTT-3.10.4-3] requires, and
it holds across a disconnect, a broker restart and a failover, because the drain
is part of the persisted session.

Only deliveries actually put on the wire are drained. One withheld by the
session's in-flight cap was never sent, so it is discarded rather than kept alive.
A re-SUBSCRIBE to a draining filter reclaims the drain instead of building a
second consumer beside it.

Residuals:

- **Offline backlog.** A drain's durable still holds interest in its filter while
  the session is disconnected, so messages published meanwhile accumulate in
  `$MQTT_msgs` until the next connection discards them or the drain is reaped.
  Bounded by the Session Expiry Interval and by storage capacity — global stream
  limits on `$MQTT_msgs` are refused at startup (they would evict undelivered
  messages), so no stream limit bounds it.
- **Stream-level consumer inactivity limits.** A drain must outlive an offline period, and
  `ConsumerLimits.InactiveThreshold` on `$MQTT_msgs` gives every consumer a deletion timer
  that no consumer config can opt out of. Where that limit is set — or cannot be read —
  the broker **refuses to drain**, and logs a warning naming the limit. The UNSUBSCRIBE
  does not tear the consumer down
  ([issue #107](https://github.com/nberlee/mqtt-nats-broker/issues/107)): a started QoS
  1/2 delivery's obligation holds its source consumer, so the consumer is kept until that
  obligation ends and only then retired. The started delivery is still not RETRANSMITTED
  (its in-flight entry is purged), so [MQTT-3.10.4-3] is honored only where the client
  completes the delivery it already holds; a client that never answers leaves the
  obligation, and the consumer it holds, standing until its generation is discarded (see
  "A cancelled transmitted obligation retains its source consumer" above). Running
  `$MQTT_msgs` without a stream-level consumer inactivity limit is therefore a deployment
  requirement, exactly as it already is for shared subscriptions. The `$MQTT_msgs` startup
  validator deliberately adds no check here: the limit can be imposed *after* startup, so
  these runtime refusals remain the authority (the same field **is** a startup failure on
  `$MQTT_out`, whose affine durables must survive offline sessions — see "Stream
  prerequisites" in `docs/ARCHITECTURE.md`).
- **Per-consumer inactivity timers.** The broker creates every plain QoS 1/2 source
  consumer (and the PUBREL consumer) with NO inactivity threshold
  ([issue #107](https://github.com/nberlee/mqtt-nats-broker/issues/107)), and has no
  option that would request one, so there is no per-consumer timer to clear when a drain
  is committed. Admission verifies the consumer's EFFECTIVE configuration as the server
  reports it and refuses a consumer an administrator armed — see "The
  supported-configuration boundary for consumer inactivity" above for what that snapshot
  cannot cover.
- **Plain QoS 1/2 durables are reconciled at CONNECT, and only there.** A
  resumed session verifies every plain QoS 1/2 consumer its record names —
  and recreates a reaped one under a fresh identity — **before the CONNACK**
  (see "Plain QoS 1/2 consumer reconciliation on resume" in
  `docs/ARCHITECTURE.md`), so an inactivity-reaped durable no longer leaves a
  silently dead subscription for the life of the session. What remains:
  - No backlog is *guaranteed recoverable* across a reap: the replacement is
    `DeliverNew`, the reaped consumer's pending went with it, and while
    messages published after the reap may survive because an overlapping
    consumer retained them, no cursor proves which of them the reaped
    consumer was owed. The gap is logged, not replayed.
  - Deliveries the reap destroyed surface as reserved identifiers or reported
    loss, never as completion.
  - An indeterminate verification **refuses the CONNECT**: the client must
    reconnect. Live re-SUBSCRIBE is not a recovery mechanism.
  - Out-of-band consumer deletion mid-connection is not detected;
    reconciliation happens at CONNECT. The same applies to the narrow window
    in which an inactivity reap has already been decided inside JetStream but
    not yet performed: interest registered after that decision cannot revoke
    it, and the lookup still reports the consumer present, so it is trusted
    for that connection and repaired at the next one.
  - A re-SUBSCRIBE that adopts a drain whose durable was reaped inherits a
    dead entry until the next CONNECT repairs it.
  - A backlog delivery that runs out its restore-verdict wait (reconciliation
    slower than min(AckWait, the wait cap)) is redelivered rather than delivered
    in place:
    it is still marked a first transmission, but it can arrive **after**
    messages that were pushed later. Ordering across a redelivery is not
    preserved — the same residual any AckWait or NAK redelivery carries.
  - A message JetStream pushed into a reconciliation subscription that the
    broker then loses to a crash is redelivered only after AckWait. Its DUP flag
    is the exchange's own recovered transmitted state, never the JetStream
    delivery count
    ([issue #76](https://github.com/nberlee/mqtt-nats-broker/issues/76)): DUP=0
    for a delivery never attempted, DUP=1 for one that was or may have been.
  - A backlog large enough to exhaust the NATS client's per-subscription
    pending-byte limit while deliveries are parked on the restore verdict has its
    excess dropped by the client library before the broker sees it. Nothing is
    lost — the messages were never acknowledged, so JetStream redelivers them
    after AckWait, without the prompt NAK, since the broker never got the chance
    to record them as withheld. DUP follows the exchange's transmitted state as
    above, not the redelivery.
  - A resume refused **before the grant point** leaves the session's Session
    Expiry Interval and Clean flag untouched, in memory and in the record:
    they are applied only once every check that could refuse the CONNECT has
    passed. Its expiry clock does restart from the refused connection's close,
    as it does after any network connection ends, so a client that repeatedly
    fails to complete a resume keeps its session alive for as long as it keeps
    trying.
  - The exception is the last step: once the granted terms are durably
    stored, a **failure to write the CONNACK itself** leaves the session
    running under them even though the client never saw the acknowledgement.
    Undoing them there would mean repairing a record that was correctly
    written, so the session keeps the terms its client asked for and the
    client re-grants them on its next connection — which, for a requested
    interval of 0, means the session ends at that close exactly as the client
    requested.
  - Filter subscription restoration runs before the success CONNACK, and a filter it
    cannot install **refuses the CONNECT**
    ([issue #54](https://github.com/nberlee/mqtt-nats-broker/issues/54), see
    `docs/ARCHITECTURE.md` "The restore gate"); an accepted session never has a
    filter skipped behind it.
  - **A filter that can never be restored refuses every resume.** The reachable
    cause is a subscribe permission revoked since the filter was saved: the raw
    subscription install fails deterministically, so each `Clean Start = 0`
    CONNECT is refused. That is deliberate — the alternative is a Session-Present
    connection that silently never delivers, which is the defect — and it is
    recoverable two ways: the operator restores the permission, or the client
    connects with `Clean Start = 1`, which discards the session and succeeds. A
    v5 client is told the reason (0x83, naming the filter); a 3.1.1 client sees
    only the close. Each refused attempt also restarts the session's expiry clock
    from its own close, as any ended network connection does, so a client that
    keeps retrying keeps the session alive.
  - **A shared QoS 0 message can be swallowed during a resume's restoration.** A
    restored shared subscription holds NATS queue-group interest from the moment
    it is installed, and nothing may be transmitted until the verdict OPENS, so a
    QoS 0 group message selected for that member in the window is dropped where
    another live member would otherwise have received it. QoS 0 only, at-most-once
    and best-effort. The window is the pre-CONNACK restoration — O(filters)
    JetStream round trips and, under auth passthrough, possibly one flush per
    filter — **plus the interval between the CONNACK write and the open**, which is
    a channel close and therefore negligible but not zero. The window ends at the
    open rather than at the CONNACK deliberately: opening first would let a woken
    delivery race the CONNACK write and reach the client ahead of it, violating
    [MQTT-3.2.0-1]. For a **plain** filter the same drop happens, because no raw
    subscription exists in that window at all.
  - **A QoS 1/2 delivery withheld by a REFUSED resume can still wait out AckWait.** The
    refusal wakes every withheld delivery so it can record itself, then releases the
    session's ownership gate, so a reconnect can bind before a woken callback runs. On a
    delivery subscription the refused connection's close DRAINS, such a callback records
    its marker for the successor's resume, or is NAKed by its writer
    ([issue #170](https://github.com/nberlee/mqtt-nats-broker/issues/170)). A
    reconciliation subscription the refusal's own cleanup removes (`unsubscribePhase`,
    `sweepUnadoptedPhaseSubs`) is unsubscribed, never drained: a callback of it woken after
    the successor's resume read the markers records a marker that is neither read by that
    resume nor NAKed by a drain handoff, and it waits for a freed slot, the next resume or
    AckWait.
    DUP is derived from the durable unsent marker at one site, so a stale woken callback
    cannot make a first transmission carry it
    ([issue #76](https://github.com/nberlee/mqtt-nats-broker/issues/76)).
    It still waits for AckWait when the push never reaches a callback:
    the refusal's sweep unsubscribes the reconciliation subscription it did not adopt, and
    the NATS client discards a delivery still queued on that subscription without
    dispatching it. The durable survives and the message stays owed, but nothing was
    withheld to record, so it too waits for AckWait.
    This sweep is an unsubscribe, not a drain, and its AckWait delay is
    [issue #54](https://github.com/nberlee/mqtt-nats-broker/issues/54)'s own residual.
  - **A shared QoS 1/2 delivery loses that marker even without the rebind race.**
    The ordinary close of the refused connection runs `purgeSharedPending`, which
    removes withheld markers for shared durables — deliberate behaviour that stops a
    resume NAK-stealing group messages. It gives up only a shared delivery PROVEN never
    transmitted (withdrawn through the ordinary door); a possibly-transmitted one keeps
    its identifier and custody, since a disconnect is not client completion. It does not
    depend on any interleaving. Fixing it means changing what a disconnect does to
    shared pending state, which is not
    [issue #54](https://github.com/nberlee/mqtt-nats-broker/issues/54)'s.
  - **A timed-out affine gate wait returns its copy unacknowledged.** An affine QoS 2
    copy that reaches its callback before the CONNACK waits, and a wait that runs out
    returns the copy unacknowledged. Its redelivery takes DUP from the durable
    per-identifier send-intent fact, never from the JetStream delivery count
    ([issue #76](https://github.com/nberlee/mqtt-nats-broker/issues/76)).
    Waiting rather than dropping is what keeps the ordinary case out of this population.
  - **A displaced broker can acknowledge and serve, and the window has no upper
    bound.** Nothing at the CONNACK proves this broker still owns the record: the
    accept CAS arbitrated one instant, restoration only aggregates local failures,
    and an unchanged lifetime, an already-recorded affine consumer and ordinary
    shared restoration all write nothing. So a peer can take the record while this
    broker restores, and this broker still sends its CONNACK and serves until the
    eviction closes it; a displaced broker whose restoration fails refuses. Inside
    that window a group message selected for the displaced member is dropped rather
    than transmitted to its stale connection. Convergence rests on the
    session-record watch and the record-state backstop; the backstop's interval
    (15 minutes by default) is the **first opportunity**, not a bound — a busy or
    refused pass defers the decision to a later one.
    [issue #40](https://github.com/nberlee/mqtt-nats-broker/issues/40) owns the consequence
    and its remedy is what would bound it.
  - A live re-SUBSCRIBE that matches a **stale unmatched `Cons` entry** (an
    entry with no corresponding subscription, which the reconciliation
    deliberately does not verify) likewise installs no delivery interest and
    stays unavailable until a subsequent CONNECT reconciles it.
- **A stale source re-offer after an exchange's in-memory PUBREL-phase entry is released
  ([issue #117](https://github.com/nberlee/mqtt-nats-broker/issues/117)).** For
  ordinary source deliveries the broker declines a fresh allocation while the
  source is represented by an in-memory PUBREL-phase entry, and a send section open when the
  client acknowledges its PUBLISH does not write. PUBCOMP carries that representation in a
  terminal reservation until its release: normally after confirmed terminal cleanup, or at
  PUBCOMP in the locally held action and retained-reoffer arms. A stale offer dispatched
  before JetStream processed the source acknowledgement (a dispatched redelivery is not
  recalled), but reaching admission after that representation has been released, can be
  admitted as a fresh delivery if no other existing guard suppresses it, and the client then
  receives the payload a second time. Terminal cleanup may still be owned elsewhere at that
  point. The schedule needs the source durable's delivery callback held across the PUBREL
  delivery and the client's PUBCOMP round trip, through the reservation's release. Closing
  it would need a separate queue-boundary mechanism (declining a source for the offers
  already queued on its subscription when the acknowledgement was confirmed), which is not
  built. The experimental session-affine class keeps its existing order. See "An
  acknowledged PUBLISH is not sent again" in `docs/ARCHITECTURE.md`.
- **A drained QoS 2 source is held until its PUBREL is proven.** An ordinary QoS 2
  PUBREC acknowledges the stored message as soon as the PUBREL is stored. A
  *drained* one does not: on the interest-retained `$MQTT_out` a store with no
  consumer succeeds while keeping nothing, so the claim is released only once the
  PUBREL has been delivered, or found present at its sequence by the resume
  barrier. The cost is one redelivery of the source in the rare case where the
  store landed but its delivery did not; the alternative is losing the message.
- **A drain carrying a past-PUBREC intent holds its filter
  ([issue #96](https://github.com/nberlee/mqtt-nats-broker/issues/96)).** A QoS > 0
  re-SUBSCRIBE to that filter is answered with `0x80` until the drain is retired,
  because adopting it would drop the drain's per-sequence state and let the
  still-unacknowledged source be re-offered as a fresh PUBLISH of an exchange the
  client has already answered. A **QoS 0** re-SUBSCRIBE is unaffected, and a drain
  holding only PUBLISH-phase claims is still adopted normally.
  - **No backlog retention is guaranteed during the refusal.** An unclaimed fresh
    delivery that reaches the drain callback is acknowledged outright and lost; but
    a barrier-skipped drain has no source subscription and a saturated
    `MaxAckPending` can stop messages reaching the callback at all, so stored
    messages may equally accumulate. The broker promises neither outcome.
  - **The release is retirement, not a client action.** A failed PUBREL recreate or
    an incomplete resume scan defers it to another resume, and a client that never
    acknowledges its remaining drained deliveries can hold the filter refused for
    the life of the session — though only where those claims also survive
    reconciliation, since a resume that proves a source absent prunes the claim and
    retires the drain with no client action at all. An **unusable-identity** hold is
    operator-only and no resume repairs it.
  - **At fork repair the refusal is not retried.** A held sid refuses the two
    destructive rows of the transition table, and the merge counts the whole filter
    as a conflict, so the candidate change — including otherwise applicable
    companion and option changes — can remain unapplied once the accept save lands.
    The client must re-issue the operation. Same residual class as the existing
    `draining -> draining, differing` conflict.
- **Drain retirement proves disposal before releasing the sid, with one stated
  residual.** Retirement releases the sid and closes the delivery path
  under **one** `sess.mu` hold — `sub.mqtt.closed` is set together with the map drop —
  so an already-dispatched delivery callback cannot pass its checks after map removal
  and reach ordinary PUBLISH processing. That closes the disposal route to the same
  duplicate PUBLISH
  [issue #96](https://github.com/nberlee/mqtt-nats-broker/issues/96) closed
  through adoption. The drain object is **terminally**
  marked, so neither a SUBSCRIBE rollback's shallow snapshot, nor the resume's restore,
  nor the two-map re-insertion helper can hand it back to
  this session object. The drain does not delete its consumer: its confirmed omission is
  the disposal decision, handed to the session's retirement owner, which retires the name
  and performs the classified delete once nothing holds the consumer
  ([issue #107](https://github.com/nberlee/mqtt-nats-broker/issues/107) 7c-lc; see
  "Retirement and disposal" in `docs/ARCHITECTURE.md`). Reconciliation's direct
  consumer-absent removal refunds its local consumer charge on a proven-landed save.

  One residual remains, and it is a real limit rather than a restatement:

  - Terminal retirement is scoped to the retiring **session object**, not to the
    incarnation: a record restore builds a new session object while preserving the
    generation, so a fork sibling's record that still names the drain can rebuild it on a
    fresh `*mqttDrain`, and the disposal the retiring object decided can delete that
    rebuilt consumer. Closing it would need a retirement fact a *sibling's* record could
    see, which no record of ours can supply.
- **A drain whose completion is retried after a failed save keeps its consumer until
  resume settlement or generation disposal
  ([issue #126](https://github.com/nberlee/mqtt-nats-broker/issues/126)).** When
  the save that removes a drain's
  last claim fails, the retry belongs to the terminal-source continuation, which is armed
  with no connection (`holdTerminalSourceLocked` calls `armTerminalRetryLocked(nil, ...)`).
  Its drain finalize therefore reads a zero removal entitlement, the removal mark accepts
  it, and the disposal correctly refuses to record a decision no accepted entitlement made
  and leaves the consumer for recovery, against the drain's own invariant that the
  removal is recorded under the deciding connection's entitlement or not at all. The
  observed exchange completes and releases resources in-session; it does not demonstrate
  false non-transmission, lost completion authority, or conflicting delivery under C1. The
  retained consumer is a supported-feature liveness/storage defect. Under
  `InterestPolicy` the retired drain consumer keeps retaining later publications that
  match its filter until the generation's next accepted resume settles it
  ([issue #107](https://github.com/nberlee/mqtt-nats-broker/issues/107) 7f) or
  the generation is disposed of; no fixed time or storage bound is claimed while the
  session continues. Characterized by the injected arm of
  `TestRecoveredDrainClaimRetiresDespiteAFailedSave`, which gets no credit for
  in-session disposal after the failure. The mechanism is in code the
  [issue #99](https://github.com/nberlee/mqtt-nats-broker/issues/99)/ [issue #90](https://github.com/nberlee/mqtt-nats-broker/issues/90)
  close-out leaves unchanged against `d784cdb`; it was observed with that change applied
  and not separately reproduced on `d784cdb`. It needs a failed last-claim removal save.
- **A live SUBSCRIBE reclaims a drain that cannot deliver.** A resume can leave a
  drain with no delivery subscription — CONNECT withholds source interest from
  **every** QoS 2 drain when PUBREL subscription setup fails, including drains holding
  only PUBLISH-phase claims that no hold covers, and a restore whose own
  `processQOS12Sub` failed leaves the same shape. A QoS > 0 re-SUBSCRIBE over such a
  drain installs its delivery subscription and adopts it in one step, with the
  terms the client asked for, or answers the filter `0x80`.

  A **barrier-skipped** drain is not in this population: every durable in the PUBREL
  barrier's skip set is intent-bearing by construction, so
  [issue #96](https://github.com/nberlee/mqtt-nats-broker/issues/96)'s hold
  refuses its adoption for as long as the drain object
  exists.

  Two residuals remain:
  - **An already-empty drain reference whose removal write definitely failed is retried
    only by the next resume.** `recoverDrains` revisits it before its no-plans return,
    subject to that pass's own eligibility and skip guards, but there is no periodic pass:
    a connection that never resumes **can** hold that reference, and its consumer, until a
    later adoption or the session's destruction ends it. The failure mode is a retained
    reference, never a lost message.
  - **A closed-but-present delivery subscription under a live `cons[sid]`.** A QoS 0
    downgrade closes the delivery while deliberately keeping the consumer entry until the
    packet's **final-update boundary** — later than any per-filter occurrence — so one
    SUBSCRIBE packet carrying the same filter at QoS 0 and then at QoS 1 reaches the
    existing-consumer arm with a closed subscription and a deferred delete still scheduled.
- **Scope.** A drain survives because the brokers that read the `Drains` record field
  exclude its durable from the orphan sweep's candidates and hand it to teardown as
  this session's own — and that is every broker serving the account, since they all run
  this tree (see the Compatibility boundary). It is scope rather than a rollout
  condition: a broker that did not read `Drains` would let its orphan sweep delete a
  drained durable and lose its started messages, and there is no runtime capability
  gate that would stop it. Same class as the affine scope above.
- An unbounded drain is deliberate: a client that never acknowledges holds one
  durable per drained filter until its session ends.

Shared-subscription QoS 1 redistribution to another member remains permitted. The
QoS 1/2 → QoS 0 re-SUBSCRIBE downgrade replaces a subscription rather than removing
one, and it drains that subscription's started deliveries exactly as a removal does —
see "A QoS 0 re-SUBSCRIBE drains rather than destroys" below.


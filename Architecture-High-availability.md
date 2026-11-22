## High availability

- The broker is **stateless**: all durable state (sessions, retained messages,
  QoS1/2 in-flight, subscriptions' persistence) lives in JetStream.
- Run **N** broker instances behind a TCP load balancer. A client can reconnect
  to any instance; **session takeover** works across instances because it is
  mediated by a NATS-message mechanism, not in-memory state.
- HA/durability guarantees come from JetStream **replicas** (`R3`/`R5`). Size the
  NATS cluster, not the broker, and set `-stream-replicas` to it. The count is required
  and has no default, because the broker cannot see the cluster's size: the config layer
  and `ValidateOptions` refuse a count below 1, a missing stream is created with the
  count, and every existing broker-owned stream must carry exactly it at startup
  ([issue #171](https://github.com/nberlee/mqtt-nats-broker/issues/171)).
- `-stream-replicas` is the only replica setting. Durable MQTT consumers leave
  `Replicas` at 0 and inherit their stream's count: they all live on the
  interest-retention `$MQTT_msgs` and `$MQTT_out`, where JetStream refuses any
  other nonzero count (`JSConsumerReplicasShouldMatchStream`). The two AckNone
  ephemeral observers (the retained index and the session record watch) run on
  limits streams, where JetStream gives a `Replicas: 0` ephemeral one replica.
  There is no consumer replica override, as in nats-server's own MQTT listener.

### Two distinct handoff mechanisms

These are independent and easy to conflate:

- **Broker-replica handoff** — a *broker* instance dies; another broker picks up
  the work. Any broker can serve any client and claim any durable task because all
  state is in JetStream. This works even against a single-node JetStream.
- **JetStream R3 leader failover** — a *NATS* node dies. The stream's Raft group
  elects a new leader among the surviving replicas and continues committing, as
  long as quorum survives. This is a property of the NATS cluster, not the broker.

The **delayed-Will outbox** (`$MQTT_willq`, MQTT 5.0 Will Delay with a surviving
session) exercises both: a Will enqueued on one broker is fired by a surviving
broker (broker-replica handoff), and its claim/publish/delete lifecycle keeps
committing across a NATS-node loss (R3 leader failover). The guarantee is
**at-least-once** *once the outbox record is durably acknowledged and while quorum
and storage remain available*: per-subject JetStream CAS serialises each state
transition, so a recovered duplicate is possible. It is not unconditional no-loss —
QoS 0 is best-effort, a sustained JetStream outage can defeat the immediate-publish
fallback, and a forced process kill can interrupt persistence before the record is
acknowledged. Both mechanisms are
regression-tested under the `mqtt_fulltests` tag — the shared-store simulation
in `will_outbox_test.go` and the real 3-node cluster in
`jetstream_cluster_harness_test.go` (see [CONTRIBUTING.md](https://github.com/nberlee/mqtt-nats-broker/blob/ecbe1a55100d8c258e3bd26aa1d737d524fb8e68/CONTRIBUTING.md)).

Two refinements keep the guarantee tight:

- **Durable termination.** A successful publish is committed `publishing -> done`
  (retried against the record's latest sequence) *before* any cleanup; only then is
  the record deleted (at the `done` sequence). Committing `done` first means a failed
  delete cannot leave a re-fireable `publishing` record — the scanner reaps the
  `done` record instead.
- **Takeover suppression (the delayed-Will anchor).** A delayed Will is suppressed by a
  timely reconnect: an acceptance of the same client before the Will's fire time. The
  evidence lives in the client's authority on `$MQTT_sess`
  ([issue #133](https://github.com/nberlee/mqtt-nats-broker/issues/133),
  `internal/mqtt/will_anchor.go`). A CONNECT whose Will is delay-capable (MQTT 5.0, Will
  Delay above zero, session expiry above zero) allocates an **anchor** in its own
  acceptance batch, `{ord, accept_ord, state: ARMED}`, and every LATER acceptance of that
  lifecycle lowers every standing anchor's `minAt` to its own acceptance time in ITS
  batch. The Will's outbox identity is the anchor's token, `WillID = mqttWillToken(L,
  ord)`, deterministic, so every attempt to enqueue that Will writes the same subject.
  The claimant then decides from one read: suppressed iff `minAt` is set and below
  `FireAt`.

  *Why in the acceptance batch.* A suppression written after the record leaves a window in
  which a crash keeps the acceptance and loses the evidence; written before it, a window in
  which the evidence outlives a takeover that never happened at all. The acceptance batch
  (see "An acceptance is one batch") lowers `minAt` in the same commit as the record and
  the authority, so the evidence exists exactly where an acceptance committed.
  `TestMQTTAcceptBatchReplicatedIndivisible` asserts that indivisibility at the store
  boundary over a real R3 `$MQTT_sess`. What it does **not** do is make the evidence
  conditional on the CONNECT *succeeding*: the batch commits before consumer
  reconciliation, the bind, the lifetime grant and the CONNACK, and an exit between them
  still refuses the connection while the lowered `minAt` stays and will suppress the prior
  Will. That is a disclosed residual in `docs/CONFORMANCE.md`, of the family the
  pre-CONNACK disclosure already covers.

  *Why allocated at acceptance, not at close.* Allocating at close would lose an
  acceptance that arrived between the close and the allocation, would let the lifecycle
  retire under a broker still holding the Will, and would spend capacity no admission
  reserved. The anchor reserves its lifecycle: a lifecycle retires only with no anchor
  left.

  *The anchor transition* (`will-anchor`, lifecycle-scoped) changes exactly one anchor and
  nothing else: ARMED to OWED with `fireAt`, ARMED or OWED removed, or OWED discharged. It
  needs no ownership of the session and is permitted whatever the current generation,
  tenure or pending acceptance say, so the broker holding a Will's disposition completes
  its anchor whatever has happened to the session since. It is idempotent on the anchor's
  identity and target state. Every local disposition and every enqueue outcome maps to
  exactly one anchor action (`mqttAnchorActionFor`, a total function that panics on an
  unmapped outcome): a discarded, immediate or unauthorized Will removes its anchor; a
  delayed Will is made OWED before it is enqueued; a validation refusal, or an
  unconfirmed enqueue whose fail-safe published, discharges it; a confirmed or
  definitely-unsent one keeps it OWED; and the outbox terminal path, in both the worker
  and the terminal scanner, commits the terminal state, then discharges the anchor, then
  deletes the outbox record at its exact sequence. A CONNECT refused before CONNACK removes
  its own anchor through a retained continuation (`dropWillAnchor`), retried with backoff
  until the anchor is removed or reads absent; an orderly shutdown drops it with a
  warning, and the anchor then pins its lifecycle. Abandonment and a teardown claim remove
  the anchors of the pending acceptance they clear.

  *Why dated.* MQTT 5.0 suppresses a delayed Will only for a reconnect that happens
  DURING the Will Delay ([MQTT-3.1.3-9]); once the delay has elapsed the Will is owed
  and must be published ([MQTT-3.1.2-8]). Only a fact that says WHEN the acceptance
  happened can answer both.

  *What `FireAt` is measured FROM.* The **observed close**, never the moment a
  teardown path gets round to consuming the Will. Spec5 [3.1.3.2.2] measures the Will
  Delay from the Network Connection ending, and between that instant and the
  consumption sit the session gate, a clean-session discard and two JetStream round
  trips. `mqttOweWill` is the transition that records the close has been observed, so
  it is where the instant is stamped — on BOTH the owed-now and owed-delayed arms, so
  the field's reach is not something each later reader has to re-derive — and it is
  carried on the CONNECTION rather than the session, because a takeover rebinds the
  session before the displaced connection has finished closing and a session-held
  value would pair one connection's close with another connection's Will. It is
  consumed with the Will and its disposition by `mqttTakeWillLocked` and cleared on a
  discard: the three are one fact. Nothing restores them: the deferred-disconnect park
  takes the Will only at its commit (below), so there is no rollback that could
  restore two of the three.

  A Will consumed while still ARMED has had no close observed separately, so the
  consuming route's own action IS the close and its instant is the anchor. An OWED
  Will with no anchor is an invariant violation rather than that case; the producers
  classify the two apart before computing the deadline, because they are
  indistinguishable to the arithmetic, and the degraded disposition is stated as a
  residual in `docs/CONFORMANCE.md` rather than presented as correct.

  This is the predicate's INPUT, not the predicate: `minAt < FireAt` is the comparison,
  and measuring `FireAt` from the consumption would make the interval in which a
  reconnect can still suppress WIDER than the client configured, so an acceptance
  arriving after the delay had elapsed from the true close could cancel a Will that was
  already owed.

  *A parked delayed Will is arbitrated, not published.* `dischargeDeferredWill`'s own
  arm never publishes a DELAYED Will directly, whatever its deadline: it hands it to
  the outbox so its anchor decides. An elapsed delay decides WHICH reconnects
  qualify, and only the anchor can tell, the qualifying one possibly having happened
  on a broker this one never observed. What happens after the hand-off is
  `enqueueDelayedWill`'s own per-exit contract, below, which still has exits that
  publish without arbitration.

  *A takeover settles an owed Will; it destroys only an armed one.* The takeover tail
  (`discardTakenOverClient`, and T1b's `applyWill` before it) applies
  `mqttSettleWillOnTakeover` to the connection it displaces: an ARMED Will is discarded,
  because a takeover is not a publication trigger and the close was never observed; an
  owed-NOW Will is left to the displaced teardown's `mqttPublishOwedWill`; and an
  OWED-DELAYED Will is consumed into the outbox with its close-anchored deadline, so its
  anchor decides it — suppressed iff a reconnect was accepted before `FireAt`.
  The tail never promotes an elapsed Will to owed-now: the displaced teardown may already
  have returned through its lost-owner exit, leaving the promoted Will no consumer, and
  an elapsed local deadline says nothing about an earlier qualifying acceptance on a
  broker this one never observed.

  The tail is the OWNER because it is running by construction, holds the ownership gate
  and both connections, and does not depend on the displaced teardown still running. The
  baseline it records is the retiring incarnation's `mqttWillFence` when this CONNECT
  re-minted the session (a clean start), otherwise the session sample, which still
  carries the displaced incarnation; either way it precedes this CONNECT's acceptance
  batch. The displaced side's own rebound arm in `settleBoundRejectionGated` applies only
  the armed half (`mqttDiscardArmedWill`): it holds no gate, and the session it could
  sample is already the successor's.

  *A Will leaves its slot only at a commit point.* The slot is written by `mqttOweWill`
  (armed to owed) and by the two dischargers, and every consumer takes at its own commit:
  the gated teardown, the takeover settlement, a disposal's consume, and the
  deferred-disconnect park, whose take is INSIDE its commit (`parkClose`: the uncertainty
  check, the existing-action check, the binding check, the baseline sample, the take and
  the install are one `sess.mu` critical section, with `c.mu` nested in the established
  `sess.mu → c.mu` order). Each refusal of the commit names its consumer:

  | Refusal | The Will | Its consumer |
  |---|---|---|
  | session resolved (ungated), still bound | left in the slot | the ordinary gated teardown the caller retries into |
  | rebound to another client | left in the slot | the takeover tail |
  | detached | left in the slot | the owning disposal, subject to [issue #127](https://github.com/nberlee/mqtt-nats-broker/issues/127) when it also carries a parked action |
  | an earlier connection's action already parked, still bound | taken into this connection's own action | `dischargeDeferredWill`, outside the locks, on this connection's baseline |

  That is totality for the takeover and park handoff, not global Will completion: a
  disposal that meets both a parked action and a live client completes one of the two
  Wills ([issue #127](https://github.com/nberlee/mqtt-nats-broker/issues/127), `docs/CONFORMANCE.md`).

  *The enqueue's outcomes are classified per EXIT, never by error value.* Six of them:
  durability confirmed; the destination unavailable — the service account not
  established, or established and not the one the Will was authorized against —
  refused BEFORE any enqueue effect; the record refused by its own writer validation
  and published by the fail-safe; that validation refusal whose fail-safe also failed;
  the store attempts exhausted and the fail-safe published; and exhausted with the
  fail-safe also failing. Only the second is retainable, and only because nothing
  happened. The distinction is load-bearing rather than tidy: an exhausted attempt
  whose fail-safe refuses the destination returns the SAME sentinel a pre-effect
  refusal does, and retaining on that value would re-attempt an obligation whose create
  may already have landed — a second record for one Will.

  *Retention re-enqueues; it does not publish.* A delayed Will refused for an
  unavailable destination is held on a server-side queue and its ENQUEUE re-attempted
  when the account returns, carrying the original `FireAt`, the authorized account, the
  origin sequence and epoch, and — immutably — the `WillID` (its anchor's token) and
  client-ID hash, so every attempt is the same create-only CAS and the enqueue's existing
  ambiguity resolution applies unchanged. Retained entries are of two kinds
  (`internal/mqtt/will_delayed_retry.go`). A **definitely unsent** one never sent a create
  for its `WillID`, and its retry is the ordinary enqueue. A **possibly landed** one sent
  a create that was never confirmed, and the flag is sticky: its retry is a resolution,
  which re-reads the outbox subject, ends when it finds no record with the anchor
  discharged or the lifecycle retired, and otherwise re-sends the same create-only
  subject; it never takes the exhaustion fail-safe, so an unconfirmable retry never
  publishes. Possibly-landed entries have a retry driver of their own, one timer with a
  per-entry backoff from 500 ms to 30 s. The byte cap, an admission refusal and an orderly
  shutdown discharge only a definitely-unsent entry's anchor; a possibly-landed one keeps
  its anchor OWED, because discharging it would cancel what may be the only durable copy.
  It is a separate queue from the immediate-Will retention, whose
  recovery PUBLISHES: for a delayed Will that would skip the arbitration above, and a
  still-future one would go out before its deadline. Its budget is separate too, so a
  delayed backlog cannot consume the immediate queue's admission capacity. Immutable
  identity is not durable deduplication — after a terminal deletion the same subject
  can be created again — so safety rests equally on every non-retainable outcome
  removing the entry.

  *The claimant's decision* (`decideFromAnchor`) is one Valid read of the client's
  authority, classifying `WillID = (L, ord)`: an anchor that stands decides from `minAt`;
  an anchor that is gone while the authority carries `L` and `ord` is below its allocator
  was discharged, and the record is cancelled (a record that stands after its anchor's
  discharge, a late enqueue or one re-created after its terminal delete, is never the
  anchor's to publish); an authority that does not carry `L` defers to the registry, and a
  RETIRED lifecycle cancels, since its anchors were empty when it retired; anything
  unreadable, or a lifecycle still retiring, defers. The decision reads the authority of
  the record's exact `ClientID`, whose hash must be the subject's token. The anchor is
  allocated by the connection's own acceptance and only LATER acceptances lower `minAt`,
  so a connection can never suppress its own Will.

- **The claimant decides once, and its decision is durable.** The order is CLAIM
  FIRST, then decide. Deciding first and claiming afterwards leaves the decision
  unowned: two claimants can reach opposite verdicts from reads that straddle one
  acceptance, and the loser's verdict is not recorded anywhere to be contradicted.

  1. Claim or reclaim (`pending -> publishing`, or `publishing -> publishing` at the
     scanned sequence), carrying `Decision` and `DecisionCutoff` forward unchanged.
  2. If the claimed record is already LICENSED TO PUBLISH, execute that decision — no
     anchor is read, and whatever acceptances have landed since are irrelevant.
  3. Otherwise decide from the anchor, and license the outcome with one CAS at the
     record's current sequence: publish (staying `publishing`, lease refreshed) or cancel
     (straight to `cancelled` — there is no licensed-cancel `publishing` state, which
     would be a state with two meanings). An unreadable anchor acts not at all: the record
     stays `publishing` and lease expiry re-drives it.

  `Decision`/`DecisionCutoff` are persisted BY the licensing CAS and are immutable once
  set, because a fresh decision per claimant is destructive without needing any leader
  transition at all: a claimant that licensed a publish, published, and crashed before
  the terminal commit would otherwise be recovered by a peer that reads an acceptance
  that landed in between and cancels — the same Will reinterpreted from published to
  suppressed after the irreversible act. `DecisionCutoff` is the authority revision the
  anchor was read at, the evidence the decision was taken under, and it is a POINTER:
  a cancel decided from a retired lifecycle records zero, so a numeric-zero sentinel
  would collapse "no decision" into it. The legal `(state, decision, cutoff)` matrix is
  enforced at every decode boundary and everything outside it is refused.

  The anchor read is one request, but a request runs to its own timeout and cannot be
  cancelled, so the shutdown signals are checked after it and before the licensing CAS: a
  verdict arriving after shutdown began would otherwise license a durable cancel on a
  broker that is leaving. The claim lease is 30 s, and the one input that is NOT derived
  from it is the JetStream request timeout, which is an operator option while the lease
  is a constant — so an account whose effective timeout is not below the default lease is
  **REFUSED at account-manager construction**, the same treatment a bad stream shape
  gets: at or above the lease, a licensing acknowledgement can arrive after a peer has
  already reclaimed the expired record. The check compares against the DEFAULT lease
  deliberately, because tests shorten the lease per-manager and a two-second lease
  against a five-second request timeout is their intent, not a misconfiguration.

  **That check bounds ONE REQUEST, not the worker's licensed lifetime**, and must not be
  read as the latter. `mqttInitiateMsgDeliveryJSA` fans a Will out to subscribers first
  — irreversible and external — and only then waits on `mqttSubsBarrier` before storing
  the QoS 1/2 copy, a wait bounded by SHUTDOWN rather than by the lease. Each
  `processSubs` holds its own barrier entry for its whole run, and creates a JetStream
  consumer per filter; a wait covers only the entries live when it sampled, so SUBSCRIBEs
  arriving later cannot extend it, but one CONNECT session restore carrying a few dozen
  subscriptions on a cluster timing requests out, in flight at the sample, holds it past
  30s. A peer then reclaims the still-`publishing` record,
  reuses the persisted decision and publishes again, with both brokers alive and nothing
  crashed. Bounding the barrier would be worse: the fan-out has already happened, so
  abandoning there would skip the store that protects the racing subscriber and trade a
  duplicate for a LOSS. `docs/CONFORMANCE.md` states the resulting failure boundary, and
  end-to-end phase-aware ownership is a `docs/ROADMAP.md` item.

  `finalizeWillPublish` runs only for a licensed publish and requires the current record
  to carry the SAME decision and cutoff; `ClaimOwner` equality is deliberately not
  required, because after a lease expires a peer may reclaim and republish that same
  licensed decision.

Residuals that keep literal exactly-once impossible:

- *At-least-once duplicate* — the sanctioned one, whose boundary is **external
  publication with no durable evidence of completion**. A crash is one route, not the
  definition. Two triggers: lease expiry with `done` uncommitted (where a crash, a pause,
  a partition and a live broker stalled in the shutdown-bounded `mqttSubsBarrier` wait are
  indistinguishable to recovery — one stall yields two publications, not unboundedly many,
  since the barrier is per account manager and the reclaiming peer is not stalled); and
  enqueue ambiguity, where retry exhaustion publishes immediately through the fail-safe
  while an unconfirmed record may exist and fire later. `docs/CONFORMANCE.md` carries
  both.
Two former classes — *cross-term claimant divergence* and *terminal regression* — both
turned on two broker-authored conditional writes taken from one base across a leader
transition. **Both are retired on a conforming `$MQTT_willq`**
  ([issue #34](https://github.com/nberlee/mqtt-nats-broker/issues/34), 2026-08-16):
leader-local in-flight ownership, election readiness, and the serving leader's
applied-state check close every route. An unconditional source added after startup is
the separate live-configuration-drift residual; startup validation is a snapshot.
`docs/CONFORMANCE.md` records both boundaries.

The reconnect-suppression miss is closed WITHIN a `$MQTT_willq` leader term by the
anchors and the persisted decision. Whether the terminal state that ends the
protocol — `done` — is durable against the write that would take it back is what
[issue #34](https://github.com/nberlee/mqtt-nats-broker/issues/34)
closed: the supported server refuses that write by every route, which makes executing a
persisted decision on recovery safe.

This is a first-release storage format: pre-Layer-2 in-record Wills, outbox records
without an exact client identity or a legal decision shape, and a `$MQTT_sess` stream
without a valid generated epoch are
unsupported and rejected with recreate guidance rather than carried forward.

**Refusal of an unsupported outbox record.** That rejection is a mechanism, not a
policy statement. Every decoded `$MQTT_willq` record is validated
(`validateWillOutboxRecord`): a well-formed incarnation generation, a nonzero
`OriginSessionSeq`, a well-formed `OriginSessEpoch`, a known state, `WillID` and
`ClientIDHash` that are each a nonempty **single subject token**, a `WillID` that is a
Will anchor's token, and the binding
that those two identities name the subject the record is stored on, plus the exact
`ClientID` the acceptance predicate matches on. **Both** decode boundaries validate —
the point loader and the claim scan — so nothing can act on a record that does not
satisfy them. There is no third boundary. The enqueue validates before persisting and
falls to the immediate-publish fail-safe rather than write one; consequently the
claimant is handed only validated records and does not re-check their origin.

Two of those checks answer failure modes the obvious ones do not. Body validation
alone would admit a well-formed record carrying another client's identities stored on
this client's subject, and the decision would then judge it against the WRONG client:
`decideFromAnchor` reads the authority of the record's exact `ClientID`, so a mismatched
body would be decided by anchors that were never this Will's — while
`finalizeWillPublish`'s `WillID` equality
would not catch it (that detects a post-claim replacement, not a body that never
matched its subject). And subject equality alone would admit a dotted identity: NATS
parses these into subject tokens, so a `WillID` of `a.b` would make the subject
`<domainTk><cidHash>.a.b`, breaking the one-to-one mapping between a subject and the
`(cidHash, WillID)` pair it is supposed to name — which is what makes the binding
check meaningful at all, and what keeps `MaxMsgsPer: 1` a per-Will CAS slot rather
than a per-prefix one.

A record that fails is **refused**: never claimed, never published, never
cancelled, and never deleted. Deletion is withheld deliberately — it is a mutation
of state the broker has just declared it cannot interpret, and unlike a
retained-message cache entry the outbox record is the only durable copy of the
Will. Refusal is read-only, so a refused record is **reclaimed by nothing**: no
sweep, fence or reaper will ever remove it. It is logged once per subject (Warn,
then Debug — the claim scan meets it every 5s) with the only remedy there is,
deleting that message from `$MQTT_willq` — recreating the stream is NOT an
alternative, since the seven broker-owned streams are one recreation unit and the only
other route is a whole-bundle reset. A refused record
does not make a cancellation pass unresolved — no fire path will act on it either —
so a reconnect still completes cleanly, and it never contends for a live Will's
subject slot, because a live Will's subject is its own anchor's token and an anchor
ordinal is never reissued.

**Operational residual: refused records are permanent, and permanence has a
running cost on two paths.** Both scans walk their filter serially with one
JetStream message-get per matching record, and neither can skip a record it refuses
— refusing it is what the walk is for.

- *The claim scan.* `scanWillOutbox` restarts from sequence 1 each interval, so `N`
  refused records add `O(N)` requests to every scan on every broker, on every
  interval, indefinitely. A large enough backlog can push a scan past
  `mqttWillClaimInterval` and **delay valid due Wills**.
- *The reconnect path does not pay this cost.* There is no reconnect-time cancel walk,
  so a refused backlog costs only the claim scan above and does not degrade a client's
  connect time.

This is the same accumulation hazard the `DenyDelete` rationale states for the
stream as a whole, arriving by the other route: there, deletion is denied; here, the
broker declines to delete what it cannot read. The refusal is therefore not a stable
resting state to be left alone — the diagnostic asks for prompt cleanup, and an
operator who leaves refused records in place is accepting a growing scan cost.
Deliberately no quarantine stream, no bounded scan and no reaper: each would be a
second mechanism deciding the fate of records the broker has already said it cannot
interpret.

Operational constraints for the coupled streams:

- **Back up, restore, delete and recreate ALL SEVEN broker-owned streams as one unit,
  from one point in time.** There is no supported single-stream or partial procedure:
  startup refuses an account holding one to six of the seven, and refuses a complete
  bundle whose members carry different recovery epochs (see "The seven streams are one
  recreation unit"). A reset discards every client's authority, with its acceptance
  history and its Will anchors, with `$MQTT_sess`, and every pending delayed Will with
  `$MQTT_willq`. Note what that means for the Will: losing the anchors does NOT make a
  pending Will fire, because the reset takes the Will too, and a partial operation that
  loses `$MQTT_sess` while `$MQTT_willq` survives defers an undecided Will on every claim
  pass, its anchor unreadable (a persisted publish decision is still carried out).
  A common epoch detects a bundle assembled across incarnations; it does NOT prove seven
  independently restored snapshots came from one coherent instant, so restore skew
  within one incarnation is undetectable and the "one point in time" is the operator's
  to guarantee: every broker stopped (see "Backing up and restoring the bundle").
- **A reset requires restarting every broker serving the account before MQTT traffic
  resumes.** The recovery epoch is captured once per account manager
  (`as.sessStreamEpoch`); a live manager that outlives the reset retains the stale
  epoch and with it stale session-CAS state. A process restart recreates the manager
  and adopts the new epoch. The all-brokers-stopped precondition is load-bearing for
  the enforcement too: the preflight is a snapshot, so an operator deleting streams
  behind a running broker can still reach the stale-identity paths.
- **A first start interrupted part-way leaves a partial bundle, and the recovery is the
  same reset**: stop every broker, delete whichever of the seven exist, restart. A
  concurrent first start is NOT that state: a broker whose scan overlaps a peer's
  provisioning rescans and admits once the peer has completed all seven (see "The seven
  streams are one recreation unit"). Only a peer slower than the 30 s settle budget, or
  one that died part-way, leaves it refusing.
- **The reset recreates streams with broker defaults.** A supported administrative
  variation — a `Sources` topology on `$MQTT_rmsgs` — is reapplied by the operator
  afterwards; nothing here reconstructs it.
- **`$MQTT_origin` must be DELETED, not kept.** The session-interval register it held is
  no longer defined, and startup refuses an account that still has the stream rather than
  leaving it to accumulate.
- **Per-CONNECT metadata is reclaimed with its scope, not kept for the epoch.** An
  accepted CONNECT writes no permanent record of its own: its outcomes are scoped to its
  lifecycle or to the generation they concern, and are purged when that scope retires
  (see "Lifecycles and generations"). What a generation that keeps serving accumulates
  until it retires, and the anchors a crash leaves, are stated in `docs/CONFORMANCE.md`.
  Monitor `$MQTT_sess` message count and storage; administrative pruning of an
  authority withholds its client's undecided delayed Wills indefinitely, and removing an
  anchor cancels its undecided Will (`docs/CONFORMANCE.md`).
- **The full `$MQTT_sess` configuration is validated at startup** (see "Stream
  prerequisites"), including the exact three-subject set and `AllowAtomicPublish`. A
  stream that merely looked right — one subject space, or batches disabled — would
  fail every CONNECT at the accept batch rather than degrade quietly.

### Two frontends taking over one session from the same base

The session record is the sole arbitration. Two BROKER-AUTHORED CONDITIONAL writes taken
from one base cannot both apply — see the same-base boundary in `docs/CONFORMANCE.md`,
which is authoritative and which every statement in this section is scoped by. What no
CAS can exclude is an **unconditional** write, which carries no expectation to compare;
that route stays open and is why the lineage machinery below exists. What the design
delivers either way is that every interleaving converges on one owner and each client is
told something true.

**Every record write is conditional, base 0 included.** At sequence 0 the header means
*the subject must currently be empty*. Two consequences follow. A create can fail —
10071 for an occupied subject and, deliberately, for a subject load the server folds
into the same code, so **10071 never proves a record exists**; 10164 for contention,
including with an in-process write of any kind. And the pre-proposal check enrolls the
write in the clustered in-process contention checks, which is what makes a concurrent
create fail rather than silently interleave.

That last clause is a **dependency contract, and the evidence for it lives upstream**:
nats-server rejects a write whose subject is already in process
(`jetstream_batching.go:777-782`) and tests that guard directly
(`jetstream_batching_test.go:1576-1586`) and on a replicated stream
(`jetstream_cluster_4_test.go:5158-5164`). This broker's own replicated tests assert the
property that follows — from an empty subject exactly one create is admitted, the loser
is definitely rejected, and the winner's bytes survive — but cannot force two proposals
into the pre-proposal window, because no seam holds a proposal between admission and
apply. That is a limit on what a test here can observe, not on what the broker does.

**A superseded teardown claim re-drives; it never proceeds at base 0.** `clear()` resets
the sequence to 0, so a CONNECT that read a superseded claim as a completed discard would
make its accept save at base 0. That write is refused, and the path that would produce
it does not run. The outcome is typed (`errMQTTClearSuperseded`); four
callers are terminal on it and two re-drive, and each terminal one has its OWN branch,
because a normal outcome logged as a teardown failure sends an operator hunting
something that never went wrong.

**The loop is the contract, not an enumeration of branches.** The design does not
depend on having enumerated every reachable path through the CONNECT's control flow:

- **R1** — any outcome meaning *the base I was going to write at is not current* (a
  superseded claim, a superseded release including one inside `finishAdoptedTeardown`,
  or a definite 10071-class rejection) re-enters at the authoritative restore, from the
  top. No path continues to a write on a base it learned was stale.
- **R2** — every write's base and parent come from the same authoritative read. The base
  is what the re-evaluated clean-start decision produces; the parent is that record's
  identity, with one named exception — an adopted teardown marker's successor parents
  from the marker's `PWID`.
- **R3** — the loop is bounded, and every exit leaves nothing resident at `seq == 0`.

One re-entry is driven by *not being able to know*, and it is the one door that reports
nothing. A CONNECT whose session has an unresolved record write resolves it first, and a
resolution that comes back ours discharges whatever the close parked. When that is a
deferred discard, the discharge runs `clear()` and consumes the outcome — the session
leaves the maps whether the teardown completed or was superseded — so the CONNECT cannot
tell the two apart by asking. It re-reads instead of reusing the object left behind,
which would write at the sequence `clear()` reset to 0 after the base was already stale.
That re-entry is admitted as a **cycle**: the pass it starts performs a fresh
authoritative restore and may run a whole teardown and accept save off it, which is
exactly the work the admission deadline exists to stop. The cycle cap can never be what
refuses there — the arm is reachable at most once per CONNECT, since the restore yields
an object that is not uncertain — so what the admission enforces is the deadline.

R3's second half is not housekeeping. `clear()` resets the object to sequence 0 and
deliberately does not detach its client, and `reconcileResidentOwnership` returns early
on `ourSeq == 0`, because an absent subject is the ordinary state of a session whose
first record has not landed. A reset, still-bound, still-resident object is therefore
unreachable by every reaper the broker has — permanent split-brain, not a leak.

**Which is why the re-drive is a binding state machine, not one disposal primitive.**
The discard runs *pre-bind*, when the bound client is the genuinely old one; the accept
save runs *post-bind*, when it is the connecting client itself. Four transitions:

| | State | Disposal |
|---|---|---|
| **T0** | pre-bind, not resident (the restore's own overdue discard) | nothing to dispose; re-read and restart the decision |
| **T1a** | resident, unbound | evict, tell nobody — there is no connection to notify |
| **T1b** | resident, old client attached | evict, then the ordinary takeover tail: Will drop, flappers entry, 0x8E, close |
| **T2** | post-bind, the connecting client is the bound one | **silent** detach and evict, then re-bind the SAME client to the replacement |

Each disposes BEFORE anything fallible, which is what makes the reset-resident state
unreachable rather than merely unlikely. T2 also hands over the **accept record
transaction**: it ends the transaction on the object it is leaving before switching, so
the deferred close cannot end an old token against a new object and leak the discarded
one's fence. A plain end, never a new generation — epoch advancement is `clear()`'s
mechanism for an object that will be REUSED, and T2 abandons its object instead.

**Two independent bounds, because there are two loops.** Full re-drive cycles are capped
at 3; 10164 create retries repeat one write rather than one takeover, so they draw on
their own cap of 5 with a 100 ms backoff. The two are deliberately unequal: with the
same number, a shared counter is indistinguishable from two separate ones. Over both
sits a 5 s **admission** bound — no new top-level cycle and no new accept-save retry is
admitted after it. It is not a ceiling: an attempt already in progress runs to the
JetStream request timeout, and the nested retry loops inside `claimTeardown` and
`releaseTeardown` are not deadline-checked. On exhaustion the CONNECT is refused, with
nothing resident and nothing bound — the state a fresh CONNECT starts from.

**What this does not close.** The shape this design leaves open — telling two
parentless first-creates racing across a leader term apart from two unrelated ones —
**remains open, deliberately**
([issue #33](https://github.com/nberlee/mqtt-nats-broker/issues/33)).
Every create is parentless, the pair CONCEDES, and that is residual R-create in
`docs/CONFORMANCE.md` —
what conceding says being `0x89` ownership-unsettled since
[issue #86](https://github.com/nberlee/mqtt-nats-broker/issues/86), not `0x8E` —
the principal safety cost of this design, not a gap awaiting a fix. See "Recognising a
forked session record". The other — the window in which a teardown that WON its claim has
already deleted the consumers a surviving foreign record still names — is closed by
the authority: the claim makes the generation noncurrent in the batch that marks the
record, and an unmarked record of a noncurrent generation is never resumed (see "Where a
generation stands").

### Per-run ephemeral consumer identity

The broker owns exactly two ephemeral push consumers per account: the **retained
observer** on `$MQTT_rmsgs` and the **session-record watch** on `$MQTT_sess`. Both are
named from the server run rather than freshly per attempt, and the two are provisioned
by deliberately DIFFERENT protocols.

**Two tokens, drawn independently.** `ephemeralID` NAMES both consumers and both delivery
subjects (`$MQTT_rmsgs_obs_<id>` on `$MQTT.sub.<id>.rmsgs.<g>`; `$MQTT_sess_watch_<id>` on
`$MQTT.sub.<id>.sessw`). The observer's subject also carries a **delivery generation**
`g`, drawn from a per-`Server` counter so no two initialization attempts or resets of one
run share it; the NAME has no generation, so everything below about names holds unchanged
(see "The retained index is ordered by stream sequence"). `ephemeralOwner` is a SECOND,
independent draw carried in consumer metadata. Both are per **`Server`**, minted lazily,
never the node name — which the caller of `NewServer` supplies and two brokers can share.
The nonce is independent because under `ActionCreate` the server compares the submitted
config with the existing one, and every other field a colliding run would submit derives
from the colliding token; the nonce is the only field left to differ, so it is what turns
a name collision into a refusal instead of a silent adoption. It protects **create time
only**: it cannot condition the observer's unconditional delete, and it cannot
discriminate a byte-identical copy of our config, which needs this account's credentials
and is out of scope. Name safety rests on the run's own nuid draw, as the per-attempt
delivery subjects always did.

**The retained observer deletes before it creates.** A repeated named create ADOPTS the
existing consumer at its current position and replays nothing (see "JetStream behaviors
this design depends on"), and the retained index learns of a subject only from this
consumer's callback, the publishing broker's local seed, or a literal filter's
authoritative load — a WILDCARD subscription has nothing else to consult. So a retry that
adopted an observer already drained by a discarded manager would serve no retained message
for the life of the process, silently. The observer therefore establishes ABSENCE first:
delete the derived name and require a DEFINITE outcome (success, or consumer-not-found,
which is success too), with one re-attempt, and on a second ambiguity fail the
initialization closed rather than create over a consumer whose position is unknown.
Freshness comes from the protocol order, never from inspecting the create response, which
cannot distinguish a fresh consumer that has already delivered from an adopted one.

**The watch creates without deleting.** It is `DeliverNew`, so it has no historical
position to lose by adopting its own consumer, and its two gaps are both covered: an
observation missed while no manager exists concerns no resident session (residency
requires a manager), and one missed while the manager is live is recovered by
`reconcileResidentOwnership`. Adding a destructive window would buy nothing.

**What a rollback may delete: a CONFIRMED create, and nothing else.** No error can
distinguish "our create landed" from "a foreign consumer now occupies that name",
because both the standalone and clustered paths return structured errors BEFORE they
look the existing consumer up — so deleting on the strength of an error could remove a
live peer's consumer. A create whose RESPONSE was lost is therefore left alone; the
next attempt of the same run reconciles it (the observer deletes it definitely, the
watch adopts it as config-identical), and failing that `InactiveThreshold` does. The
rollback is BEST-EFFORT and is not part of the cardinality guarantee: what it buys is
promptness for the attempt no retry follows — `Start`'s last, after a refusal or a
cancelled start (`Start` retries every availability failure within the run; see "Startup
retries"). That "no retry follows" is the common case rather than a guarantee, because a
CONNECT can be queued on the manager mutex while the eager initialization fails; the
startup cancellation abandons such an attempt, `getOrCreateMQTTAccountSessionManager`
refuses to create a manager once the server is marked not-running, and what remains is a
stated residual.

**What this guarantees, and what it does not.** Where an initialization attempt is
repeated within one server run, cardinality stays at AT MOST ONE consumer per (server
run, account, purpose) whatever the attempt count. It is not a claim about strays in
general: see `docs/CONFORMANCE.md` for the five residual statements, including that a
consumer stranded by a crash, a replacement, a lost rollback delete, an unreconciled
ambiguous create, or the normal shutdown of a successfully started broker remains
`InactiveThreshold`'s business, and that across rapid restarts cardinality is bounded by
restart rate × inactivity window rather than by one consumer per purpose globally.

**Consumer metadata** (`mqtt_nats_broker_owner`, `_purpose`, `_run`, `_schema`) is sent
on every create, because a create-or-update that omits custom keys WIPES them. Its only
machine reader is the server's own equality check; no broker code branches on it, and
an operator or a future sweep is the human reader. A `_schema` mismatch REFUSES, so an
unsupported shape is never adopted or rewritten.

### Startup retries

Tracked in [issue #177](https://github.com/nberlee/mqtt-nats-broker/issues/177);
`internal/mqtt/init_retry.go`.

`Start` initializes the account's session manager eagerly (every replica runs the
delayed-Will claim loop without client traffic), and that initialization is the first
thing that needs every broker-owned stream and both ephemeral consumers answering. A
JetStream that answers `$JS.API.INFO` can still have assets whose raft groups are
electing leaders, so one request can go unanswered. `Start` therefore RETRIES the
initialization within the same server run — the per-run identity above is what keeps
retries at one consumer per purpose — until it succeeds, meets a refusal, or its context
ends. There is no budget: an exit in embedded mode shuts the local JetStream peer down
and restarts the recovery being waited for, and no finite default can tell slow recovery
from permanent unavailability. `/readyz` stays 503 meanwhile; a warning names the attempt
and its error, at most every 10 s, with a backoff of 1 s doubling to 15 s.

**What is retried, and nothing else** (`mqttStartupRetryable`): a JSA request that timed
out (`errMQTTJSARequestTimeout`, which every reply wait's timeout matches, its message
unchanged); a subscription flush that timed out or ran during a reconnect; a transport
no-responders status (503 with no JetStream code); JetStream 10008, 10118 and 10119 (no
meta leader, stream or consumer offline) — not 10194/10195, which the server also uses for
assets it does not support; and the two observer-occupant answers below. A request the
connection refuses to publish before writing anything (`ErrMaxPayload`, `ErrBadSubject`,
`ErrHeadersNotSupported`) ends startup: the sender records that refusal on the startup
window itself, so it ends startup whether or not the request's waiter is still waiting;
any other publish error is as ambiguous as the timeout it ends in. A service
subscription the server refuses for the connection's subscription limit
(`ErrMaxSubscriptionsExceeded`, recorded while the flush succeeds) ends startup too:
nats.go records that refusal as one value, so a connection whose last error is it counts
as at its limit. Every refusal — a nonconforming stream, the partial-bundle refusal (which
a timed-out first creation can leave behind; whole-attempt retry does not get past it),
`JSConsumerAlreadyExists` from another run, an unsafe Will timing — ends startup.

**Retry-safe ordering.** A failed attempt joins its JSA sender before it returns, so
nothing it queued is published after the next attempt began. A CREATE the server accepted
can still APPLY after the next attempt's definite delete; the observer's next CREATE then
meets a consumer whose delivery subject (a per-attempt generation) differs and is refused
as `JSConsumerAlreadyExists`. The attempt reads that consumer's info — a positive
observation of a present record — and if its `mqtt_nats_broker_run` metadata is this
run's owner nonce, fails retryably (`errMQTTOwnEphemeralStray`) so the next attempt's
definite delete removes it; a consumer gone by then is retryable too; a foreign nonce
keeps the refusal. A lookup JetStream does not answer yet is repeated in place, with no
delete in between, until it does. The read adopts nothing and proves no absence; the
delete that follows stays unconditional by stream and name, as above.

**Cancellation.** One server-level startup cancellation covers every attempt in the
window — `Start`'s and a CONNECT's — because a manager can only be created inside it; the
window opens before the listener accepts anything, so a CONNECT that drives an attempt
before the eager initialization begins observes it too. It is closed when `Start`'s
context ends, and when any attempt in the window — `Start`'s or a CONNECT's — meets a
refusal or a permission failure: that attempt records the failure on the window and
cancels before it releases the manager lock, so `Start` returns it and no further attempt
begins. Every reply wait of an attempt's JSA assistant, the bundle preflight, the steps
between streams and consumers, and each service subscription (before its SUB and after
its barrier) observe it; a subscription flush in progress (nats.go, up to 10 s) does not,
so a signal ends startup within one flush. On success the window closes and the installed
manager's assistant is disarmed: a request that begins waiting afterwards cannot observe
it, and one already waiting on the success race reports it once. A context that ends at
the moment of success leaves the success standing; `run`'s own shutdown follows.

**A failed `Start` returns ownership only when nothing of it runs.** It waits for the
server's whole shutdown lifecycle (`BeginShutdown`'s completion, not the bounded
`Shutdown`) before returning, because the caller closes the NATS connection and the
embedded server next. Unbounded, like `run`'s own shutdown wait; the orchestrator's SIGKILL
is the final bound.

**The permission policy is a policy, not an attribution.** The verdict belongs to the
ATTEMPT, whichever caller drives it: attempts are serialized by the manager lock, and each
records the service connection's `LastError` as its baseline when it begins. The
manager's own service subscriptions are checked synchronously: `LastError` is recorded
before each SUB and compared after a barrier (`processSub`'s flush for a `$MQTT.sub.`
subject, a new one for the `$MQTT.JSA.` reply subscription, so no subscription costs more
than one flush). Publication denials are asynchronous — a denied request times out — so a
`LastError` that is a permission violation and differs from the attempt's baseline fails
the attempt when it ends, inside the occupant lookup's loop, and before a successful
attempt installs anything (its confirmed consumers are rolled back). A permission failure
of any attempt in the window, a CONNECT's during `Start`'s backoff included, is recorded on
the window and cancels startup, so `Start` returns it; its own next attempt never takes
that violation as a fresh baseline. A violation a later error replaced before the check is
missed, and that request keeps timing out; the backend's asynchronous error handler has
already logged it.

### The retained index is ordered by stream sequence (issue #63)

Tracked in [issue #63](https://github.com/nberlee/mqtt-nats-broker/issues/63).

Retained state is durably arbitrated by `$MQTT_rmsgs` itself: one record per topic
(`MaxMsgsPer: 1`), a write evicts the record it replaces at store time, and an empty body
is the deletion. What a broker SERVES from is a volatile index, `as.retmsgs` plus the
`rmsCache` copy, and the index has three writers that observe the stream at different
times: the **retained observer** (this broker's ephemeral `AckNone` push consumer), the
publishing broker's synchronous **local seed**, and the **authoritative load** a SUBSCRIBE
issues. The index decides which subjects are replay CANDIDATES; a value is always served
from the cache or from that load. So the two failure classes differ: a subject MISSING
from the index is replayed by nothing, while a SUPERSEDED value in the cache is served
until the cache entry ages out. Two mechanisms close the first and narrow the second, and
neither subsumes the other (`internal/mqtt/retained_index.go`).

**Ordering: one arbitrated writer.** Every index mutation goes through
`applyRetainedLocked(subject, seq, value or deletion, origin)` under `as.mu`, against W, the
stream sequence of the last observer delivery committed in an unbroken run of consumer
delivery sequences:

1. A zero sequence is refused.
2. The record the index already names (equal sequence, live) may hydrate the cache — before
   the next rule, because a cold load of the current record normally reads a sequence the
   observer has already committed. An equal sequence on a placeholder is refused.
3. A seed or load at or below W is refused: the observer committed that record, or skipped
   it because the stream had superseded it with a record it delivers later.
4. Anything older than the entry, live or placeholder, is refused.
5. Otherwise it is applied. A deletion the observer commits removes the entry outright (W
   reaches its sequence in the same critical section, so rule 3 refuses every straggler);
   a deletion any other writer sees ahead of the observer leaves a **placeholder** — an
   entry carrying the deletion's sequence, invisible to every reader — so a delayed older
   value cannot walk back over it. The observer prunes a placeholder once W passes it, and
   only if the entry is still that placeholder.

An undecodable record and a JetStream subject delete marker are deletions AT their
sequence, so a delayed corrupt record no longer evicts a newer value. A literal filter's
load is a writer like the others, so it INDEXES a subject the index was missing, and a
later wildcard SUBSCRIBE finds it. The load's no-message answer carries no sequence and is
handled apart: it drops the cached copy, changes nothing when the subject was forced in
unindexed (collected sequence 0), and otherwise acts only on the exact sequence the index
recorded — deleting it at or below W, turning it into a placeholder above W, where it is
still the ordering protection against an older straggler.

**Loss: ordered-consumer semantics on the observer.** No watermark repairs an application
that never ran, and an `AckNone` delivery that nats.go dropped for a slow subscription, that
a reconnect lost, or that a consumer reaped by `InactiveThreshold` never sent runs no writer
at all. The observer tracks the consumer delivery sequence from each reply (see "JetStream
behaviors this design depends on") and is marked RESETTING by any of three detectors: a
delivery whose `dseq` is not the last committed plus one (a loss, or a duplicate or
renumbering after a consumer leader change); an idle heartbeat whose `Nats-Last-Consumer`
is past the last committed delivery (a lost TAIL, which no later delivery would reveal);
or three heartbeat intervals with no delivery and no heartbeat (the consumer is gone or
the connection is down). While resetting, nothing is committed.

Generation identity is the **subscription**. A delivery reaches the callback with its
original stream subject and an ACK reply naming a consumer whose name never changes, so
each generation has its own deliver subject `$MQTT.sub.<id>.rmsgs.<g>` and its own
subscription, and the commit — one `as.mu` critical section after decoding and the test
gate — re-validates that the callback's subscription is the current one and that the
observer is not resetting, then advances `dseq`, applies the record and advances W
together. An application parked across a reset is refused there.

`retainedObserverLoop` owns every reset, and is started only once initialization has
provisioned the observer: before that, initialization owns the consumer, its rollback and
its subscription cleanup. At most one attempt per heartbeat interval, whatever wakes it.
An attempt deletes the name and requires a definite outcome (an ambiguous delete defers to
the next eligible tick — mid-run there is nothing to fail closed, and the index keeps
serving), subscribes a fresh generation, installs it, resets `dseq` and flushes the cache
in one critical section BEFORE the create (the consumer may deliver before its create
returns), unsubscribes the previous generation, and creates the consumer under the same
name with `DeliverByStartSequence` at W+1. A create error of any shape leaves it resetting;
the next attempt's definite delete also reconciles a create whose response was lost.

**Why W+1 is complete for what it repairs.** The stream holds only each topic's latest
record and no global limits, so every subject whose latest record is past W is redelivered:
a lost add, replacement or tombstone that still has its record. What it cannot redeliver is
a change whose record no longer exists — a lost replacement that TTL-expired before the
resume. The flush is for that case: after it every SUBSCRIBE reads the stream, and the
no-message arm removes the predecessor. The arms that stay bounded by the cache TTL rather
than closed are stated in `docs/CONFORMANCE.md`, "The retained index is ordered by stream
sequence, and a lost application is repaired".

Sourced topologies use DESTINATION stream sequences throughout (the reply and the load
both carry them). `SubjectDeleteMarkerTTL` on `$MQTT_rmsgs` itself was evaluated and
declined: markers require `AllowRollup`, which the shared stream shape refuses because any
NATS writer with publish permission on the stream's subjects could purge up to the whole
stream with one `Nats-Rollup` message, and correctness does not need them — they would only
reclaim index entries for expired records earlier, and a marker delivered through this
observer can be lost like any delivery. A marker sourced in from an upstream that has them
is recognised before decoding and applied as a deletion.

### The session-record watch

Ownership of a session changes only by a write to its record subject on `$MQTT_sess`,
so **observing that stream is observing every ownership change** — and a session
nobody writes about needs no revalidation at all. What one observation establishes is
that the record MOVED, and so is no longer ours; it identifies no successor, and no
route downstream of it may claim one (see "Only a held successor licenses a takeover
claim"). That is what lets convergence cost nothing per quiet session.

**The watch is not a durable channel either, and the design does not claim it is.** It
is one ephemeral push consumer per broker per account (`AckNone`, `ReplayInstant`,
`InactiveThreshold` 5 minutes, delivered to a `$MQTT.sub.<ephemeralID>.sessw` subject
on the **service** connection so the recommended client ACL still holds), created only
once EVERY stream in the provisioning table has been created and validated.

That ordering is a leak fix, not a preference, and so is the consumer's **name**. Both
per-broker ephemeral consumers — this one and the retained observer — are named from
the server run's own identity rather than freshly minted per attempt, because
initialization really is retried: `startMQTT` opens the listener before `Start`
initializes the manager, so a CONNECT arriving in that window drives initialization
itself, and a failed attempt is retried by the next CONNECT or by `Start`'s own call
until one succeeds or `Start`'s failure tears the server down. A derived name means the
next attempt asks for the SAME consumer. See "Per-run ephemeral consumer identity".
The pair is still provisioned in order (`mqttProvisionEphemeralConsumers`): the watch
is created last, and a failure there rolls back what this attempt confirmably created.
Its delivery state is not
quorum-replicated and it runs without flow control, so a leader change, a slow service
connection or an in-flight socket loss can **duplicate or drop** a delivery. The
guarantee lives in the pair:

- **the watch owns latency** — duplicates are inert, because every watermark advances
  by `max` and `evictRunning` coalesces observations onto one worker per client;
- **the committed-read backstop owns convergence** — `reconcileResidentOwnership`, one
  read per resident session on the periodic pass.

`DeliverPolicy` is **`DeliverNew`**, unlike the retained-messages consumer: a resident
session can only exist on this broker after the manager (and therefore the watch)
exists, so no historical record concerns a resident, while `DeliverAll` would replay
every record ever written into the no-local expiry reconcile at every manager start.
The filter names the record space exactly — `domainTk` carries its trailing dot, a
domain is one token and a client-ID hash is one token, so a single trailing wildcard
matches every record subject and nothing else.

**A read can only ever be a trigger, never a verdict**, and the asymmetry is the
point: "the subject moved" is provable from committed state; "the subject did not
move" is not. Every classification still happens in the eviction worker, under the
record fence. The backstop is reached only after the periodic pass's own
`recordTxOpen`, `seqUncertain` and armed-rejection arms have each taken their
`continue`, which is what stops it from rediscovering a local ambiguity as if it were
a peer's write.

Two shapes trigger, and the second is the one no sequence comparison can see:

- **the record MOVED** past our acknowledged sequence — feed the eviction trigger,
  exactly as a delivery does;
- **the record is GONE** while we hold a non-zero sequence — there is no newer
  sequence to compare against, so the backstop **arms the ownership marker**
  (`markWriteRejectedLocked`) and the existing rejection settlement converges it: the
  probe re-attempts the save, a CAS against an empty subject is rejected, and
  *rejected with the record gone* is already classified foreign. This adds an arming
  SITE, not a mechanism or a verdict, and the marker's point-of-use predicate is
  unchanged. It also inherits that settlement's PACKET-DRIVEN property for a bound
  session — the unbound half refuses while a client is attached, the bound half runs
  pre-dispatch on that connection's readLoop — so unlike the moved-record shape, this
  one does not converge a bound client that never sends again (`docs/CONFORMANCE.md`).
  Absence IS an ownership fact: production contains
  exactly ONE deleter of a session record — `releaseTeardown`, at a marker sequence a
  claim CAS won — so a record can only vanish under a party that first claimed it. The
  bound outcome is `0x89` ownership-unsettled
  ([issue #86](https://github.com/nberlee/mqtt-nats-broker/issues/86)),
  because record absence is an ownership fact and not a successor fact.
  `docs/CONFORMANCE.md` records what that leaves.

**Observing our own writes is new, and one shape of it is dangerous.** The old channel
never delivered this broker's own stores; a stream watch delivers everything. A save
that LANDED with its response lost arms `seqUncertain` and leaves the acknowledged
lineage pair stale, so the delivered record is strictly past `sess.seq` and lineage
would read our own bytes as unrelated — evicting the rightful client over
its own write. Two layers answer it: before the write settles, the writer's open
record transaction refuses the worker's fence; after it arms, the worker's **digest
arm** (`evictOwnLanding`) recognises the record as the attempt's own bytes, using the
resolver's identity test verbatim, and defers to the resolver without deciding
anything. The same refusal covers the case with NO bytes to compare: while an attempt
is unresolved, an unusable load (absent, unreadable, undecodable) may not concede at
all, because the trigger can be that very write — the backstop
reaches this path carrying no record at all, so nothing else can screen it. The record's
`Origin` is used only as a **spawn filter** on the delivery
path — `Origin` proves no authorship, so the backstop deliberately passes no record at
all and re-triggers whatever the fast path skipped. A record the callback cannot
decode still feeds the trigger; returning early there would discard the observation
for exactly the records most likely to matter.

**A refused eviction is not lost.** `evictDecided` records the highest trigger a
decision actually consumed; a refusal (held gate, busy fence, digest deferral,
exhausted retries) leaves `evictLatest` ahead of it, and the backstop re-fires. The
entry that carries that accounting therefore outlives its workers, so pruning it is
one rule in one helper — **the map must still hold this exact entry, no session may be
resident for the hash, and no worker may be in flight** — applied from both eviction
cleanups, the no-local expiry worker's cleanup (the two kinds share one entry),
`removeSession`, `removeSessionIfCurrent`, and the backstop's own scan.
Shutdown stays the one exception: it nils the whole map.

**What is closed and what is not.** A quiet session converges within delivery latency
of any remote ownership write, bounded by the next backstop pass that reaches it, and
absent any write ownership provably never moved. What remains is the serving window
between an observation and the worker's decision. Nothing recreates a deleted or
inactivity-reaped watch consumer under
a live manager — the watch then stays absent and the backstop alone converges, until
the next manager start.

### An ambiguous record write is settled by a CAS, never by a readback

A save whose outcome is UNKNOWN — a timeout, a lost response — leaves the session
UNRESOLVED with the identity of the write it attempted: the CAS base sequence, a digest
of the exact bytes, and **those bytes as framed for the wire**. Settling it is a
classification of the record against that identity, and three of its four answers are
reads:

- **past the base with a matching digest** → it landed and only the response was lost;
  adopt the sequence it landed at;
- **moved otherwise** → that record is authoritative and not ours; detach and evict,
  never write;
- **unreadable** → nothing is known; write nothing, delete nothing, retry later.

The remaining two answers are not verdicts at all. The first is **the record still at
the attempt's own base sequence**. JetStream returns its contention rejection *while a
write for the subject is in process upstream*, so a proposal that has not committed yet
can commit a moment later; concluding "our write did not land" there would discard the
digest that identifies that late landing as OURS, and the session's next save would be
CAS-rejected, find a record whose bytes matched nothing it knew, and evict the session
over its own write.

The second is **an absent subject**. It is tempting to read "gone" as proof that the
attempt is dead — its CAS can certainly not be ACCEPTED against an empty subject — but
acceptance is not the question. In a clustered stream the expected-sequence check runs
only BEFORE the proposal (`canConsistencyCheck := !isClustered`, nats-server v2.14.4
`server/stream.go:6247`), so a proposal already accepted into the log applies whatever
happened to the subject meanwhile, INCLUDING an exact-sequence delete — and this broker
issues those (only `clear()` now). Disposing on absence therefore
reproduces the same late-landing false-foreign shape, one arm over.

**So both cases are settled by a CAS: the attempt's exact bytes are RE-SENT at the
same base sequence.** That is an arbitration, not a repair. A success proves the attempt's
CONTENT durable at the sequence it reports; a rejection
proves the subject moved, and one further read (through the same classification helper,
so the two cannot drift) classifies WHAT is there — never by whom, which no record can say
([issue #86](https://github.com/nberlee/mqtt-nats-broker/issues/86)): ours if
the original landed in the window, not-ours
if the record moved to other content, **unresolved** if it is at base again (contention)
or unreadable, and for an absent record whatever the REJECTION KIND says (below: 10164
defers, 10071 is fail-safe foreign). An ambiguous re-attempt keeps the identity EXACTLY
as it was: it names whichever of the two proposals lands. The re-send is byte-identical
rather than a re-marshal because the caller KEPT its mutation and memory may have moved
on — a
re-marshalled body's digest could no longer match what a later read compares against.

For the gone case the re-attempt can never be accepted, and that is not its purpose: what
it extracts is the REJECTION KIND. **10164** means a write for this subject is in process
upstream — possibly the original, accepted before the delete and still to apply — so
nothing is settled and nothing is disposed. **10071** means no write is in process, which
is the best evidence available that the original went with the record; it is classified
foreign FAIL-SAFE rather than proven, because an unconditional foreign write carries no
expectation for any check to compare and so is excluded by nothing (the same-base
boundary in `docs/CONFORMANCE.md`).

The pass is single-shot: the periodic pass is the retry cadence, and a retry loop would
hold the record fence across an unbounded number of round trips. It costs at most three
JetStream requests (read, re-attempt, classifying re-read) of record-fence occupation,
plus whatever the landed continuations do — which is the pre-existing landed-arm cost made
more frequent, not a new hold class.

**The invariant does not rest on "only one of them commits".** For two broker-authored
conditional writes the shared CAS base makes the second impossible — the same-base
boundary in `docs/CONFORMANCE.md`. It is NOT transferable to the unconditional foreign
write that remains reachable: that route's reachable order is the re-attempt admitted
first and the foreign body landing afterwards, which supplies no acknowledgement for
this broker to adopt.

**The invariant is that an ours-landed settlement always leaves a state reachable by the
original landing with its response lost.** Content identity is the digest, ordering
identity is the committed sequence, and no consumer of either asks *which* proposal
landed: a register's `ClaimSeq` sampled at the stale base is still older than every later
owner's claim, the delayed-Will fences compare captured baselines against actual
sequences, and a remote broker's persist observation triggers the same classifying
eviction attempt against its stale resident as a landed original would (refusable, per
the recognition section; a refused attempt leaves convergence to the local triggers).

Two consequences are stated rather than hidden. **"It did not land" ceases to be a
reachable verdict**, so a kept mutation is never rolled back and a caller registers only
what it withheld for want of PROOF (`retainOnLanded`); for operations the client was never
positively acknowledged for — a SUBSCRIBE with no SUBACK, the 3.1.1 UNSUBSCRIBE whose
error closes the connection, a refused CONNECT's lifetime grant — the ambiguity now
completes rather than aborts, which was always a legal outcome and is now the deterministic
one. The v5 UNSUBSCRIBE is the one ACKNOWLEDGED case, and its UNSUBACK is made truthful:
the packet snapshots the true per-filter reasons before overwriting them with 0x83, and
the packet tail puts them back if a flag set by **that attempt's own landed continuation**
is observed — never a session-state predicate, since `seqUncertain` is cleared by a foreign
disposition too and can be re-armed by a different attempt. A connection the settlement
DISPLACED is not acknowledged, and what makes that hold is the **DISCONNECT claim read
inside the enqueue's own `c.mu` critical section**: a displacement notifies through that
claim and the session-record observation (`deliverSessionRecordObservation`) holds no
lock of ours, so any check made and released
before the enqueue is a check-then-act and an acknowledgment appended behind the
displacement's DISCONNECT would violate
[MQTT-3.14.4-1]. The tail also samples ownership (`sess.c == c` under
`sess.mu`, rather than the asynchronous close flag), but that half is defensive: every
displacement that can reach the tail has a written CONNACK and therefore consumes the
claim, so removing the sample changes no reachable outcome today. It states a different
fact — "this session is no longer mine" — for a future detach-without-notifying path.
And **a genuinely wedged proposal keeps the session unresolved across passes** instead of
being cleared by a guess — the availability side of the trade, where unresolved is a
posture every caller already handles and a wrong verdict is not.

Foreign soundness is per-arm and scoped to a **non-zero base**, and only ONE arm is a
proof: a subject moved past the base with other content can never accept the attempt's CAS
and can never be its landing. The gone arm is fail-safe (above), and a record BELOW the
base is
impossible within a stream incarnation (sequences are monotonic, so a subject deleted and
re-created lands higher) and implies a reset or re-provisioned store, so it is classified
foreign **fail-safe** — never adopted — rather than proven.

**Base 0 is not excluded, because the create is not unconditional.** Every record write
carries the header at every sequence, 0 included, where it means **the subject must
currently be empty** — so base 0 flows through the ordinary arms. *Gone* re-attempts,
and acceptance against an empty subject proves the create ours; *at base* stays
unreachable at 0 because stream sequences start at 1, which is a property of the store
rather than an assumption; *moved* is ours on a digest match and otherwise foreign, or
forked when the lineage test below says so.

### Recognising a forked session record

The foreign arm above is sound about one thing and silent about another. "The subject
moved past my base with other content" proves the record is **not ours**. It does not
prove the record **succeeds** ours, so it does not license evicting the client with
**0x8E "session taken over by a new connection"**, which instructs that client to stop
reconnecting under this session.

The two shapes are genuinely different events. A write that is **not** conditioned on the
subject at all — carrying no `Nats-Expected-Last-Subject-Sequence`, so no check compares
it — can land on our base and discard our record under `MaxMsgsPer: 1`. The survivor then
CLAIMS our own parent rather than DEMONSTRATING succession. That is all the record
establishes: it does not settle whether a takeover occurred, and a live competing owner
adopting such a write produces this same shape
(`TestMQTTForkedRecordE2EWithALiveCompetingOwnerPublishesTheWill`). What the verdict
withholds is the ASSERTION of a takeover, not the possibility of one. Two brokers can
reach the takeover conclusion about each other from that one event.

A cross-term race between two conditional writes cannot produce this shape: that route is
closed by the same-base boundary in `docs/CONFORMANCE.md`. The recognition exists for the
unconditional write, which a CAS cannot exclude by construction.

A sequence cannot distinguish them, and neither can a counter: a per-write epoch is a
branch-local Lamport counter, and a competing branch that never read our record can advance
above us and then look like our successor. What distinguishes them is **ancestry**, so
every `$MQTT_sess` record carries a parent pointer — `WID`, the write's own identity, and
`PWID`, the identity of the record it was derived from. Two records carrying the same
`PWID` CLAIM one base. "Sibling" is shorthand for that claim throughout, never a proof
of descent: restore adopts `WID`/`PWID` without validating provenance, and every
conclusion drawn is negative — such a body does not establish a takeover.

**The rule** (`classifyRecordLineage`, `sess_fork_lineage.go`) is consulted at exactly one
place in each caller — the branch that has already concluded foreign — behind that
caller's existing `Sequence > baseSeq` gate, and it emits only **forked** or
**not-forked**:

1. `ackWID != "" && ackPWID != "" && found.WID != "" && found.PWID == ackPWID &&
   found.WID != ackWID` → **forked**;
2. anything else → not-forked, which is the pre-lineage behavior exactly.

**The incarnation generation is deliberately not consulted.** Record identities are
globally unique, so a parent match names one actual record whatever generation wrote it
— a CLAIM of descent from it, never a proof, since restore adopts the pair unvalidated;
a generation mismatch adds nothing to that, and consulting it would hide the fork this
rule exists to catch.

**A CREATE IS PARENTLESS**, by design rather than by omission.
`parentForNextWriteLocked()` returns the record we are acknowledged for and nothing else,
so a session holding none writes `{c, ""}`.

`clear()` zeroes `wid`/`pwid`: the session is acknowledged for nothing once its record is
deleted. No identity crosses the teardown re-mint, so the sibling of base `a` written
after tearing `a` down is `{c, ""}`.

A create inherits no identity from a retired record or interval: an inherited identity
can outlive the interval it named, and then fires the same verdict a true fork would.

What that concedes is the PARENTLESS CREATE PAIR: two records both carrying no parent, so
arm 2's `ackPWID != ""` conjunct concedes from either orientation and the erased side
cannot recognise the pair as siblings. The erased side answers `0x89`
ownership-unsettled
([issue #86](https://github.com/nberlee/mqtt-nats-broker/issues/86))
rather than asserting a takeover nothing arbitrated: the unrecognisability is the
residual, but the claim it produces is truthful.

A create is conditional too (base 0 means *the subject must currently be empty*), so the
cross-term create route is covered by the same-base boundary in `docs/CONFORMANCE.md`
like every other broker-authored conditional write. The CONCESSION stands because the
shape is reachable without it — an unconditional foreign write, or an out-of-band
deletion followed by a create, produces a parentless record beside ours just as well. It
is a residual in `docs/CONFORMANCE.md`
([issue #33](https://github.com/nberlee/mqtt-nats-broker/issues/33)), pinned end to end by
`TestMQTTCreateForkE2EAnswersUnsettledToTheDisplacedClient`. It is a residual conditioned
on EVIDENCE, not on a rollout: it stands unless a route is found that produces the verdict
without also producing the false ones.

**`$MQTT_origin` is REFUSED, not merely unused.** An account still holding the register is
an unsupported persisted shape under "Compatibility boundary", so a lookup-only preflight
runs before the provisioning loop and fails startup with delete guidance
(`mqttRefuseRetiredOriginStream`). It cannot be a provisioning-table row, because
`ensureBrokerStream` CREATES an absent stream before it validates one. Absent proceeds;
present is refused; any other lookup failure fails startup rather than being folded into
absence.

Sibling-hood is defined against the **acknowledged** pair, never the in-flight attempt:
with acknowledged `{a,p}` and attempt `{c,a}`, survivor `{b,p}` is the fork, `{d,a}` is
child-shaped, and `{c,a}` is our own late landing (recognised by digest before lineage is
reached). Child-shaped is a lineage verdict and nothing more: it says our record was read
before that write, not that its author holds the session now.

All four conjuncts of arm 2 are load-bearing, and the last one is the least obvious:
`storeFramedSessionMsg` replays our acknowledged bytes verbatim and a clustered
duplicate proposal can land them at a higher sequence, so without `found.WID != ackWID`
that replay is reported as a fork of itself.

**The lineage never decides that a write landed.** `mqttAttemptOurs` and
`mqttRepairSaveLanded` credit void-register verdicts and run landed continuations, and an
identity match is not proof that an attempt's *bytes* are durable — the digest comparison
remains the only thing that licenses them.

**Five classified paths** consult it, and every one of them keeps the disposition it
already had, changing only what is reported:

| Path | On a body claiming our parent |
|---|---|
| definite rejection, **bound** (`sess_rejected_write.go`) | `mqttBoundUnsettled` → **0x89** and the ORDINARY close bookkeeping. Deliberately not the foreign arm's shape — but the difference is the DISPOSAL, not the Will: that arm consumes the Will too ([issue #86](https://github.com/nberlee/mqtt-nats-broker/issues/86)) |
| definite rejection, **unbound** | the same foreign disposition, with the forked vocabulary. It passes `nil` for the client, so the helper returns before the notification and *nothing observable differs*; the arm exists so the classifier has one meaning everywhere |
| ambiguity resolution (`sess_uncertain.go`) | the same foreign disposition, verbatim — the same eviction, residency, continuation and parked-action treatment — with the forked vocabulary |
| CONNECT-time classified saves (`reconcileResumedConsumers`, `applyRequestedLifetime`) | the same disposition, forked vocabulary. Their **10071** arms read once and classify — the only I/O the mechanism added, on a pre-CONNACK rejection path |
| the persist observation (`evictDisplacedOnRemotePersist`) | the same eviction — the record provably moved with content that is not ours — with the forked vocabulary, and the displaced incarnation's **delayed-Will outbox record is left alone**, because nothing arbitrated a session continuation. See below for the worker this route required |

**What is reported travels as one value** (`mqttDisposalVocabulary`): reason code, Reason
String, log line and close reason. Passing a reason code alone emits 0x89 alongside
"session taken over by a new connection", which is precisely the claim the verdict exists
to withhold. **0x89 "server busy, try again later"** is the point of the whole mechanism —
it invites the reconnect that resolves the ambiguity, where 0x8E forbids it.

**This detects. What it recognises is then REPAIRED, for the recoverable subset, by
"Repairing a recognised fork" below.** The verdict itself still licenses no write of its
own, and it does not prove the survivor erased us — a teardown claim is itself a full-body
CAS off the same base — only that the survivor is not demonstrably a successor of
ours. An absent `WID`
concedes through arm 2's guard rather than through a legacy branch, so there is no alternate
code path and no mixed-version machinery. `docs/CONFORMANCE.md` states what is left open.

**The persist-observation consult** (`deliverSessionRecordObservation` →
`evictDisplacedOnRemotePersist`, `sess_evict.go`) is the route that turns a fork into
client-visible damage most often, and it is the one consult that cannot run inline:
reading the record (`loadSessionMsg`) is a blocking JSA request on the one delivery
goroutine every later persist observation shares. The eviction therefore runs on a
spawned, admitted worker, and the mechanism is **recognition plus in-process coalescing
— arbitration stays with the record CAS and the rejection probe**:

- **One worker per client, not per observation.** The callback registers with the same
  `reconcileWM` state the no-local expiry reconcile uses (both branches create entries
  now); `st.evictRunning` coalesces every further resident-delivered observation onto
  the running worker, whose trigger is a watermark, not the PubAck that spawned it. The
  eviction trigger (`st.evictLatest`) advances ONLY on the resident branch: an
  observation that arrives with no session resident belongs to the no-local reconcile
  exclusively, and must never be replayed by a lingering worker against a re-added
  object (whose obligations that branch deliberately preserves). The worker carries
  only the client hash and resolves the resident object FRESH, under `as.mu`, inside
  each decision — a replacement installed mid-run is simply the object the next
  iteration decides against.
- **A latest-knowledge-wins loop, bounded structurally.** Each iteration reads the
  trigger, loads the record once, and re-loads only when the trigger has advanced
  strictly past `max(target, loadedSeq)` — a strict advance past the iteration's own
  knowledge, so the loop is bounded by observation count.
- **The observation licenses; the read only narrows.** An absent, undecodable,
  unreadable, or below-trigger record cannot revoke the license the observation granted:
  those arms concede the UNSETTLED vocabulary
  ([issue #86](https://github.com/nberlee/mqtt-nats-broker/issues/86))
  and decide at the observation level (evict only if `target > sess.seq`). A record
  older than the write that licensed the eviction is never classified — classifying it
  could answer *forked* for a write it cannot speak for, and mint a grant with it.
- **The gate is observed, never claimed.** The decision is one `as.mu` critical section;
  `lockSession` itself needs `as.mu`, so no gate can be newly taken while it runs, and a
  gate already held defers the worker (bounded retries, then a refused exit). That is a
  deliberate narrowing: the worker never barges into a gate-held probe, and the cost is a
  possibly lost eviction, which the at-most-once observation contract already allows.
- **The fence proves adoption quiescent — not attempt-free.** `tryBeginRecordTx`
  (non-blocking, refused → the same bounded retry) is what retires the ordering hazard
  where a remote observation is handled before the local write's own PubAck adopted its
  sequence: every `sess.seq`/lineage adoption on a resident object happens inside the
  writer's open record transaction, so fence-acquired means no adoption is in flight and
  the classification runs HERE, at decision time, never from a pair sampled at load
  time. An AMBIGUOUS attempt (store landed, response lost) closes its transaction with
  the pair still stale behind `seqUncertain`; that staleness only narrows — a sibling of
  the unadopted attempt concedes as UNSETTLED (the one-hop recognition miss — failing to
  recognise sibling-hood leaves the broker knowing LESS, and less knowledge cannot license
  a stronger claim), a sibling of the acknowledged record still classifies
  forked, and no shape manufactures a false forked verdict from a stale pair.
- **Strict staleness.** Eviction requires `loadedSeq > sess.seq`. Equality is the
  session's own record — no remote write can land AT our acknowledged sequence within a
  stream epoch — and refusing it is a deliberate narrowing: an observation at exactly
  `sess.seq` (e.g. the late-delivered notification of the very write a restore adopted)
  does not evict.
- **A fixed release order.** State disposal happens under `as.mu`; then `as.mu` is
  released, then the fence (`endRecordTx` can synchronously run the void-verdict
  handoff, which takes `as.mu` — the other order self-deadlocks), and only then the
  notification and close, so no lock is held across the socket write. That write is
  deadline-bounded (see "Every MQTT application write is deadline-bounded"), so the
  inline notification cannot pin this account's coalescing eviction worker for the life
  of a stalled client. Abnormal
  exits release the fence with `abandonRecordTx` (`sess_recordtx.go`), the handoff-free
  form that is legal under `as.mu`; the handoff it skips belongs to the periodic
  backstop (`reconcileResidentRecordState` → `flushVoidVerdictGap`).
- **Terminal cleanup is one atomic decision.** Clearing the coalescing flag re-checks
  the eviction trigger in the same `as.mu` section: a trigger that arrived after the
  worker's last attempt loops the SAME worker (fresh retry budget, possibly against a
  replacement object) instead of stranding behind a clearing flag. A refused attempt —
  busy-exhausted or no-resident — consumes only the trigger it answered, never the
  record it happened to load, so an observation at exactly that record's level still
  forces a decision once the gate frees.

The worker cancels no delayed-Will outbox record, on any verdict: the displaced
incarnation's Will is the claimant's business, decided when it becomes due against its
anchor. What the worker does owe is the displaced connection's OWN
Will
([issue #86](https://github.com/nberlee/mqtt-nats-broker/issues/86)):
before the notification and the close, the eviction tail discharges a
parked action or hands a live Will to ordinary handling. Records already pending stay
pending, and their fate at `FireAt` belongs to the fire-time fences.

### Repairing a recognised fork

Recognition earns the FORK vocabulary and the repair grant that goes with it; it no
longer stops a false takeover claim, since
[issue #86](https://github.com/nberlee/mqtt-nats-broker/issues/86)
withdrew that claim from every record-derived route. It does not give the client back the
subscriptions it was SUBACKed for, nor the UNSUBSCRIBEs it was UNSUBACKed for. MQTT
requires the Session State to carry the client's subscriptions ([MQTT-4.1.0-1], Spec5
[4.1.1]), so that loss is a conformance break. `sess_fork_repair.go` closes the
recoverable subset of it, and everything below is memory-only: no persisted field, no
encoding change, no new stream or subject.

**What is recoverable is the record DELTA**, as a well-defined reconciliation against
the RETAINED BODY — deliberately not as a three-way merge over a proven common ancestor.
The anchor condition (`found.PWID == ackPWID`) means the survivor CLAIMS the parent our
erased record claimed, and a claim is all it is: restore adopts `WID`/`PWID` without
validating provenance. The baseline is concrete because this broker actually HELD that
body, so the computation is deterministic without trusting the survivor's pointer; it
establishes neither that the survivor descended from the baseline nor that the baseline
is a genuine common ancestor, and it needs neither — what is re-asserted is state this
broker's own client was acknowledged for.

**A union is wrong, and this is the trap the design exists to avoid.** The verdict
proves that the survivor CLAIMS our parent — explicitly *not* that it erased us. With
base `P = {a}`, our child `X = {a,b}` and a survivor `Y = {}` carrying an **acknowledged
UNSUBSCRIBE of `a`**, a union yields `{a,b}` and resurrects a subscription the client
was UNSUBACKed for. "Absent from the survivor" is ambiguous between "our addition was
erased" and "the survivor removed a base field"; only the parent's content disambiguates
it.

**Two retained record BODIES** (`grantBody`, `grantBodyParent` on `mqttSession`): the
exact bytes of the record `wid` names and of the record `pwid` names. The grant itself —
the per-filter map plus the two session-scoped members, the void-register nonces and
the PUBREL consumer — is materialised from those bytes by one constructor, and only on the
rare fork path.

Bytes rather than a built grant, because building it eagerly would put O(grant size)
work on the save path, under `sess.mu`, on every save ATTEMPT including rejected ones and
retries, and with `MaxSubs` unset the grant is unbounded (`BenchmarkGrantMaterialise`).
Retaining the body instead costs two slice assignments and no allocation
(`BenchmarkGrantBodyRotation`), because the save that is landing has already marshalled
it.

The bytes are immutable by construction: `json.Marshal` hands out a fresh buffer per call
and the CAS framing copies into its own, so nothing ever writes through the retained
slices. That is also a STRONGER provenance than a snapshot of live memory could be —
`buildPersistedSessionLocked` returns `sess.subs`, `sess.subIDs` and `sess.sharedSubs` by
reference and shares `*ConsumerConfig` pointers, so a memory-sourced snapshot would alias
state that keeps changing. And it inherits one rule for free: the writer omits a drain
that claims nothing, so the retained record can never re-assert a reference to a durable
whose deletion is already licensed.

The retention is **bounded**, not trusted: a record over `mqttGrantBodyMax` (64 KiB) is
not retained at all, and the session forgoes the repair rather than doubling its
footprint. Both bodies are cleared together in that case, because a parent whose child is
unknown computes no delta either. Stated as a residual in `docs/CONFORMANCE.md`.

**And the bound fails CLOSED on the survivor side.** The anchor consults only lineage, so
it still licenses a merge when the restore retained no body — an oversize survivor, or
bytes that stopped decoding. A survivor grant defaulted to empty there would make every
conflict invisible and invert survivor-wins: filters the survivor RECORDED would read
as absent-therefore-unconflicted, and the losing branch would overwrite them. The reclaim
therefore refuses the WHOLE merge for that pass when the survivor's grant cannot be
materialised — no per-filter fallback, no partial repair — and `mergeForkedGrantLocked`
takes the grant as a parameter so the fail-open default is unrepresentable. The capsule is
RETAINED across the refusal, not discarded: this pass's accept save can itself be rejected
and T2-re-driven onto a SECOND sibling of the same parent — the same leader-transition
mechanism that forked the record — and a smaller, readable sibling still satisfies the
anchor, so the repair applies on that pass. Once an accept save lands, the record is ours
and the anchor drops the capsule on the next reconnect; until then the cap bounds it like
every retained capsule.

**Rotation** happens at every adoption that can later mint, and the source is always the
exact record adopted: the resume restore (the loaded bytes, parent nil),
`saveWithDetail`'s success arm (the body it marshalled), and `adoptRecordLineageLocked`,
which every landed-proof site already calls beside its `sess.seq` adoption. The body
already rides `mqttSessSaveDetail` as `d.body`, and `mqttPendingWrite` already carries it
inside `framed`, so neither needs a field of its own. The restore sets the parent
**nil**, which is the honest answer: this broker holds no copy of that record's own
parent, so nothing about it is repairable. `clear()` drops both, alongside the lineage
itself: nothing of the retired incarnation may be RE-ASSERTED into the fresh one, and
nothing of it is RECOGNISED either — the reused object's first write is a parentless
create. **The invariant is not "`grantBodyParent` always names `pwid`"; it is "a nil body
means nothing is repairable".**

**The grant representation.** One filter is one compound value, because QoS, No Local,
Retain As Published and the Subscription Identifier are ONE grant and merging them
independently resurrects stale options. `mqttGrantTerms` holds that acknowledged half as
comparable scalars; `sids` holds the per-sid durable state, which is EXCLUSIVE — a live
consumer or a drain, never both, the invariant `stageDrain` and `adoptDrainLocked`
maintain. A multi-level filter has TWO identities, the main sid and the level-up
companion, and a persisted sid is mapped back to its filter by
`buildPersistedSessionLocked`'s own reversal (`mqttUnsubSids` is forward-only, and a
record can persist a companion's drain after the filter is gone).

**The conflict predicate is membership, the options, and each sid's DRAIN PRESENCE** — not
the `*ConsumerConfig` contents, not whether a consumer identity is present at all, and not
a drain's started set. That line is exactly the one between a grant decision and its
implementation. A shape change is a grant consequence: only an acknowledged
grant decision turns a live sid into a draining one — an UNSUBSCRIBE, or a re-SUBSCRIBE
that downgrades the filter to QoS 0. Consumer identity is not — the resume reconciliation
recreates a reaped durable with no MQTT decision behind it, so comparing identity would
turn a server-side repair into a subscription conflict and suppress a correct repair. A
drain's started set is in-flight accounting both sides advance independently, so it is
carried, compared only when both sides drain, and never merged entry by entry. **Delta**
equality (base vs ours) adds drain CONTENT and excludes consumer identity entirely; drain
equality, wherever used, is order-independent, keyed by `Seq`, over every
`mqttPersistedDrainSeq` field, because `startedSeqs` ranges a map and slice order carries
no meaning.

**The capsule** (`mqttForkedGrant`) is the delta, held on the account manager keyed by
client ID: the generation and the `(ackWID, ackPWID)` pair the verdict was reached
against, the per-filter changes, the void-register nonces our record held and the
survivor's does not, and the PUBREL consumer. `VoidedRegs` is carried by **union**,
because the set is a monotonically accumulating record of fact, and it is merged through
`voidRegNonceLocked` rather than by assigning the map: the restore asserts the restored
set is already durable, so a merged nonce must be marked NOT durable, and that helper's
own insertion revision is what makes credit-every-landed-save persist it. A nonce the
union resurrects after a recovery retired it as superseded (an acting restoration of its
allocation, [issue #90](https://github.com/nberlee/mqtt-nats-broker/issues/90))
is retired again by the recovery that follows the merge, so the union
needs no exception for it. The PUBREL
consumer is installed only where the survivor has NONE, and **never compared**: the
durable name is deterministic per generation but the config around it is not, so two
branches of one generation can hold different configs for one durable. Nothing else is
carried — `Will`, `ExpiryInterval`, `DisconnectedAt` and `Clean` are per-connection terms
the reconnecting CONNECT establishes, `Origin`/`ID` are identity, `Gen`/`WID`/`PWID` are
the anchor, `Q2Aff*` belongs to the affine path's own reclaim, `Teardown` is a marker, and
`SharedSubs` and `AcqReleases` are excluded
([issue #159](https://github.com/nberlee/mqtt-nats-broker/issues/159)). A shared
membership is not a replayable grant term: it names acquisitions whose disposition is
arbitrated across the session record, the generation's acquisition ledger and the group
record ("A group durable is held by arbitration, not counted by a scan"), and
`AcqReleases` holds the verdicts that release them. Carrying either would put fork repair
inside acquisition disposition, for the only route a fork has, a foreign-authored record
write. What a fork loses for shared filters is a residual in `docs/CONFORMANCE.md`.

**Seven mint sites, at the point the verdict is MADE.** Every disposition arm returns
after its record transaction is released, so minting at the classification point is what
samples the record and the pair under one fence: `probeRecordRejectionInTx` (covering the
bound and unbound rejection halves at once — the bound half never disposes, and between
its verdict and the asynchronous unbind the reconnect can arrive first), both
`classifyAttemptReadback` callers (the initial readback and the post-re-attempt one are
separate classifications), `resolveContendedRecordSave`'s moved closure,
`disposalForDirectRejection` and `evictDecideOnce`.
**There is no site-specific refusal.** What makes that safe on a CONNECT that repaired
nothing is a property, not a special case — **an empty delta mints nothing**, and "empty"
means no changes, no nonces and no PUBREL consumer, since those are independent persisted
members. No other verdict
mints: the write landed (`mqttRejectionOurs`), contention is never ownership (`Keep`),
nothing was established (`Unresolved`), and a CHILD-SHAPED record descends from ours by
its own claim, so our change is in the ancestry it asserts. `evictDecideOnce` holds
`as.mu` for its whole
decision and calls a `...Locked` form; the other six take `as.mu` themselves. Two named
functions, not one that guesses.

**The applier is the client's own CONNECT.** `reassertForkedGrantInto` runs in
`mqttProcessConnect` immediately after the accept record transaction opens and before that
block's own mutations, because a transaction that begins after the mutation it protects
cannot make that mutation invisible to another writer — and the `sessLocked` ownership
gate is not a `recordTx`. That placement makes one call serve both entry states (restored
and resident), puts the merge immediately before the save that persists it, and is
strictly after the CONNECT's own uncertainty resolution on every path including the
re-driven ones. A clean start needs no special case: `clear()` re-mints the generation
earlier in the same function, after which the anchor cannot match ([MQTT-3.1.2-6]). **No
repair write, no worker, no durable state** — the accept save's existing CAS is what
persists the merge, so the repair inherits its conditional arbitration, its rejection
classification and its T0/T1a/T1b/T2 re-drive.

**The anchor has THREE outcomes**, and it re-evaluates the licence rather than remembering
it:

- `wid == ackWID` → **keep**. A resident object that has not re-read the record still
  carries the capsule's own base, so the forked test would say not-forked and a
  two-outcome anchor would drop a capsule that is still valid. Keeping costs nothing: that
  accept save CASes at a sequence the record has moved past, is definitely rejected, and
  T2 re-drives to the authoritative restore, whose pass merges — which is also what
  preserves the no-extra-reconnect property.
- lineage forked against `(ackWID, ackPWID)` **and** `gen == g.gen` → **merge**. The
  generation conjunct is separately load-bearing because `classifyRecordLineage`
  deliberately ignores the generation. A clean-start write is parentless, so that pair
  concedes before it reaches here; the conjunct is what stops any future lineage match
  across a re-mint from re-asserting state into an incarnation a teardown destroyed.
- otherwise → **drop**. Any write since the verdict makes the current record a CHILD of
  the survivor.

The anchor does **not** arbitrate ownership of the re-asserted state. Only the accept
save's expected-sequence CAS does that, and a CAS cannot exclude an UNCONDITIONAL
foreign write at all (the same-base boundary in `docs/CONFORMANCE.md`) — which is the
route this repair exists for. Note also that this consult has NO sequence gate, unlike
the other call sites: it compares the in-memory pair after its WID and generation gates.

**Capsule lifecycle.** A merge does not consume it: within the reclaim only the anchor
refusing it removes it, and the accept save landing is what makes the anchor refuse. So a
CONNECT that merges and then fails forfeits nothing and a re-drive simply re-merges,
idempotently, because the merge is a function of the survivor's content. Lookup does not
remove; the delete happens only on `drop` and only under pointer identity, so a capsule
minted by a newer verdict in between is not deleted by a stale decision. Two mechanisms
remove one from outside the reclaim, and they are separate rather than exceptions: a later
mint for the same client supersedes it, and `mqttForkedGrantMax` (256) evicts the oldest
by mint time. The anchor bounds HARM; the cap bounds MEMORY — a successful repair leaves
an entry behind by design. There is deliberately **no TTL**: an old but still-anchored
capsule is a correct repair, so a TTL would only add a second reason to refuse one.

**The apply rule has two halves from different sides.** This is the MERGE, so the
survivor has already been compared and the candidate has already survived that comparison
— the mint site never read it. The GRANT becomes ours — membership, the options, and each
sid's drain presence — because that is the acknowledged decision the survivor was found
not to have decided differently. The CONSUMER IDENTITY stays the survivor's wherever the
resulting state is LIVE, because identity is never a grant decision and the reconciliation
resolves the durable and deliver subject from whichever config the session holds. And **a
resulting DRAIN always keeps its own persisted `Cons`**: `drainByDur` is keyed by it,
in-flight registers correlate through the durable they were created under, drain recovery
queries that durable's consumer state, and completion deletes it — so re-pointing our
drain at a survivor's live durable would evaluate our started sequences against another
consumer's ack state, orphan our registers and eventually delete the wrong durable.

A change applies only where `mqttSurvivorDecidedGrant` is false — only where the
survivor's grant for that filter equals the parent's. The one refused row below is refused
PER SID, not per filter, and what makes that safe is a **granularity** difference rather
than an absence of membership: membership and the options are applied for the whole filter,
while drain content is reconciled per sid and may refuse, leaving the applied membership
standing and the survivor's drain contents preserved.

A drained sid can carry a **QoS 0** membership, which is what a downgrade converting its
consumer leaves, and the refused row can accompany a membership change: with a base
holding a QoS 0 membership and a drain of two claims, our branch unsubscribing and the
survivor completing one claim while keeping membership, `mqttSurvivorDecidedGrant`
permits the repair — membership, options and drain **presence** all still equal the base
— and the membership change is applied before the per-sid step refuses the differing
started sets. A multi-level filter's two sids drain and complete independently, so
refusing one must not withdraw the other. Ten action rows over nine state pairs, no row
unreachable:

| survivor sid | ours sid | action |
|---|---|---|
| absent | live | install `cons[sid]` from ours |
| absent | draining | rebuild with `mqttDrainFromPersisted` and file it in BOTH maps (`restoreDrainLocked`) |
| live | absent | delete `cons[sid]` |
| live | draining | delete `cons[sid]`, install our drain **with its own `Cons`**; the survivor's displaced live consumer goes to the orphan sweep |
| draining | live | `adoptDrainLocked(sid)` — keeps the durable; the started obligations are re-established by the later durable scans. A HELD sid refuses the whole filter's repair before this row is reached: unconditionally for an unusable identity, and for a past-PUBREC intent because adoption would erase it ([issue #96](https://github.com/nberlee/mqtt-nats-broker/issues/96)) |
| draining | draining, equal | nothing — and it still APPLIES over a sid held by a past-PUBREC intent, because the row preserves the drain either way. Only the two destructive rows refuse |
| draining | draining, differing | **refused**, a conflict. Losing nothing: the base was already draining, a committed drain adds no fresh claims and completion only removes them, so the survivor still names everything it says is owed |
| draining | absent | drop both map entries, delete NO durable. Reachable through last-claim completion on OUR branch, where `finishDrainIfEmpty` has already REQUESTED the durable's deletion — an unconfirmed request, so reaching this row is not proof the consumer is gone. **Refused for a HELD sid** — this row destroys the drain exactly as adoption does, and our omission is not evidence about the survivor's obligations: `mqttSurvivorDecidedGrant` compares drain PRESENCE only, this file's lineage recognition does not establish that the survivor descended from our baseline, and our own omission can come from `recoverDrains` pruning a source it proved absent rather than from any completion ([issue #96](https://github.com/nberlee/mqtt-nats-broker/issues/96)) |
| absent | absent | nothing |
| live | live | **nothing — the survivor's config is preserved**, stated explicitly rather than by omission; installing ours would repoint delivery at a durable the survivor may have replaced |

Every sid, not just the main one: a removal that dropped only the main sid would leave a
stale `cons` entry that is invisible durably (the writer omits a consumer whose filter is
absent) but makes `processJSConsumer`'s existing-consumer arm return on a later
re-SUBSCRIBE without rebuilding delivery interest, so that filter silently stops
delivering. A re-asserted removal keeps its drain's durable referenced, which is how the
started deliveries [MQTT-3.10.4-3] requires survive. **The reclaim deletes no durable on
any row**, creates none, and installs no delivery interest of its own — an addition whose
durable was reaped is recreated by the resume reconciliation's absent arm, which runs
after the merge and before the CONNACK. Charge accounting needs no transfer, and that is
provable rather than assumed: a merge is only reachable on a session that restored the
survivor's record this pass (no local save can produce the survivor's lineage pair), and
record-restored consumers and drains are deliberately uncharged. One `Warnf` per merge
names what was re-asserted and what was left to the survivor, so a non-repair is counted
rather than guessed at.

**A consumer of ours is reinstated only while it still serves
([issue #107](https://github.com/nberlee/mqtt-nats-broker/issues/107) 7f).** Before the
merge, fork repair samples the outbound authority's sequence and then reads, for every
consumer the merge would install from our branch, its name ownership and resource; one
another broker's tenure has since decided is not reinstated (the membership keeps its grant
and the reconcile provisions a fresh consumer; a drain is omitted), an unanswerable read
refuses the CONNECT before its accept, and the accept's own handoff preparation CASes the
sampled sequence, so a disposal landing after the reads forces a full re-drive. Those are
reads, not persisted state. See "A serving generation settles its displaced tenures".

### A definite record-CAS rejection is outstanding work

A session-record save is a per-subject CAS. When JetStream **rejects** it — **10071**
from the single-writer check, **10164** from the clustered contention branch — the write
certainly did not land, so `sess.seq` is still right and the session stays usable; that
is why `saveWithDetail` deliberately does not mark such a session unresolved. It is
correct about the write and silent about the other fact the rejection carries: **the
subject moved**, so this broker's belief that it owns the session may be obsolete.

Nothing else re-validates a resident session promptly: an uncertainty readback's foreign
verdict is unreachable here, because a definite rejection creates no uncertainty, and the
session-record watch is lossy (see "The session-record watch"). A never-expiring
session — **every** MQTT 3.1.1 persistent session — has no expiry timer either, and the
expiry sweep skips it outright. An object whose ownership is outstanding stays resident,
holding the client ID's reaping duty it may no longer be able to discharge (both the
cross-replica expiry handoff and the sweep's stamp-a-deadline branch defer to a resident
object), and a **bound** one keeps serving a client against a session whose record this
broker may no longer write — which [MQTT-3.1.4-3] requires to be closed.

**What settles it is a write, not a read.** JetStream returns 10164 while a write for the
subject is *in process* upstream, so a load that finds the record still at our base
sequence proves nothing — the contender's proposal can commit a moment later. The
settlement is therefore a **probe**: re-attempt the save of CURRENT memory so a fresh CAS
arbitrates ownership, and let the readback distinguish only contention from a record that
is not ours — not from an OWNER, which nothing on this path identifies. The probe
re-marshals memory rather than replaying the rejected bytes, because a
definitely-failed caller has since rolled its mutation back. It CASes at our own
last-known sequence, so it can neither overwrite a record that moved (a foreign record
rejects it) nor recreate a released one (a rejection implies a non-zero base, so the CAS
carries a real expected-last-subject-sequence header). There is **no digest arm**: a
rejected write did not land, so a later record matching our bytes cannot be this attempt.

The marker (`recordRejectedSeq` plus `recordRejectedArmed`, memory-only) is armed
centrally at the store boundary, so a rejection site nobody enumerated is covered; its
validity is a predicate at the point of use — armed, equal to `sess.seq`, and not
unresolved — so every path that moves the sequence invalidates it without being
enumerated. The `!seqUncertain` conjunct is load-bearing: an unresolved session's save is
refused *before* the store, and a probe classifying on a zero-valued attempt would read
any real record as foreign.

**The marker is an armed flag, not a non-zero sequence test.** Every create is
conditional, so a base-0 create can be rejected, and a real rejection at base 0 must
arm the marker like any other. That leaves exactly one fact the predicate cannot derive
from the sequence, so `clear()` — the one route that re-mints at `seq = 0` — carries an
explicit obligation to DISARM. Left armed there, the marker would match the fresh
session's own sequence and gate its serving for the life of the session.

Verdicts: **landed** → ours, and the advanced sequence retires the marker; **rejected
with the record at the probe's own base** → contention, which is never ownership, so the
marker stays; **rejected with the record gone or at another sequence** → foreign, and
`disposeForeignSessionLocked` detaches, evicts and closes; **anything else** (a refused
fence, an unreadable readback, a non-CAS error) → nothing established, marker kept. A
foreign verdict is sound because a second local writer would need the fence the probe
holds, an earlier ambiguous write of ours would have armed uncertainty — which HOLDS,
because the resolver above does not clear it on a base-sequence read — and a
same-broker replacement is excluded by the gate below.

The settlement runs from the **periodic pass**, renamed `reconcileResidentRecordState` for
the three things it now settles (an ambiguous write, a definite rejection, the void-verdict
backstop). Its gate, `lockSessionForRecordRejection`, claims the session as nobody and checks
**residency by identity in the same critical section**, which is what makes "a newer record
is not ours" true: the pass snapshots pointers, and a plain claim would let a stale object
classify a same-broker replacement's own record as foreign. That gate is also the sole
unboundness check on the path, and it is what keeps the settlement off a session with a live
connection: claiming the shared client-ID gate for a bound session would fail a concurrent
SUBSCRIBE's own claim, and that packet error closes a live connection.

**A BOUND session is settled on its own readLoop, before the packet is dispatched.** The
pass above cannot do it — its claim is nobody's, and taking the shared client-ID gate for
a live connection breaks a concurrent SUBSCRIBE — so the settlement is made *by* that
connection instead, from `mqttParse`'s per-packet loop
(`mqttGateDispatchOnRejection`, `sess_rejected_write.go`).

**Before dispatch, and per packet.** A QoS 1 PUBLISH routed and acked from a displaced
connection cannot be retracted, so a settlement that ran after the dispatch switch would
have already lost; and a check hoisted to the top of the read would miss a marker armed by
the *previous* packet in the same buffer (an UNSUBSCRIBE's own record save is one of the
ways it gets armed). The fast path is one predicate read per packet.

**Two predicates, named apart.** `recordRejectionGatesServingLocked` asks whether the
ownership question is still outstanding — may this packet be served? —
`recordRejectionPendingLocked` whether a probe is valid right now. They share the first two
conjuncts and differ in `!seqUncertain`, which the serve gate deliberately omits: while a
write of ours is unresolved no probe is possible, and "cannot ask" is not permission.
Gating service on the probe's licence instead would serve every packet between a contended
probe and the next opportunity to re-probe.

**Fail closed on everything but a landed CAS.** The settlement claims the ownership gate as
the bound client (the claim a SUBSCRIBE makes), takes the record fence in its blocking form
as an outermost readLoop entry point, and probes. *Landed* → dispatch, marker retired.
*Foreign* → the Will is **consumed normally**, the session state is
disposed under the gate, and then — off the gate, on the readLoop — the
notification is ATTEMPTED through the shared tail (suppressed if this
connection never saw its CONNACK, or if another displacement path already claimed its one
DISCONNECT) and the connection closed synchronously before `mqttParse` returns, which is the
graceful DISCONNECT branch's own shape: no re-entry, no second DISCONNECT, and no socket I/O
under the gate. *No verdict with the gate held* — contended, unreadable, probe ambiguous,
suspended by an unresolved write — establishes nothing and closes the connection with
`errMQTTSessionOwnershipUnsettled`, a parse error mapped to **0x89 "server busy"** — the
same code the *Foreign* verdict now reports, because announcing a takeover nobody proved
would tell a client to stop
reconnecting on a guess. Returning that as a parse error is what makes the stop a real
stop: the readLoop's ordinary close bookkeeping runs, and the periodic pass settles the
marker after the unbind.

*A refused claim is CLASSIFIED, never assumed*, and the claim is taken through
`lockSessionForTeardown` rather than plain `lockSession` for that reason. A refusal does
not say who holds the gate: `mqttProcessConnect` registers the client-ID gate for its whole
duration and rebinds the session only part-way through, and a resolver can hold it for a
session that stays ours. So the settlement retries while this connection is still the
session's owner — bounded, every holder being bounded — and reads the outcome:

- **acquired**: the competing operation finished; probe normally. Transient contention
  therefore does not close a healthy connection whose probe would have landed.
- **rebound**: a takeover owns this connection now. It is told **nothing** — the takeover
  makes its own 0x8E attempt, and a courtesy 0x89 appended to that on the same socket would
  be a second DISCONNECT giving the opposite advice (the claim below would refuse it in any
  case; staying silent here is what keeps the *reason* the takeover's) — and its Will is
  settled here by
  `mqttDiscardArmedWill`, the armed half of the takeover's own rule, applied by whichever
  side notices the displacement first. That call is what stops an early close from
  publishing a Will the takeover was about to discard: `mqttHandleClosedClient` marks a Will
  OWED *before* it contends for the gate, and the takeover never destroys an owed Will. The
  owed-delayed half — consuming it into the outbox — is the takeover tail's alone
  (`mqttSettleWillOnTakeover`): it needs the gate and a baseline this side cannot sample,
  the session already being the successor's.
- **still ours when the spin gives up**: nothing observable is displacing this connection,
  so it is an ordinary no-verdict outcome and says 0x89.

One path still takes no gate of its own: the persist observation's eviction worker
(`evictDisplacedOnRemotePersist`) claims nothing, but it OBSERVES `sessLocked` inside
its `as.mu` decision and defers to a holder it finds (bounded retries, then a refused
exit) instead of overlapping a gate-held probe. The
deferral can lose the eviction — the at-most-once observation contract already allows
that — and a second DISCONNECT is refused by the claim below in any case.

**"Displace this connection" has one owner per leg.** Four paths displace a bound
connection — a local CONNECT takeover (`mqttProcessConnect`), a remote persist observation
(`deliverSessionRecordObservation`), a resolver's foreign disposal
(`disposeForeignSessionLocked` → `mqttNotifyForeignDisposal`) and the bound settlement's
foreign arm above — and they race by construction. Rather than one atomic transition
shared by all four, each leg of the displacement has its own single owner:

- **Notification**: `mqtt.disconnectSent`, consumed under `c.mu` through
  `mqttClaimDisconnectLocked` — for every enqueue-path writer in the same critical section
  as the write it authorizes, so there is no check-then-act window; `shutdownDisconnect` is
  the one exception, reserving the claim under the lock and attempting its capped write
  (`writeActionlessFrameBy`) after releasing it, so it can suppress a competing 0x8E and then
  write nothing. The
  first ELIGIBLE claimant — of the four paths, the parse-error footer, the packet-too-large
  0x95, or the shutdown drain's 0x8B — consumes the connection's one notification and every
  later sender is silent, which is what [MQTT-3.14.4-1] requires ("after sending a DISCONNECT
  the sender MUST NOT send any more MQTT Control Packets on that Network Connection"). The
  guarantee is **at most one server-DISCONNECT ATTEMPT per connection**, not one delivered
  packet: a nil build never reaches the claim, the CONNACK gate can refuse before it, the
  shutdown drain's reservation can be spent without a write, and the winner's write stays
  best-effort against a socket a concurrent close may already have taken down. On the
  error arms (the parse-error footer, 0x95, and the inbound pipeline's failure position)
  the write seals the output gate before the socket's write lock is released
  (`mqttDisconnectBeforeClose`, `mqttDisconnectHandingOff`), so no MQTT packet can trail
  that DISCONNECT; elsewhere nothing gates non-DISCONNECT traffic, so a PINGRESP or an
  in-flight PUBLISH can still trail the winner until the close lands.
- **An error DISCONNECT lingers before the close.** A client still sending when the
  server closes makes the server's TCP answer a reset, which fails the client's next send
  and may discard what it has not read, the DISCONNECT included; a client exceeding
  Receive Maximum walks every acknowledgement queued ahead of the DISCONNECT, answering
  each, before it reads it (the Eclipse Paho interoperability client fails this way), and
  a client pipelining PUBLISHes is still writing when a backend failure ends it. So once
  an error DISCONNECT was written COMPLETED and the gate sealed behind it, the reader, the
  only goroutine that reads the transport, keeps reading and discarding until the client
  closes, a read fails, five seconds pass (`mqttDisconnectLinger`) or 1 MiB of payload is
  read, and then closes the transport itself (`mqttDrainToClose`), before the teardown,
  which the linger does not bound. Nothing read is parsed. THE BOUND IS A CLOSE, not a
  deadline: when it passes the transport is closed, which ends a read in progress and a
  transport write a TLS or WebSocket read may perform, on every transport, so no deadline
  is installed that the keep-alive rearm could overwrite or a WebSocket read could latch.
  The bounds are a resource ceiling over transport I/O, not a delivery guarantee, and they
  do not bound the reader's own completion, the session's detachment or its Will. Two
  arms:
  - *Reader-owned* (the read loop's error footer, its 0x95 arm): the reader lingers in
    place (`mqttLingerAfterDisconnect`), arming the bound itself.
  - *The inbound pipeline's failure position* (`mqttInboundPipe.fail`), on a pipe
    goroutine, HANDS THE CLOSE TO THE READER: its DISCONNECT write, when COMPLETED, also
    records the owed drain and arms the bound in the same `c.mu` section
    (`mqttDisconnectHandingOff`; one bound owner, the side that knows the write completed
    while the reader may be blocked in a socket Read), and the abort latch is fired without
    a close. The reader parses no packet that starts after the pipe failed (`p.failed` is
    set before the DISCONNECT is written), and drains in its exit path only AFTER joining
    the pipe's goroutines (`mqttDrainHandedOffClose` after `mqttInboundClose`): the failure
    position runs only inside `emit`, `emit` only on the pipe's wait-group-counted
    goroutines (`TestMQTTInboundFailureRunsOnJoinedGoroutines`), and the reader can leave
    its parse on `p.failed` before anything was written, so only after the join is the
    obligation final. The bound runs from the DISCONNECT, so a slow join (a submitted store
    awaiting its result) shortens the drain. A packet the reader finds in error after the
    failure position sends no DISCONNECT of its own and does not close: its drain of the
    pipe reports the abort, and the failure position, which precedes it, owns the ending.
  A DISCONNECT the sealed gate prevented, one whose claim another sender held, or a failed
  write closes at once on either arm.
- **Close**: `closeConnection` is idempotent (`c.closed.Swap(true)`). Any number of paths
  may call it; one runs.
- **Will disposition**: `willDisposition`, transitioned only under `c.mu` and consumed
  exactly once by `mqttTakeWillLocked`, with the takeover discard rule applied by whichever
  side observes the displacement first while holding that lock — and applied **only** where
  a successor is held in hand; every record-derived displacement consumes instead. See
  "Only a held successor licenses a takeover claim".

Every displacement notification shares one tail, `mqttNotifyDisplaced`, which is also the
only home of the [MQTT-3.2.0-1] CONNACK gate for them: a connection displaced before its own
CONNACK is closed silently, because CONNACK must be the first packet a client sees and
`mqttAbortAcceptedConnect` leaves a refused connection bound until its readLoop detaches it.
That gate reads `connAckWritten` under `c.mu`, which is why `mqttEnqueueConnAck` stores the
flag inside the same critical section as the CONNACK write — storing it after the unlock
would leave a window in which a notifier sees `false` for a client already acknowledged,
and drops a DISCONNECT it is owed. `shutdownDisconnect` remains a
separate, legitimate reader of the same flag; it claims like everyone else, and writes
through the actionless boundary under its own absolute cap (`writeActionlessFrameBy`)
rather than through a separate writer of its own.

The three displacement tails that own both the notification and the close —
`discardTakenOverClient`, `disposeForeignSessionLocked` and the remote-persist eviction
tail — issue the notification **before** launching the close goroutine, deliberately.
Two of them run gate-held, and the takeover one runs on the ACCEPTING client's
readLoop ahead of its own CONNACK, so a displaced client that has stopped reading delays
them. What makes the inline form acceptable is that the delay is not INDEFINITE:
the notification's socket write carries the deadline like every other. No figure is
claimed for the delay itself — the notifier takes `c.mu` and the deadline starts only
once `wmu` is held, so neither the mutex waits nor the surrounding work is bounded.

What the mutex ordering does NOT decide is which of the two enters first. A notifier that
takes `c.mu` BEFORE the CONNACK write reads `false`, stays silent, and the client then gets
its success CONNACK followed by a silent close — the notifier-first ordering, and the price
of a gate that cannot predict a future CONNACK. The displaced CONNECT's own goroutine keeps
running until the asynchronous close lands, which is unchanged by this design and is
arbitrated where it matters: every record write it still makes goes through the session
record's CAS, so a record another broker has moved rejects it (`docs/CONFORMANCE.md`).

**At most one probe per arming**, so the gate hold is bounded by the fence wait plus a store
and a readback (roughly three JetStream timeouts) rather than by packet rate: every verdict
except the landed one ends the connection, and the landed one retires the marker. One
qualification on that arithmetic: the fence wait is bounded by the CURRENT holder's work
plus whatever other BLOCKING acquisitions precede this one, because the fence is barge-proof
against the non-blocking form only.

`beginRecordTx` ANNOUNCES itself — an atomic waiter count incremented before it contends on
`sess.mu` — and every non-blocking acquisition (`tryBeginRecordTx`, and the void-verdict
handoff's inline acquisition) refuses while that count is nonzero. Both linearization points
are exact: the announce is ordered before the mutex contention, and an acquirer
linearizes at its successful free-fence predicate load under `sess.mu`. The refusal is
double-checked, and the pre-lock half of that check is a liveness guarantee rather than an
optimization: a try-caller refused there never touches `sess.mu`, so a storm cannot starve
the announced waiter of the mutex itself — the claim rests on the code, not on
`sync.Mutex` fairness, which is undocumented. A waiter that dies abnormally
(a panic, or `runtime.Goexit` from a test seam) withdraws its announce INSIDE the critical
section that holds `sess.mu`, never after releasing it, so no reader of the count — the
void-verdict handoff decision at a fence release, above all — can act on an announce for a
waiter that no longer exists. So **try-callers cannot add a fence hold
ahead of the waiter** unless already admitted at the announce: a try load following the
announce refuses without locking `sess.mu`; a caller past only the fast check contends
once and refuses if its authoritative reload occurs while the announce remains
outstanding; at most one caller already past the authoritative predicate may still open
and hold the fence; and a delayed caller may succeed after the waiter has completed, which
lengthens nothing.

What that does NOT give is an unconditional bound on every blocking acquisition. There
is no FIFO among BLOCKING waiters — a newly arriving `beginRecordTx` can win the post-broadcast
mutex race against an older `Cond` waiter — so the individual bound holds only absent an
unbounded stream of later blocking arrivals. In ordinary operation there is at most one
blocking caller per session (the readLoop entry points share the session's one readLoop, and
the expiry-side `clear()` is serialized against a reconnect by `lockSession`), but that
is an observation, not a proven invariant. Waiter priority also carries a reciprocal
cost — refused try-callers retry on events rather than on a clock, and the never-expire
close stamp takes its unordered fallback on more occasions — both stated in
`docs/CONFORMANCE.md`, "A definite record-CAS rejection is settled by a probe, with
bounded convergence", item 11, with the blocking-vs-blocking residual that stays open.

**CONNECT and DISCONNECT are exempt.** Pre-CONNECT there is no bound session, and a second
CONNECT is already a protocol error before dispatch. A DISCONNECT routes and acks nothing;
what it carries is the client's own instruction about its Will — fail-closed would publish
a Will the client explicitly discarded ([MQTT-3.1.2-8], Spec5 [3.14.4]) — an expiry override
already guarded by `sess.c == c` and by the record CAS, and the teardown that *is* the
[MQTT-3.1.4-3] convergence. PINGREQ is **not** exempt, and that is what bounds convergence:
a conformant client sends one within its keepalive, so even an otherwise silent displaced
connection closes within about 1.5 keepalive intervals.

What the mechanism guarantees is: **once a packet's pre-dispatch check observes the
outstanding ownership question, nothing further is served without a fresh landed CAS.** It
is not "nothing is served after a rejection anywhere in the cluster" — the packet already
past its check when the marker arms is served, outbound deliveries continue until the next
inbound packet, and a landed probe proves ownership at its own linearization point, not
through the dispatch that follows. The record is not a liveness lease. `docs/CONFORMANCE.md`
states those residuals.


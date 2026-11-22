### Outbound obligations across retirement (issue #107) - integrated and accepted

**Status: integrated, and accepted with
[issue #108](https://github.com/nberlee/mqtt-nats-broker/issues/108) on
2026-10-08 by the integrated gate.** What follows is current behaviour of the converted
broker. Labels such as row 5, 7a-7f
and 8a-8c name units of
[issue #107](https://github.com/nberlee/mqtt-nats-broker/issues/107)'s cutover plan
(glossed in `docs/ARCHITECTURE.md`, "The outbound obligation authority"). The record
classes, transitions
and rules described under "The outbound obligation authority" in `docs/ARCHITECTURE.md`
are implemented and tested. The ORDINARY in-flight lifecycle now admits through them — an
ordinary QoS 1/2 delivery is admitted as an authority-carrying obligation
(`admitInflightPublish`), its SUBSCRIBE claims the source consumer's name through the
authority (`opProvisionResource`), and all three client-acknowledgement arrows that end a
PUBLISH advance the exchange in the same batch that re-phases its slot
(`opAdvanceExchangeAck`): a PUBACK to Terminal, a refused PUBREC to Rejected, and a
successful PUBREC to PUBREC-observed — and PUBCOMP ends the exchange at Terminal (or at
terminal-pending-drain while a PUBREL action is live, which that action's drain then
completes). Output is acquired and executed through the authority too: an ordinary PUBLISH
or PUBREL acquisition installs its token and its action record in one batch under the
connection's own accepted entitlement, and its frame is written through the authorized
boundary, only for its live holder and consumed once. A resume restores ordinary
obligations from the generation's duty inventory under the resuming connection's accepted
entitlement, and every owner-dependent mutation — a withdrawal, a cancellation tombstone,
the disconnect void — is fenced by the deciding connection's entitlement inside its
authority batch (7b). A source consumer's END is arbitrated too since 7c-lc: an
obligation's ending releases its holds on its source and canonical-PUBREL consumers in the
ending's own batch, and every route that ends a subscription records a disposal decision
under its own entitlement and hands the consumer to the session's retirement owner, which
retires the name and deletes it only once nothing holds it. Since 7d a DISCARDED
generation retires through its recovery owner: the teardown transfers its source, drain
and PUBREL consumers instead of deleting them, and the recovery executor ends every
obligation of the generation under the committed discarding closure (`Discarded`, which
releases holds but no identifier), records the closure-licensed disposal, retires the
names and deletes the consumers. Since 7e a shared acquisition is released only when no
exchange still owes delivery through it (the release fence), and a discarded generation's
shared acquisitions are released by its recovery owner. Since 7f a SERVING generation's
next accepted tenure settles what its displaced tenures left undecided or unretired, and
fork repair never reinstates a consumer another broker decided. Since 8a the ownership
deadline caps every request of the protocol and a refused acceptance is certified closed
(`docs/ARCHITECTURE.md`, "A refused acceptance never activates"); since
[issue #133](https://github.com/nberlee/mqtt-nats-broker/issues/133) an acceptance and a
teardown are each one atomic batch, so no proposal stands between two writes for a later
CONNECT to settle (`docs/ARCHITECTURE.md`, "Lifecycles and generations"). Since 8c a
connection that
attempted an acquisition persists its closure certificate, and a persisted certificate
ends the live output token its connection's holder left standing (`docs/ARCHITECTURE.md`,
"A closure certificate outlives its process"). A shared-group QoS 1 delivery is admitted
through the authority too since 7a, beside an exchange naming the exact acquisition it
depends on; the experimental affine route alone still uses the
pre-[issue #107](https://github.com/nberlee/mqtt-nats-broker/issues/107) writer (chapter
P).

So an obligation admitted in a live generation keeps its durable representation and
completion route across a teardown. Every teardown route either cleans up under a licence
— a committed discarding closure (the teardown claim's, adopted, or the clean-start
handoff's), an
acquisition ledger already sealed under such a licence, or admission proven fenced (a
closure of the generation, or an authority proving it never served) together with an
absent or empty ledger — or withholds, leaving the session record marked for an adopter
([issue #107](https://github.com/nberlee/mqtt-nats-broker/issues/107) 7d, 7e,
8a, 8b; `docs/ARCHITECTURE.md`, "One tenure and one closing driver"). A
resume that preserves the generation restores its obligations from the inventory (7b, 7f,
8c). The client-visible outcome through the assembled production route is witnessed with
real clients and a peer winning retirement
(`internal/mqtt/outbound_peer_witness_e2e_test.go`): a PRESERVED obligation completes on
the peer (`TestPreservedObligationCompletesOnThePeer`, and
`TestAnUnconfirmedSourceAckStillNeverResendsThePublishOnThePeer`, whose PUBLISH is
never re-sent there); an obligation of a DISCARDED generation is ended only under its
discarding closure (`TestDiscardedObligationEndsUnderTheDiscardingClosure`,
`TestExpiredObligationEndsUnderThePeersDiscardingClosure`); and an overdue session is
not resumed on the peer (`TestAnOverdueSessionIsNotResumedOnThePeer`).

**A durable closure certificate is one attempt, and its absence is never a
licence ([issue #107](https://github.com/nberlee/mqtt-nats-broker/issues/107)
8c).** A connection that attempted an acquisition persists its certificate once, off the
certifier's path; a failed or lost write is logged and not retried, and a certificate that
never stood, vanished, or cannot be read leaves every token of that connection standing —
exactly the abandoned-action residual below, never a clearance on no evidence.
Certificates are kept until their generation retires, like closures and outcomes, one per
connection that attempted an acquisition: storage grows with the generation's history of
acquiring connections, not with its in-flight population. EVERY resume lists its
generation's certificates (one request); a non-empty complete listing adds a register
enumeration and, for each register carrying a token, an action read, a certificate read
and a bounded clearance attempt. A listing the server truncates is not complete, and the
resume then clears nothing (the tokens stand until a later resume or acquisition meets
them). A PUBREL slot whose token stands is met again only by the next resume: a stored
PUBREL's admission refuses a standing token before its acquisition runs, so a mid-session
PUBREL redelivery does not clear one. A GRACEFUL shutdown joins every
certificate write claimed before the last step of its Phase 3b, so the connections Phase 1
closes have their certificates written while JetStream still answers rather than failing
under Phase 4. A certificate first claimed after that join is still attempted, unjoined,
and is then usually lost as it would be at a crash; the one-attempt rule above is
otherwise unchanged (a failed write is logged and not retried).

**A discard whose authority read cannot be answered claims nothing.** Every discard reads
the client's authority once at its boundary (`mqttPreparedClear.auth`), and the teardown
claim is composed from that read. A store that cannot answer leaves no claim to compose:
the discard fails with the record unmarked and the generation still current, so nothing is
deleted and the discard's caller decides again (an expiry on its next pass). A clean-start
CONNECT
refuses before anything is detached (the client retries), because taking the discard arm
there would mark the record from the object's memory.

**Every CONNECT pays for its acceptance.** The acceptance batch and the bind are two
authority writes on the critical path of every accepted CONNECT, each with a
lifecycle-scoped outcome, and the tenure read (`mintAcceptanceTenure`) is one more
authority read; a generation whose ledger stands adds one installation in
`$MQTT.shared.`. A generation that never acquired a shared subscription has no ledger.
What that leaves in storage, and when it is reclaimed, is "The storage this design keeps
in `$MQTT.inflight.`" below.

**A CONNECT outlasts this broker's background writers, not every contention.** The
acceptance and the bind each outlast every background authority attempt admitted before
their announcement, and every background writer of the client's authority (recovery, the
lifecycle sweep, Will-anchor removals) yields to the announcement per attempt
([issue #133](https://github.com/nberlee/mqtt-nats-broker/issues/133)). Three
contentions are bounded rather than outlasted, and a CONNECT that meets them persistently
is refused (0x83, the client reconnects): one unapplied proposal can refuse the
acceptance's same-subject re-sends (10164) for the CONNECT's create-retry allowance; an
authority that moved after fork repair read its consumers sends the CONNECT back through
its bounded restore cycles; and a creation's registry-shard CAS contends with other
clients' lifecycle completions on the same shard, which no client's announcement covers.
The cost on the other side: under sustained foreground load a background abort (avoided
when the authority sequence proves the attempt never landed; written whenever that proof
cannot complete), a generation's reclamation, an anchor's discharge and an abandonment
wait, and what waits on them (the settlement of local resources, the storage, the
lifecycle's retirement) is delayed.

**The ownership deadline caps the protocol's requests, not the whole CONNECT.** The budget
is anchored at
[issue #55](https://github.com/nberlee/mqtt-nats-broker/issues/55)'s stop and
its deadline caps every request of the ownership protocol.
The restore, the uncertain-record resolution and the incarnation retirement before it spend
the budget's wall clock but keep their own bounds, so a CONNECT can overrun the budget by
what those phases take.

**The PUBCOMP release blocker is closed; four limits of what closed it are stated.** A
PUBCOMP now records the completion on the exchange and the slot in one batch, so a
completed ordinary QoS 2 exchange reads a durable ending and never "release owed"; the
canonical PUBREL is not acknowledged until that completion is recorded; and a drained
PUBREC whose intent landed before its exchange advance is recorded on the exchange by
every route that interprets the intent (`docs/ARCHITECTURE.md`, "The recovered PUBREC").
The release conjunction (row 5) is delivered: the custody ledger releases a charge or an
identifier only on an exact read of an ended phase or on a generation discard ("Capacity
and identifier custody belong to the exchange" below).
What remains is accepted as four stated residuals: each is a
narrow case whose fix is costly.

- **A PUBREL holder that dies without draining, with no usable persisted certificate for
  its connection,** leaves its exchange at terminal-pending-drain ("drain owed"), holding
  its identifier and — unless the exchange carries a historical abandonment fact, which
  keeps the charge released — its Receive Maximum charge; at Receive Maximum 1 a
  non-abandoned one stops further QoS 1/2 delivery meanwhile. Since
  [issue #107](https://github.com/nberlee/mqtt-nats-broker/issues/107) 8c each resume
  attempts certificate-backed clearance of such a token ("A durable closure certificate is
  one attempt" below); a certificate never written, lost or unreadable, an incomplete
  listing, or a clearance that withholds or exhausts its attempts leaves the hold standing
  until a later clearance succeeds or the generation is discarded.
- **An ordinary `pubrel_ready` slot whose canonical PUBREL vanished for a reason other
  than PUBCOMP** is re-materialised since 7b: the resume enrolls it, and a continuation
  publishes a new canonical record and re-binds the slot to it under the recovering
  connection's entitlement (`docs/ARCHITECTURE.md`, "Resume restores from the inventory").
  Since 7f the continuation RECREATES the PUBREL consumer when it is verified absent under
  its standing LIVE ownership with a LIVE, undecided resource and a stream whose
  inactivity limit cannot reap it. Accepted as a residual, for these not-ready causes only
  (configuration boundaries and indeterminate reads, never the absent-consumer case
  repaired above) — an armed inactivity threshold, a stream limit, a spent or foreign name,
  a decided resource, an indeterminate read — or while the resource does not carry this
  exchange's canonical-pubrel edge, the continuation is WITHHELD and retries, so the
  identifier stays held and, unless the exchange carries a historical abandonment fact
  (which keeps the charge released), so does its charge, so a Receive Maximum 1 client
  receives nothing further meanwhile. The repair is
  scoped to an ENROLLED continuation: a successful rebind ends it, including one whose
  consumer is deleted after the new record was read back and before the rebind, so a later
  deletion of this broker-owned consumer is outside the supported configuration (below)
  and is repaired only at the next resume. The continuation is process-local; a crash
  leaves the durable slot, which the next resume re-enrolls. Recovery still never
  completes such a slot: an absent record is no proof of a PUBCOMP.
- **A PUBREL already on the wire when the client's PUBCOMP is processed reaches it.** From
  the PUBCOMP's conversion onwards a redelivered PUBREL of the exchange is withheld, never
  re-sent ([MQTT-4.3.3]), until the completion is recorded and the record acknowledged. A
  write that had already entered before the conversion cannot be recalled: its frame reaches
  the client after the PUBCOMP it sent, and the client's answering PUBCOMP finds the
  terminal reservation and settles nothing further (any wire debt it answers is consumed).
- **The completion worker is process-local.** It carries withheld acknowledgements and
  unsettled cleanups; a crash loses it, and the durable state carries on without it — an
  unconfirmed completion's PUBREL redelivers after the resume (or, if its batch landed,
  recovery finalizes the terminal slot), and a recorded cleanup's terminal slot is
  finalized by the next recovery. A worker adopts the slot as it reads it, counter included,
  so a later acquisition of the exchange no longer blocks it; a live action token it cannot
  see drain does, and the worker keeps re-checking at the capped delay until that holder's
  drain (or a resume) clears it. Progress after a crash therefore depends on the
  client reconnecting; losing durable evidence, or dropping the retries of a live worker
  that is still authorized, is outside this residual.

**Capacity and identifier custody belong to the exchange
([issue #107](https://github.com/nberlee/mqtt-nats-broker/issues/107) row 5).**
An ordinary
obligation's Receive Maximum charge and its packet identifier are held by the custody
ledger from its admission's reservation until the EXCHANGE durably ends, and a
scheduling-map removal — a metadata disposition, an abandonment, a tombstone, a
destruction without evidence — releases neither (`docs/ARCHITECTURE.md`, "Capacity and
identifier custody belong to the exchange"). An unsent obligation is ended durably
(`WithdrawnUnsent`) wherever its whole-exchange evidence stands. What remains, stated as
limits:

- **An ordinary exchange with no ending route holds its charge and identifier until the
  generation is discarded.** Since
  [issue #90](https://github.com/nberlee/mqtt-nats-broker/issues/90) the gated
  door no longer destroys a register
  without the marker evidence: a cancellation or nonce verdict is not that evidence, and the
  door's no-marker and missing-exchange rows refuse, so the register stays the durable
  carrier of what a late acknowledgement completes. An unacknowledged exchange is held to
  discard now only where nothing can take its acknowledgement: no acting entry, no
  AckRoute or HandBack binding
  ([issue #99](https://github.com/nberlee/mqtt-nats-broker/issues/99), "A late
  acknowledgement is bound before it arrives"
  in `docs/ARCHITECTURE.md`), and no resume that restores an acting entry for it (its
  register already gone, or one recovery keeps reserved). There the ledger keeps its charge
  and identifier at `Publish` (nothing is manufactured), and at Receive Maximum 1 that
  session delivers nothing further at QoS 1/2 until a Clean Start or expiry. This is
  [issue #108](https://github.com/nberlee/mqtt-nats-broker/issues/108)'s
  accepted cost: a lost message reported honestly rather than a second PUBLISH
  sent while the client may hold the first. **R-B stays a narrow residual:**
  a crash between receiving an acknowledgement and its durable advance leaves no evidence
  to complete from, and the next resume's recovery treats the exchange like any other
  possibly-attempted one; no completion is inferred.
- **Experimental session-affine deliveries are still counted from the maps** (chapter P);
  their metadata removals still release their charge. A shared-group QoS 1 delivery is
  charged by the ledger since 7a, and a retained QoS 1/2 one from its admission (7c), like
  an
  ordinary one. An affine delivery whose cancellation meets an absent unsent marker is
  kept reserved like any possibly-attempted register (the release authority's marker rule
  is uniform across classes), but it gets no AckRoute binding, since slot-only entries get
  none: its late acknowledgement is served only where the affine route's own
  acknowledgement path reaches it, and otherwise the reservation is held until the
  generation is discarded (chapter P).
- **A PUBACK frees the slot one authority round-trip later than before**: after the
  exchange's advance lands and is observed, not when the scheduling entry is removed. The
  observation is the custody dispatcher's (below): the advance hints it, and an
  indeterminate read is retried on the dispatcher's own cadence rather than waiting for
  another offer or a resume.
- **A resume reads the generation's inventory before CONNACK.** A census that fails, or
  that meets a duty entry below the ledger's high-water mark or an exchange it cannot
  read, withholds new QoS 1/2 delivery (an incomplete census) and identifier allocation
  (either) until a re-observation settles it. It does not lose the deliveries already
  admitted: a validated register whose lineage the inventory could not decide keeps its
  identifier and source mapping under PROVISIONAL custody, and the uncertainty's
  resolution decides its projection (resolved live, it stays and its redelivery reuses the
  identifier; resolved ended, it is removed and the identifier freed). Its PUBLISH is
  still sent only through the durable acquisition, which compares the register it names.
  An unreadable entry or exchange is an unsupported shape and is refused, not interpreted:
  if it never becomes readable, the session withholds allocation until its generation is
  discarded. Two more shapes are refused the same way
  ([issue #90](https://github.com/nberlee/mqtt-nats-broker/issues/90)): an
  ordinary register with no
  exchange that is not a positively identified pending cancellation fence (no
  `cancel_origin: pending-create`, or the sparse form not met) is refused rather than
  interpreted: with a complete census, recovery reserves its identifier like any register
  whose exchange the inventory did not reach, and no cancellation bit exempts it; and a
  register whose
  `cancel_origin` is missing while
  it is `Cancelled`, unknown, or present while it is not `Cancelled` (and a
  `pending-create` body outside the sparse fence form) fails the shape check at decode.
  Development stores holding cancellations written before `cancel_origin` existed read
  those registers as unreadable and reserve them; recreating the streams is the remedy, and
  nothing migrates them.
- **A live generation's history is retired behind a floor; what it does not reclaim
  ([issue #114](https://github.com/nberlee/mqtt-nats-broker/issues/114),
  RESIDUAL).** Since
  [issue #114](https://github.com/nberlee/mqtt-nats-broker/issues/114) a live
  generation resolves its exchange duties and
  retires them behind a proven contiguous floor (`docs/ARCHITECTURE.md`, "The inventory
  floor"): a resume, a custody census, an admission's identifier-exclusivity check and a
  shared release fence read `[Lo, Hi]`, not the generation's history, and the exchange
  records and duty entries of reclaimed positions are physically deleted. What remains:
  - **A serving generation's storage is still unbounded.** Every transition's outcome,
    every acquisition's action record, every resource record, closure and certificate
    stays on `$MQTT.inflight.` until its generation retires
    ([issue #133](https://github.com/nberlee/mqtt-nats-broker/issues/133));
    [issue #114](https://github.com/nberlee/mqtt-nats-broker/issues/114)
    reclaims a live generation's exchanges and duties only.
  - **An obligation that never ends in a live generation is carried, not reclaimed**: a
    delivery abandoned on an ACL deny that the client never acknowledges, a shared
    delivery stuck at Publish after another member acknowledged its source, and a
    transmitted delivery cancelled by a downgrade or a refused drain
    ([issue #108](https://github.com/nberlee/mqtt-nats-broker/issues/108)'s accepted
    cost) — each stated elsewhere in this file. So is a completed QoS 1 obligation whose
    deleted register a store recovery REVIVED (upstream MAXMSGSPER-REVIVAL, chapter U,
    measured by
    [issue #114](https://github.com/nberlee/mqtt-nats-broker/issues/114)'s own
    fixture after a server restart): the revived register names
    the lineage, so the floor carries its position rather than reclaim it, and the broker
    does not compensate. Their exchanges and duties stay until the generation is
    discarded, bounded by the identifier space, and each time the floor passes them they
    are rewritten to a representative above it — at most half as many writes as positions
    reclaimed, amortized, because a horizon executes only once it reclaims at least
    `max(32, 2 x relocations)`.
  - **The floor trails the history.** It advances only past positions that are provably
    finished, from a horizon each broker measures on its own, a few dozen positions per
    dispatcher unit, when the span exceeds 256 positions, on an ending, a resident ledger
    read or a 30-second periodic re-arm, and every write it makes yields to announced
    foreground operations. A position that cannot be read stops it there until it reads.
    So `[Lo, Hi]` is the outstanding work plus up to a few hundred recently finished
    positions plus what is carried, and resume latency grows with that, not with the
    history.
  - **A discarded generation's exchanges and duties stay** (the 7d residual below): the
    floor moves only in an OPEN ledger; a seal freezes it, though deletions already
    authorized below it finish before the recovery root retires.
  - **The ended-lineage veto keeps one string per ended lineage** whose register still
    stood, or that the session object still projected, at the last floor run; the prune
    runs on the next ending or resident ledger read, so a session with no further traffic
    keeps them.
  - **A delivery admission outlasts the admitted background attempts on an empty
    identifier, and only there
    ([issue #116](https://github.com/nberlee/mqtt-nats-broker/issues/116)).**
    The ordinary and
    shared delivery admission ladder announces itself as a foreground authority operation
    since [issue #114](https://github.com/nberlee/mqtt-nats-broker/issues/114),
    so no background attempt admitted after it starts can take its attempts;
    attempts admitted BEFORE the announcement still may, one per background actor of the
    client registered at the announcement (each session object's retained driver,
    continuations, reclaimer, floor unit and exclusion reclaim, and each recovery visit of
    the client's roots). Its budget is one more than
    those actors (and never fewer than six), and an attempt that reached the commit is
    spaced from the next by the shared contention wait, so they alone cannot exhaust an
    admission to an empty identifier. They still can when the ladder has spent attempts on
    its own classification or cleanup of an OCCUPIED identifier: its first create meeting
    a same-delivery occupant, and the marker, cancellation-tombstone and complete-source
    reaps each consume one. Not covered at all: another broker, the adopted teardown's
    completion, same-client writes made without an admission (the retained PUBREL action
    drain's completion, the denied delivery's disposal timer step, among the others the
    bullet on foreground priority lists), foreground operations of the same client
    contending with each other, and store failures. Nothing is stranded or doubled: an
    attempt that may have landed installs admission continuity, and a never-landed one is
    deferred and its source NAKed when the admission's custody reservation is released,
    which is at once when every attempt settled and at AckWait at the latest. The cost is
    latency, with no finite bound under repeated contention, plus the settlement of each
    attempt that reached the commit (up to six per offer): a resolution, and for one it
    leaves unresolved a create-only aborted outcome record and a second resolution.
  - **The converted foreground authority loops outlast the admitted background attempts,
    and only them.** The cancellation's withdrawal or tombstone
    (`markInflightRegisterCancelled`), the recovered PUBREC (`recordRecoveredPubRec`), the
    PUBREL acquisition's foreground arms (`acquirePubRelThroughAuthority`) with the PUBREL
    callback's redispatch (`admitStoredPubRel`, announced across its loop) and the PUBCOMP
    terminalization (`mqttTerminalizeOnPubComp`) announce themselves and take one attempt
    more than the client's registered background actors (never fewer than six), each
    re-attempt after a commit-stage loss spaced by the contention wait, so the attempts
    admitted before the announcement cannot exhaust them. Other brokers, the adopted
    teardown's completion, unadmitted background writes, foreground operations of the same
    client and store failures still can, and so can a loop that spends its attempts on its
    own classification or cleanup (a certified-token clearance, the redispatch's recovered
    PUBREC or custody transfer). Exhausted, each costs what it always did: the
    cancellation leaves the exchange at Publish holding its Receive Maximum unit and its
    identifier until a later resume honours the verdict, and a never-landed exhaustion
    records no owed withdrawal (under Receive Maximum 1 the session's QoS 1/2 deliveries
    stall until then); route B's recovered PUBREC quarantines the slot and marks the
    identifier space incomplete, so nothing new is allocated session-wide until a later
    resume completes, and the drain resume skips that drain; the PUBREL callback waits out
    AckWait, and the PUBREC handler's retained PUBREL goes to the continuation; the
    PUBCOMP goes to the completion worker after 2 s, holding the unit, the terminal
    reservation and the canonical PUBREL acknowledgement. Nothing is lost or doubled on
    any of them. The added cost is time with the session's background writers held — at
    most six attempts and five 10-25 ms waits per call, eighteen acquisitions and fifteen
    waits on the PUBREL callback's acquisition path — and for the cancellation up to six
    durable ABORTED outcomes per call where it left three. A caller that admits each
    attempt (exclusion reclaim, the retained withdrawal, the retained continuation) is
    background and keeps the three-attempt budget, unannounced. The classification of
    every loop is `bounded_reattempt_census_test.go`.
  - **The send-section acquisition outlasts the admitted background attempts, and only
    them.** A delivery's acquisition of its output action is foreground too (the retained
    driver's own excepted, which stays background), and its budget is one attempt more
    than the client's registered background actors (never fewer than six), so attempts
    admitted through the handshake cannot exhaust it. The bound does not
    cover writes background code makes without an admission (the retained PUBREL action
    drain's completion, the denied delivery's disposal timer step), foreground operations
    of the same session contending with each other (acknowledgement advances, another
    delivery's admission or acquisition — spaced by the shared contention wait, not
    bounded), another broker, the adopted teardown's completion, or the custody
    dispatcher's other units. Exhausted, the acquisition re-offers at AckWait:
    latency, not loss.
  - **The acknowledgement's terminal release has the same bound.** A PUBACK's or refused
    PUBREC's `publish -> publish_terminal` advance re-runs its whole attempt, from a fresh
    read, up to that budget, so the admitted background writers alone cannot push it to
    the continuation (a resume's source-retirement step had deferred a restored drain's
    claim release by the continuation's 2 s delay). The same writers the bullet above
    excludes can still exhaust it; the continuation then finishes it at
    `mqttActionReconcileDelay`, as a single failure always did: latency, not loss.
  - **The reclamation proof reads absences as facts**: that the register subject no longer
    names the lineage, and that no duty inside the floor names an absent exchange. A store
    read failing as "no message" (upstream
    [issue #111](https://github.com/nberlee/mqtt-nats-broker/issues/111),
    chapter U) would be believed here as it
    is at every other point read; the broker does not compensate.
- **The custody dispatcher reconciles without traffic, within stated limits
  ([issue #99](https://github.com/nberlee/mqtt-nats-broker/issues/99)).** The
  custody observer is an admitted worker holding the incarnation lease, and it runs as a
  dispatcher of BOUNDED units: at most eight per iteration, scheduled round-robin across
  its queues (hints, a requested pass's targets, due read retries, due owed withdrawals),
  each re-checking its captured generation, epoch and ledger. Nothing retries inline: a
  unit without progress backs off from 100 ms, doubling to `max(100 ms, min(5 s,
  AckWait/4))` with +/-20% jitter, and progress resets it; a tracked timer is armed for the
  earliest eligible item, a latched demand or a throttled census. The census over the
  generation's history is O(H) and is not a unit: it runs at most once per cap interval
  across every trigger (`lastHeavyAt`). A unit makes at most one handoff to an existing
  owner (terminal retry, intent resolution, owed materialization), and that owner's
  execution is not the dispatcher's. Its derived bound is **152 dispatcher requests per
  pass** (eight units of at most 19 requests, an ordinary withdrawal being the largest;
  an admission-settlement unit settles every unsettled attempt of its admission at up to
  five requests each, and the ladder makes at most `mqttInflightStoreAttempts` = 3
  attempts, so it stays within 15), with the census and inherited-owner execution
  EXCLUDED. An admission-continuity unit (below) takes ONE step, each within its own row:
  settle the attempt, OR classify (two reads), OR one withdrawal; a classification that
  finds a withdrawal due re-queues the record so the withdrawal is the next unit's step.
  Nothing here bounds a pass's total cost, the time to
  completion or the retries until convergence, and every
  inherited-owner request count observed in tests is a measurement, not a bound. The
  deltas this item adds to existing owners: one marker read per write-boundary evaluation
  that must refute a cancellation; at most one whole `intendPubRelSlot` per resolver
  attempt for an AckRoute's owed successful PUBREC; the admission classifier's marker probe
  for a cancelled `publish` occupant, moved before classification (an added read where it
  ends in a reap or an abandon); and the exclusion-reclaim pass's pending-fence step,
  charged to that pass's own 64-request budget at no more than six requests per step.
  Progress depends on storage answering: while JetStream cannot, the dispatcher keeps
  backing off and releases nothing. It never reads or clears `piSpaceIncomplete`.
- **An admission that may have landed withholds its source rather than doubling it
  ([issue #99](https://github.com/nberlee/mqtt-nats-broker/issues/99) WP5).**
  When the ladder gives up on an admission the custody ledger reports
  landed or unsettled, an admission-continuity record keyed by the source delivery makes
  `trackPublish` refuse that delivery's offers, and the custody dispatcher decides the
  first admission one bounded step at a time: it settles an unsettled attempt; retires the
  record on an exchange that owes no further delivery (ended, its delivery abandoned, or
  its generation discarded); NAKs the source when nothing of the allocation landed; and,
  for a landed never-sent obligation (register at `publish`, no token, exchange at
  `Publish`), withdraws it under the admitting connection's recorded licence (a successor's
  boundary refuses it, and the successor's recovery decides) and then NAKs the source, which
  is re-offered and admitted once (witnessed by W5b). Across a cold peer resume the record
  dies with its broker and the peer's recovery decides by the source: it withdraws the
  obligation over a gone source and restores and continues it over a live one
  ([issue #151](https://github.com/nberlee/mqtt-nats-broker/issues/151)).
  **Residual:** for every other state of that first admission (possibly attempted, past
  PUBREC, an action token, unreadable) no disposition was built, because no
  witness reached one, so the refusal STANDS: the source delivery's offers are withheld
  (never delivered twice) while the record is retried at its backoff. A resume that
  restores this allocation's own entry (same identifier, nonce and source delivery)
  supersedes the record: `trackPublish` or the dispatcher's next unit, whichever runs
  first, retires it, and the restored entry serves the offer (witnessed over a live source
  by W5b's same-object-resume subtest). Otherwise the record is dropped only with its
  generation (a discard or a clean start). Only the ledger-admitted classes (ordinary and
  shared) install one; a retained delivery and an experimental affine one install no
  record (chapter P keeps the affine route's own behaviour).
- **A restored delivery denied on resume is abandoned, not retransmitted, and its
  identifier remains held until valid protocol completion and cleanup or generation
  discard.** Abandoning the retransmission
  §4.4 would require is a deviation; the ordinary delivery's abandonment is durable
  and its IDENTIFIER is held, because §4.3 ties identifier reuse to the
  acknowledgement. Its Receive Maximum charge is released on the resumed connection (Spec5
  §4.9). While the abandonment cannot be made durable — a send section open, the
  connection having itself acquired the delivery, an unresolved write — the source is left
  unacknowledged; installed authorized owners retry without requiring a re-offer.
- **A restored delivery already claimed by an UNSUBSCRIBE or QoS 0 downgrade drain is NOT
  abandoned**. Terminal denial keeps the previous scheduling-entry and
  register disposal and the source acknowledgement, and writes neither
  `delivery_abandoned` nor `DeliveryAbandoned`. Since
  [issue #90](https://github.com/nberlee/mqtt-nats-broker/issues/90) a POSSIBLY
  ATTEMPTED entry's
  removal there installs an AckRoute binding in the same critical section and the door
  preserves its register (no destruction is licensed), so the client's
  late PUBACK or PUBREC completes the exchange and its custody releases
  (`releaseTransmittedIdentifier`). Where no acknowledgement ever arrives, or the entry
  carried no possible-attempt evidence, the exchange stays at `Publish` with no ending route
  and its Receive Maximum charge and identifier remain held,
  including across same-generation recovery, until generation discard; at Receive Maximum
  1 this can prevent all subsequent QoS 1/2 delivery until Clean Start or expiry. This is
  an explicitly deferred
  [issue #108](https://github.com/nberlee/mqtt-nats-broker/issues/108)
  limitation, and this population receives no durable
  abandonment suppression: the drain's own claim and finalizer are unchanged, and nothing
  here completes the drain claim.
- **A non-abandoned `*PendingDrain` exchange whose PUBREL holder died holds its
  charge** until a certificate-backed settlement or a generation discard. Since
  [issue #107](https://github.com/nberlee/mqtt-nats-broker/issues/107) 8c
  a usable persisted certificate of the holder's connection clears its token and, for a
  `pubrel_terminal` slot, completes the drain to Terminal (`op-certified-drain`,
  `outbound_close_cert.go`), which releases the charge and the identifier
  (`mqttExchangeCharge`, `outbound_custody.go`). With no usable certificate it is the
  PUBREL-holder residual above. A historical abandonment fact keeps the charge released,
  but does not release the identifier or the live output hold.

With stable serving authority and eventually successful operations, installed disposal and
cleanup owners converge without incidental traffic while their required actions remain
authorized, including cleanup of durably established abandonment.

A failed or incomplete recovery, cold or same-object, including one that displaced the
tenure of an installed but unlanded disposal, may remain fail-closed until a later
successful resume. Returning storage alone does not guarantee progress for this
population. The durable exchange obligation remains preserved; a retained old-tenure
disposal preserves its evidence, unresolved handles and restrictions but cannot submit its
denial under successor authority. The next successful synchronous recovery reconstructs
the durable obligation and routes it under its own tenure, making any required fresh
authorization decision and completing the existing transactional drain-floor handoff
before activation. Thereafter, owned disposal and cleanup converge under the stated
progress assumptions.

While recovery-dependent disposition remains unresolved, the affected source is not
acknowledged, transmitted or made actionable as a drain claim; its identifier is not
reused, and required custody and suppression evidence is not destroyed. This residual does
not excuse a lost installed obligation, dropped retry after admission failure, unsafe
acknowledgement handling, suppression loss, or failure of an otherwise authorized owner to
retry.

P-12 f6 remains an accepted residual, not fixed or refuted: the original no-reconnect
requirement remains unmet.

"Source acknowledged" refers to JetStream source settlement; valid identity-bound
MQTT ACKs retain their meaning. Local abandonment alone does not release the
identifier; later valid protocol completion can, subject to source and output
holds. The drain-owned limitation and retransmission deviation above remain.

An unpersisted successful PUBREC is not reconstructible from an abandoned pair
after process loss. Live admission-refused work remains owed and must be retained.
ACK-first terminal/rejected cleanup retains durable source identity and
suppression until confirmed source settlement even when abandonment never landed.
Successful recovery reconstructs this cleanup without inventing abandonment or
requiring source redelivery.

**What the output boundary does not cover.**

- **Experimental affine QoS 2 output** (PUBLISH and PUBREL) is still acquired by the slot
  machine's standalone register CAS, writes no action record and is written raw; its
  conversion is chapter P's. Shared-group QoS 1 output is acquired and executed through
  the authority since 7a, like an ordinary delivery's. This is a chapter P boundary, not an
  alpha residual: it is neither repaired nor accepted for supported traffic.
- **Abandonment evidence is process-local (accepted residual).** An ordinary
  acquisition given up before it wrote is recorded ABANDONED on the connection that
  abandoned it, which only stops that connection from executing it; it neither ends the
  durable token nor serves as cross-process completion evidence. A persisted certificate
  ([issue #107](https://github.com/nberlee/mqtt-nats-broker/issues/107) 8c) or
  the generation's discard governs the remaining hold. This is distinct from
  the durable `DeliveryAbandoned` fact and the source-suppression obligations above.

**A shared delivery another member consumed while its member was away stays charged
(pre-existing).** A persistent member that disconnects with a
transmitted, unacknowledged shared QoS 1 delivery keeps that exchange, its identifier and
its source mapping, so on its resume the group's redelivery to it is retransmitted under
the same identifier with DUP set. But the group may instead redeliver the source to
another member while this one is away (Spec5 4.8.2 lets the server do either), and once
that member acknowledges it the source is gone: this member's exchange is never resent,
stays at Publish, and holds one Receive Maximum charge and its identifier until the
generation is discarded. Independent replay of a consumed group message is not provided;
complete reconnect conformance for shared deliveries is not claimed.

**The release fence makes that stuck exchange hold its group too (7e, stated cost).** An
acquisition is released only when no exchange naming it is still at Publish, because that
exchange's only retransmission is the group consumer's re-offer of the source. The fence
cannot tell the stuck exchange above from a live one — proving the source gone would rest
on an absence read, which this design never treats as a fact — so an UNSUBSCRIBE (or any
other release) of that acquisition is WITHHELD for the rest of the generation: the
acquisition stays listed and closed, the group incarnation stays held, and the
interest-retained backlog for that group keeps accumulating even if no member serves it,
until the generation is discarded and its recovery owner's closing releases it. Each
re-attempt of a withheld release (the owner's re-trigger, every stable pass of the verdict
sweep) also advances the session's outbound authority once, so a concurrent authority
operation of that session pays one compare-and-swap re-read.

**Shared QoS 0 output can overlap a later hand-back (accepted).** Before
output, a shared QoS 0 offer checks the session's source disposition. An existing HandBack
binding or unresolved disposal prevents output and positive source acknowledgement. The
check does not reserve the source against a disposal or recovery installation that occurs
afterward. Consequently, an offer that passed its authorization and disposition checks may
emit a QoS 0 PUBLISH even though HandBack is installed before its source-ACK submission.
If HandBack remains held at submission, the ACK gate submits a paced NAK instead of a
positive ACK; an unresolved disposal also prevents positive acknowledgement. The source
remains eligible for group redelivery, so recipients may observe duplicate application
messages, including delivery to another group member. This is the duplicate-delivery class
already possible when the JetStream source is redelivered before acknowledgement. It is
not an at-least-once delivery guarantee for MQTT QoS 0, and no duplicate-count or timing
bound is claimed. The overlap does not authorize a denied offer or allow this member to
positively acknowledge a source while HandBack is held.

**An accepted residual: ordinary QoS 1/2 acknowledgement-cleanup latency.** An ordinary
acknowledgement's terminal cleanup now runs `opAdvanceExchangeAck` and THEN deletes the
register (`recoverPublishTerminalSlot`), one authority round-trip more than the
pre-[issue #107](https://github.com/nberlee/mqtt-nats-broker/issues/107) slot-only path. A
packet identifier re-allocated inside that widened interval finds the prior terminal
register still on its subject, classifies `mqttSlotDispTerminalCleanupWithdraw`, and is
withheld to its source consumer's AckWait redelivery (default 30 s) rather than sent
promptly. The interval is a pre-existing one — the slot-only path has the same
terminal-register-on-reused-PI window — that this change widens by one round-trip.
Converting the shared class does not delete the register inside the advance batch — the
advance writes a terminal register and terminal source completion still needs that
register as its durable carrier, and nothing has shown that deleting it inside the batch
is safe. Closing it needs a carrier/settlement design of its own, and the delay is
accepted as a stated residual rather than owed work: the window needs an identifier
re-allocated within one authority round-trip, and no frequency bound is claimed.

**The recovery pass.** A closing
transition allocates a
REACHABLE
RECOVERY ROOT in the same atomic batch that writes the closure, seals the inventory and
enrols the
durables, so a closed generation is discoverable by construction rather than by a later
write that
a crash could lose. An account-manager pass walks the directory on the periodic sweep's
cadence,
within an explicit budget of WORK UNITS rather than store calls — a unit is charged where
work is dispatched, and the helpers it calls carry nested reads it does not itemise — with
capacity reserved for its own progress
writes, and
executes the affine cleanup family end to end: the readiness assertion, the provisioning
seal, the
deletion authorization, the physical delete, the classified outcome and the duty's
resolution —
the last two in ONE batch. One part of that family is deliberately OUTSIDE the
store-operation
budget: the readiness WALK is account-wide and cannot be filtered, so charging it per
record would starve it rather than bound it. It is capped at ONE attempt per pass
instead, and what protects the sweep goroutine is cancellation rather than accounting —
between the enumeration's reads and before each record's processing unit, with a unit
already entered running to its end (nested reads, up to `mqttQ2AffClaimAttempts`
load/CAS rounds, its mutations, and on the discard side one reap that may itself advance
and delete). Shutdown therefore waits for one bounded unit, not for the account. The
pass ENDS after the root that spends the attempt, with that shard's traversal position
advanced past it and persisted, so a root whose resolution fails permanently cannot hold
the attempt against its siblings. That is the same walk the owner's teardown already
performs inline, so it performs comparable work rather than new work — though scheduling
another scan does add work. The walk itself takes an AUTHORITATIVE horizon and re-reads
the stream's end afterwards, asserting completion only when the tail has not moved, in
the same stream incarnation, with at most two fixed-horizon extensions; a fixed horizon
alone would be unsound, because MaxMsgsPer:1 means advancing a claim rewrites it at a
HIGHER sequence and `confirmSourceAckAndRecord` does so with no owner scoping, so a
claim of the discarding generation can be moved above it. **A latency residual is stated
and accepted here**: sustained movement of the assignment stream — a single write inside
every verification interval is enough, the writers need not outpace the reader —
postpones readiness indefinitely, delaying the physical cleanup and retaining the
recovery state. No MQTT client observes an error for it, which is why it is admissible.
The bound applies to the recovery pass's charged walk only; the uncharged callers keep
their behaviour, and the pre-existing unbounded orphan scan on the same goroutine means
this does NOT establish that the maintenance goroutine as a whole cannot hang.

A SECOND and more serious dependency is stated here rather than accepted as a residual:
the walk's completeness proof assumes the closed generation admits no fresh undiscarded
claim, and it can. `beginQ2AffOp` admits a shared QoS 2 move against LOCAL session
state and the claim CAS never contends with the durable closure, so a mover paused before
that CAS can install one after the final verification read. This is NOT admissible as a
residual, because it has not been shown to be harmless — a late undiscarded claim
disproves readiness, and while no redistribution witness has been established, neither has
harmless accumulation. It is open work, filed as
[issue #109](https://github.com/nberlee/mqtt-nats-broker/issues/109) **in
chapter P**, and it makes the
recovery pass a NON-SHIPPING CHECKPOINT whose readiness claim is conditional on that fence
existing. A SECOND and independent dependency stands beside it: the walk has no
authoritative completeness evidence, because a `STREAM.INFO` samples its state and its
leader name SEPARATELY, and because a failed store read is indistinguishable from an empty
suffix — the pinned server maps every error from the store-load calls to
`JSNoMessageFoundErr`. The walk now WITHHOLDS on that response rather than reading it as
an end. The two dependencies are of different kinds.
[issue #109](https://github.com/nberlee/mqtt-nats-broker/issues/109) is open
work in chapter P. [issue #110](https://github.com/nberlee/mqtt-nats-broker/issues/110)
is an upstream data-layer defect tracked as nats-server#8632
(`docs/known-upstream-issues.md`): not a residual or blocker this repository carries, and
not an alpha prerequisite under the boundary ruling, but it is NOT confined to this affine
walk; the supported path runs suffix enumerations it reaches too ("The storage this design
keeps in `$MQTT.inflight.`" below names them). For this walk, together they mean what is
demonstrated is execution over the exercised fixture populations, not affine recovery.

A generation whose duties are all terminal is retired: its completion
certificate is written and confirmed first, and only then is its root deleted.

The release gate's third fact asks whether the generation is REACHABLE — a root standing
at the address its own closure records, inside its shard's high-water — not whether that
root's sweep is unfinished. A finished sweep is not a retirement, and the gate does not
make one goroutine's liveness into its safety condition.

**What is transferred, and what is not.** Cleanup ownership is per TARGET, and the
selector is the
closure's own immutable discard disposition. A DISCARDING closure enrols its affine QoS 2
consumer
and that consumer's deletion becomes the recovery pass's; a closure that preserves the
session's
obligations enrols none, and its affine consumer stays the teardown's to delete exactly as
today.
The SHARED group durables are not resources of the authority at all: their release is the
shared-group lifecycle's — a group record arbitrating each logical group's physical
incarnation and holder count, a per-generation acquisition ledger the teardown SEALS before
it releases what the ledger lists, and a closing gate that withholds the record's release
until the sealed ledger is empty (`docs/ARCHITECTURE.md`, "A group durable is held by
arbitration, not counted by a scan").

**Shared release is delivered by that lifecycle rather than by this recovery pass, and
full P3 is not met.** A group durable is held by several sessions, so a name-based delete
racing a join needed a holder-set mapping plus physical-incarnation naming — one mechanism,
and a change to the production shared-subscription lifecycle in its own right, which is
what landed: the crash-left half of a shared release is recovered by the adopted teardown
(seal, release, gate) and by the orphan sweep's verdict and retirement passes, from records
they read, never from an enumeration's exhaustion. The affine recovery EXECUTOR is
demonstrated only CONDITIONALLY — on an admission closure accounting for every previously
admitted producer
([issue #109](https://github.com/nberlee/mqtt-nats-broker/issues/109), which
does not exist yet) and on authoritative enumeration
completeness
([issue #110](https://github.com/nberlee/mqtt-nats-broker/issues/110), which
awaits the upstream correction) — and full P3 remains unproved.

**Nothing in this section blocks cutover step 2.** The converted broker handles a reported
failure, an ambiguity, a concurrent change and a GENUINE absence by its own contract (a
genuine absence never establishes completion); a false absence or a false end supplied by
the store is the upstream defect's (`docs/known-upstream-issues.md`), and the broker does
not compensate for it. The affine executor's two conditions block only the EXPERIMENTAL
claim: session-affine shared-subscription QoS 2 is not an alpha release feature, and
[issue #109](https://github.com/nberlee/mqtt-nats-broker/issues/109) and
[issue #107](https://github.com/nberlee/mqtt-nats-broker/issues/107)'s affine completion
work are in `docs/ROADMAP.md`'s chapter P. Full P3 stays unproved either way, and
relocation completes nothing.

#### Three populations this change left unresolved (one since closed), none client-visible

Stated together because each is an accumulation rather than a lost message.

**1. Roots that never retire — CLOSED on 2026-09-22.** A shared group durable is no longer
enrolled into a closure, so no root carries an unresolved shared cleanup duty; the affine
populations below still stand.

**2. A delayed affine create that lands after certification.** The readiness assertion
does not
prevent a JetStream create already in flight: a creator that read it as absent and then
paused can
still land afterwards. What that leaves is consumer state, possibly with retained copies,
for an
ENDED affine generation — and nothing reaps it, because
[issue #40](https://github.com/nberlee/mqtt-nats-broker/issues/40) course E deliberately
removed the
only route that could. It is the same accumulation that residual already accepts, reached
through
a narrower window.

Its acceptance does NOT follow from being already documented, nor from "it loses no
message".
Incorrect delivery, lost completion evidence and premature identifier or capacity release
would
each violate the rule that a residual is admissible only where no MQTT client experiences
incorrect behaviour, and those remain the obligations of the existing delivery and discard
protections and of
[issue #107](https://github.com/nberlee/mqtt-nats-broker/issues/107)'s proof
custody. **A recreated consumer supplies no serving
authority and
no completion evidence.** The certificate and the seal certify THIS authorized cleanup
duty;
neither asserts that no consumer can ever exist at that name again, and no decision may
reinterpret
them that way.

**3. A creation over a CLOSED predecessor, which is PRE-EXISTING.** A generation closes
without
discard, a creation is reserved over it, the metadata write replaces the standing session
record,
and the broker dies before any teardown — leaving that generation's affine consumer with
nothing
naming it. The outcome is identical without this change: the trace writes a closure there
too, what it
does
not do is transfer the target, and nothing reaps an affine consumer either way. This
change
neither creates the window nor widens it, and no certificate is written about that target.

#### The behaviour the mechanism introduces

Stated now because it is a deliberate, permanent consequence of the design rather than a
defect to be removed later:

**A displaced connection may receive a late packet, and it may be that exchange's FIRST
transmission.** Bytes handed to a transport are beyond any durable arbitration. An action
acquired before a retirement is explicitly permitted to execute afterwards, on its original
connection with its original packet-identifier binding, because the alternative — treating
a
retirement as though it stopped a remote process's socket — is the false claim behind
[issue #107](https://github.com/nberlee/mqtt-nats-broker/issues/107)'s original
defect. The broker does not describe this as a duplicate: it may be a first
transmission, and a conforming client applies the ordinary QoS 1/2 rules to it.

A connection is treated as unable to emit only on a positive closure certificate, which only
the process owning that connection can produce. A timeout is not closure, and neither is
failing to observe another broker. Where no certificate is obtainable the obligation stays
outstanding — a leak, accepted deliberately against the alternative of destroying a live
exchange. The leak is tied to the GENERATION: an outstanding obligation holds its identifier
(through its exchange's identifier exclusivity) and its Receive Maximum charge (counted over
the generation's exchanges) until its generation is discarded, which is
[issue #108](https://github.com/nberlee/mqtt-nats-broker/issues/108)'s accepted
cost. A same-generation resume preserves the generation, so a resumed connection DOES carry
that identifier and that charge; a clean start or an expiry discards the generation, and the
fresh one carries neither. Since
[issue #107](https://github.com/nberlee/mqtt-nats-broker/issues/107) 8c a
persisted certificate of the holder's connection
ends the leak earlier ("A closure certificate outlives its process").

**Storage is reclaimed with its scope, not by its readers' silence.** Transition outcomes,
generation closures and the other classes listed in "The storage this design keeps in
`$MQTT.inflight.`" below are never deleted while their scope lives, because no proof exists
that every delayed caller has stopped referring to one; they are purged when their
generation or lifecycle retires
([issue #133](https://github.com/nberlee/mqtt-nats-broker/issues/133)). What a generation
that keeps serving accumulates until then is stated below.

**A later acceptance supersedes a pending one, and sustained competition has no starvation
guarantee.** An acceptance over a client whose previous acceptance has not bound yet
installs its own pending acceptance in the same authority CAS, so the earlier CONNECT's
bind loses and it refuses before CONNACK. The earlier CONNECT may be alive and about to
bind; it loses the race and is told so. This is deliberate: the alternative is waiting on
a pending acceptance whose CONNECT may have died, which the authority cannot tell from a
slow one. The winner is decided by the authority CAS and never by elapsed time. Nothing
bounds a client that reconnects repeatedly against a peer doing the same, so under
sustained competition a given acceptance has no guarantee of eventually serving.

Termination is likewise conditional on the STORE ANSWERING. Every step here is a positive
record — a create-only slot taken, a verdict read back — and a read or a write that neither
succeeds nor definitely fails leaves the acceptance UNRESOLVED, which is the honest answer
and not a decision. Such an acceptance refuses the CONNECT rather than guessing, and the client
retries; so an individual CONNECT terminates with a definite answer only while the session
store is answering, and no timeout is substituted for one that is not.

#### The storage this design keeps in `$MQTT.inflight.`

**What is kept, and until when.** The
[issue #107](https://github.com/nberlee/mqtt-nats-broker/issues/107) classes in
`$MQTT.inflight.` that carry a generation (closures, generation-scoped outcomes, closure
and completion certificates, readiness, resources, exchanges, actions, generation ledgers
and duty entries) are kept until that generation retires, except the exchanges and duty
entries a live generation retires behind its inventory floor (above).
The per-client authority and the lifecycle-scoped outcomes are kept until the client's
lifecycle retires. Generation and lifecycle retirement purge them below a recorded bound
([issue #133](https://github.com/nberlee/mqtt-nats-broker/issues/133);
`docs/ARCHITECTURE.md`, "Lifecycles and generations"). Before that, the only
`$MQTT.inflight.` deletes are exact-sequence deletes of registers, unsent markers,
retained `rel` records, retained material, recovery roots (after their completion
certificate) and a discarded obligation's register and `rel`.

**What is kept for the recovery epoch.** Name ownership (`own`, one record per physical
consumer name ever claimed), the lifecycle registry shards, the directory shards and the
shared group records (`grp`, one per group ever joined) are keyed by a name or a shard
rather than by a client, so no retirement reaches them. `own` and `grp` therefore grow
with the population of names and groups the account has ever used, not with its live
population, and no fixed bound is claimed for them.

**What a serving generation accumulates.** A generation that keeps serving (a persistent
session resumed again and again) is not retired, so it keeps, until it is: an outcome per
transition, contention losers included; a closure certificate per connection that
attempted an acquisition; an action per acquisition; its resource history; its
outstanding exchanges, duties and retained material under the existing rules; and the
authority's and the ledgers' current state. Its lifecycle keeps its Will anchors (below).
This is accumulated, not a ceiling: no fixed bound is claimed for it.

- **Per accepted CONNECT,** the acceptance batch and the bind each make one authority
  write and leave one lifecycle-scoped outcome; a teardown adds its claim batch's closing
  members and outcome, and the release's outcome. They are reclaimed with
  their scopes. A CONNECT whose acceptance landed and then failed leaves a pending
  acceptance, which the lifecycle sweep abandons.
- **Per admitted obligation,** its exchange, an outcome per transition (the admission and
  each later advance) and its dependency records (its duty entry and resource edges),
  written in the register's own admission batch and so adjacent to it in sequence.

**A delayed close certificate can outlive its generation's purge.** Connection-close
certificates are written create-only without advancing the authority. A delayed certifier
can publish after its generation's or lifecycle's purge bound, leaving a certificate that
the completed purge does not reclaim. The certificate cannot revive retired work or clear
another generation's tokens. At most one record remains per delayed acquiring connection;
this is not a fixed bound on accumulated records. A subsequent lifecycle retirement of the
same client reclaims it if its purge bound covers the write. Without such a retirement,
the record can remain indefinitely. Missing or unusable certificates still grant no
clearance.

**MAXMSGSPER-REVIVAL** (evicted-version revival; "A limit-evicted in-flight register can
revive on a crash recovery" below). Occupancy: the stream is non-empty for an account from
its first accepted CONNECT, so whole-stream emptiness is no longer an escape for any
account, single-session accounts included. Purged records are exposed too: a record a
generation's or a lifecycle's retirement purges after it was rewritten under
`MaxMsgsPer: 1` (an authority, a ledger, the session record) meets the defect's shape, and
for the session record the restore deletes such a revived record of a noncurrent
generation at its exact sequence and reads again (see "Session teardown" below). A
register is revival-ELIGIBLE only once an
obligation was admitted AND its subject meets the defect's conditions: rewritten under
`MaxMsgsPer: 1` (the acknowledgement advance), its survivor explicitly deleted (terminal
cleanup), and a recovery that revives (a crash, an unclean shutdown or a stale or missing
`index.db`; the clean-shutdown witness of 2026-09-24 reproduced it too, and no index or
rebuild cause is inferred from that witness). The permanent neighbours remove whole-stream
emptiness as an escape; they do not establish that any of them shares the register's
storage block, and no universal revival is claimed.

**[issue #110](https://github.com/nberlee/mqtt-nats-broker/issues/110)** (false
enumeration exhaustion; a failed read reads as the suffix's end). The
SUFFIX enumerations (`loadNextMsgFromSeq` over a subject filter) the supported path runs:

- `scanPubRelRecordsCharged` (`unsub_drain.go:3227`, on `$MQTT_out`), reached by a resume's
  register recovery (`recoverInflightRegistersOnce`, `inflight_register.go:9356`), the
  owed-PUBREL lookup (`findOwedPubRelRecord`, `pubrel_action.go:1596`), terminal PUBREL
  disposal (`disposeTerminalPubRelRecords`, `pubrel_action.go:2310`) and the drain PUBREL
  recovery (`recoverDrainPubRels`, `unsub_drain.go:3311`);
- the account sweeps over `$MQTT_sess` (`sweepSessionExpiries`,
  `sweepOrphanedConsumersBefore`, `buildSessionRefs`, `adoptAbandonedTeardowns` and
  `sweepAcqReleaseVerdicts`), through `walkSessionRecords` (`sess_record_walk.go`): its
  suffix enumeration above the subject listing's watermark, and the whole-stream one past
  a listing of more than one page. Its loads of the listed subjects take "no message" as a
  record deleted since the listing, so there a failed read skips that one record
  ([issue #179](https://github.com/nberlee/mqtt-nats-broker/issues/179));
- `collectInboundQoS2Candidates` (`orphan_qos2_sweep.go`, `$MQTT_qos2in`),
  `collectInflightCandidates` (`orphan_qos2_sweep.go`, `$MQTT.inflight.`),
  and `scanWillOutbox` (`will_outbox.go`, `$MQTT_willq`).

`sweepSharedGroupRetirements` (`$MQTT.shared.`) is no longer a suffix enumeration
(2026-11-09): it lists the group records by subject (`streamSubjectsComplete`), defers the
whole pass when the listing is incomplete, and loads each listed record by subject, so a
failed point read skips that group, whose retiring entry waits for the next pass.

The affine walks (`qos2_shared_affine.go:3820`, `:4008`, and the affine PUBREL proofs at
`sess_teardown.go:833`) are chapter P's. The duty traversal is NOT a suffix enumeration: it
reads the named ordinals 1..high-water at exact addresses in bounded batches
(`traverseGenerationInventory`), so its exposure is
[issue #111](https://github.com/nberlee/mqtt-nats-broker/issues/111)'s. The
subject listings read through
the stream-info API (`streamSubjectsComplete`, `enumerateInflightSubjects`) are a different
enumeration API: whether
[issue #110](https://github.com/nberlee/mqtt-nats-broker/issues/110)'s false
exhaustion reaches them is not established, and they
are not claimed covered by this list.

**[issue #111](https://github.com/nberlee/mqtt-nats-broker/issues/111)** (false
point-read absence). The CONNECT ownership reads: the authority read
(`loadOutboundAuthority`, where "no message" classifies the authority ABSENT and the
acceptance then composes a creation) and the registry shard a creation reads (an absent
shard is an empty allocator); the generation-standing reads (`mqttGenStanding`), where an
absent authority defers to the registry; and the record loads that classify "no message"
as absent,
among them the transition outcome, the generation closure, the generation ledger (an absent
ledger is an empty inventory), the duty traversal's entries (a missing entry is held
UNCERTAIN, fail-closed), exchanges, resources, name ownership and closure certificates.

**[issue #112](https://github.com/nberlee/mqtt-nats-broker/issues/112)** (a
create-only compare-and-swap admitted over an unreadable occupant). The
create-only writes: every transition outcome (and the ABORTED verdict that competes for
the same subject), each closure, a creation's authority and a
shard's first registry record, a reopen's session record, the first name-ownership claim
at revision 1, and each closure certificate.

The broker adds no compensation: each defect closes with its upstream correction and a
reviewed pin bump (`docs/known-upstream-issues.md`).


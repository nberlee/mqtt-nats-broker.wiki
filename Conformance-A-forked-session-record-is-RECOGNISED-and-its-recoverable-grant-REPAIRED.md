### A forked session record is RECOGNISED, and its recoverable grant REPAIRED

`$MQTT_sess` records carry `WID`/`PWID`, a parent pointer, so a survivor that provably
**CLAIMS the parent** of the record this broker was acknowledged for is recognised as a
SIBLING — which is what mints the repair grant. No record-derived route reports it as a
takeover ([issue #86](https://github.com/nberlee/mqtt-nats-broker/issues/86)).
The client is told **0x89 "server busy, try again later"**
instead of 0x8E, which invites the reconnect 0x8E forbids. Five classified paths consult
it — the definite rejection probe (bound and unbound), the ambiguity resolver, the two
CONNECT-time saves, and the persist observation's eviction worker. See
`docs/ARCHITECTURE.md`, "Recognising a forked session record".

What it does NOT do:

- **The persist-observation route now classifies, asynchronously, and that leaves its own
  residuals.** The eviction runs on a per-client worker that loads and classifies the
  surviving record before acting; on a body claiming our own parent it answers 0x89
  and leaves the
  displaced incarnation's delayed-Will outbox records pending. What that does not close:
  - a **lost observation is no longer lost**, and neither is a refused eviction: the
    observation channel is the session-record watch, and the committed-read backstop
    on the periodic pass re-reads every resident session's record and re-fires any
    trigger no decision consumed (`evictDecided`). What that costs is LATENCY —
    convergence is bounded by the next backstop pass that reaches the session, not by
    a fixed interval, because the pass is serial and does blocking JetStream work. See
    `docs/ARCHITECTURE.md`, "The session-record watch";
  - the watch itself can still **duplicate or drop** deliveries (an ephemeral
    `AckNone` push consumer, no flow control, delivery state not quorum-replicated);
    duplicates are inert (max-watermarks plus coalescing) and drops are the backstop's
    business. Nothing recreates a deleted or inactivity-reaped watch consumer under a
    live manager: the watch stays absent and the backstop alone converges until the
    next manager start;
  - the MOVED-record and lost-observation subcase is closed outright. Every broker is
    built from this tree (see the Compatibility boundary), so there is no older path to
    be asymmetric with. The bound deleted-record case is the next bullet;
  - a record that was **deleted** rather than moved is handed to the ownership marker,
    which converges an UNBOUND session. **Its BOUND outcome is split, and only one half
    converges.** Where the session's generation reads noncurrent in its authority
    (outstanding or retired), that standing plus the record's absence plus a full
    in-fence revalidation is a LICENCE, and the periodic pass retires the bound session
    itself with no traffic from the client, reporting **0x89 "ownership unsettled"**,
    never a takeover, since no record shape demonstrates a successor
    ([issue #86](https://github.com/nberlee/mqtt-nats-broker/issues/86)). Where
    there is NO such licence (the authority unreadable or undecided, or still reading
    this generation current), nothing converges: the marker stays armed and a bound Keep
    Alive 0 client that never sends again may strand for the life of the connection,
    until traffic drives the pre-dispatch settlement. That remaining half is a
    **permanent stated residual**, not filed work: the licence is the only positive
    evidence available, and absence alone is exactly the inference
    [issue #40](https://github.com/nberlee/mqtt-nats-broker/issues/40)'s
    site 3 exists to refuse. Absence is a real ownership fact — only a party that claimed
    the record at our sequence can remove it — but it is **not a successor fact**. No new
    connection need exist, and none is asserted. The disposal is right either way and
    the client's reconnect correctly gets a fresh session. **The disposal reports one
    `0x89` for every route to it**: a vanished record, an unreadable one, an undecodable
    one, a below-base one and a valid-shaped stranger all report it, and an operator
    cannot tell an ordinary retirement from a store fault from that line;
  - **without that licence, the deleted-record shape does NOT converge a bound session
    that never sends another packet.** Unlike the moved-record shape — where the eviction
    worker disposes a bound session itself — arming the marker hands the case to the
    record rejection settlement, whose unbound half refuses while a client is attached and
    whose bound half runs pre-dispatch on that connection's own readLoop. A
    conformant client sends a PINGREQ within its Keep Alive and therefore converges
    within about 1.5 intervals, but a client that negotiated **Keep Alive 0** and then
    goes silent has no such bound, so it can stay resident indefinitely after a lost
    teardown observation. This is the packet-driven property the bound settlement has
    always had (`docs/ARCHITECTURE.md`, "A definite record-CAS rejection is
    outstanding work"), reached by one more shape
    ([issue #40](https://github.com/nberlee/mqtt-nats-broker/issues/40));
  - a **serving window**: between the observation and the worker's decision the
    displaced client keeps being served for the worker's latency (a record read plus
    bounded retries). Any record write it triggers is CAS-rejected; deliveries in the
    window are the same exposure a lost notification always had;
  - a **lost newer observation can leave an older verdict's vocabulary to apply** — the
    worker decides from knowledge at least as new as every observation actually
    delivered before its decision, never newer;
  - a **clean-start** fork sibling CONCEDES here, and the reason is the write-lineage
    audit rather than the generation: the classifier does not consult the generation, and
    a create is parentless, so a clean-start sibling and a parentless create pair both
    concede at arm 2's `ackPWID` conjunct. See R-create below. The one-hop limit applies
    as everywhere — including
    through an UNRESOLVED local attempt: a save whose store landed ambiguously leaves
    the acknowledged pair stale behind a free fence, so a remote sibling of that
    unadopted attempt CONCEDES, while a sibling of the acknowledged record itself still
    classifies forked; a stale pair can only narrow the verdict, never manufacture a
    false forked one. Conceding answers `0x89` ownership-unsettled with the Will taken
    through ordinary handling
    ([issue #86](https://github.com/nberlee/mqtt-nats-broker/issues/86));
  - the **timer-cancel** consequences are unchanged in shape: both verdicts cancel the
    session-expiry timer (this broker may not write the record either way, so its timer
    must not fire against it);
  - on eviction, on both verdicts, the eviction tail discharges a parked deferred action,
    or hands a bound connection's live Will to ordinary handling, before the notification
    and the close ([issue #86](https://github.com/nberlee/mqtt-nats-broker/issues/86));
  - the eviction worker runs no cancel scan on any verdict, the displaced incarnation's
    Wills being the claimant's business at fire time;
  - on the forked verdict the preserved outbox record can **still be cancelled at
    `FireAt`** by its lineage-blind anchor, whose `minAt` any later acceptance lowers
    (filed separately);
  - **shutdown-time observations are dropped** once the dispatch gate closes or the
    watermark map is nilled;
  - **warm-up**: a record left in a developer's JetStream store before the recognition
    work carries no lineage; the first save over it stamps `{WID, PWID: ""}`, which the
    classifier refuses, so only the SECOND save yields a classifiable acknowledged pair.
    This is a property of the stored record, not of the writer — every broker runs this
    tree — and the same two-save warm-up applies after any state reset.
- **The recoverable subset of the erased grant IS repaired**, and the rest is not. What
  the reconnect re-asserts is the DELTA between the record this broker was acknowledged
  for and its parent: plain membership with its v5 options, both consumer identities of a
  multi-level filter, the drains an acknowledged packet staged, the
  void-register verdicts, and the PUBREL consumer where the survivor has none. The
  four recorded rejections of a repair are answered rather than waived: it is
  generation-anchored, so a capsule from an incarnation a teardown retired can never
  match; nothing replays bytes, because the payload is a semantic delta between two
  record-sourced snapshots; there is no worker and no repair write, because the only
  applier is the client's own CONNECT on its readLoop holding `sessLocked` and the accept
  transaction; and the write is the accept-save CAS itself, inheriting its conditional
  arbitration, rejection classification and re-drive. See `docs/ARCHITECTURE.md`,
  "Repairing a recognised fork". What it does NOT repair:
  - only a fork of a record **this broker authored**, and never the first record after a
    teardown re-mint: a restored record has no known parent content here, so no delta is
    computable and nothing is minted. A generationless or parentless record is repaired by
    NOTHING;
  - only on **this broker** and only while the survivor it conceded to is still the
    current record in the same incarnation — the capsule is memory, so a restart forfeits
    the repair, and any write since the verdict makes the anchor refuse permanently;
  - only where the survivor's **recorded grant EQUALS the retained baseline** for that
    filter. A filter whose recorded content differs, and two drains for one sid whose
    persisted content differs, are left to the survivor and never repaired: the record that
    is actually durable wins. Equality is not evidence that the survivor's author decided
    nothing about the filter — only that it recorded nothing this broker can see, which is
    the repair-authorization residual stated below. The non-repair is counted in the merge's
    log line, never guessed at;
  - **one losing branch, not the union of all recognised losses**: the first reconnect
    whose accept CAS lands advances the record identity and invalidates every other
    broker's capsule;
  - reaching the **cardinality bound** (256 capsules per account manager) forfeits the
    oldest client's otherwise repairable state. Two ordinary outcomes leave a capsule
    behind — a client that never reconnects here, and one whose reconnect merged, because
    a merge deliberately does not consume it — so the bound is reached by correct entries,
    not only by stale ones;
  - **two drains for one sid whose persisted content differs are refused, so a
    per-sequence progression is not repaired.** The CLAIMS are safe either way: the base
    was already draining, a committed drain adds no fresh claims and completion only
    removes them, so the survivor still names everything it says is owed. What is not
    repaired is a fact ABOUT one of those claims — a PUBREL intent, a packet identifier
    or a store attempt — that our branch acknowledged and the
    survivor's did not. The visible consequence is the survivor's own: recovery treats a
    delivery whose intent it does not hold as still in the PUBLISH phase and may resend
    the payload, which is the state the survivor's branch would have reached with no fork
    at all. Refused rather than merged because nothing orders the two acknowledgements;
  - a session whose record exceeds **64 KiB** (`mqttGrantBodyMax`) retains no bytes and is
    therefore not repairable at all — and the same bound applied to the SURVIVOR refuses the
    whole merge for that pass, because a survivor whose grant cannot be materialised cannot
    show its conflicts and nothing may be re-asserted over it. The capsule outlives the
    refusal (a re-driven pass against a readable sibling can still merge) and dies through
    the ordinary anchor refusal once a landed save makes the record this broker's own. The
    repair holds two record bodies per resident session, and that is bounded rather than
    trusted: a very large subscription set
    forgoes the repair instead of doubling its footprint. The grant is materialised from
    those bytes only on the fork path, never on a save;
  - a repaired **QoS 2** membership whose PUBREL provisioning then fails is no longer
    accepted-but-dead: `processSubs` runs before the success CONNACK now, and that
    failure refuses the CONNECT ([issue #54](https://github.com/nberlee/mqtt-nats-broker/issues/54));
  - **shared-subscription membership and its acquisition-release verdicts are not
    repaired** ([issue #159](https://github.com/nberlee/mqtt-nats-broker/issues/159)).
    An acknowledged shared SUBSCRIBE or UNSUBSCRIBE on the losing branch is not
    recovered: an addition or a changed grant is lost, and a removed membership may remain
    in the survivor. Where the survivor names an acquisition whose release has already
    completed, every resume is refused before a success CONNACK, because the generation's
    ledger no longer lists that acquisition; repeated resumes do not repair it, and a clean
    start discards the affected session state. This holds for a 3.1.1 client too, since the
    reconciliation precedes its forced leave. The population is foreign-authored session
    records (the same-base boundary below), not competing broker-authored conditional
    writes. Issue #54 prevents an accepted-but-dead restoration; it neither recovers these
    changes nor resolves that refusal;
- **The verdict does not prove the survivor erased us.** A teardown claim is a full-body
  CAS off the same base, so a sibling can merely have become current after `clear()`
  deleted our record. What is established is only that the survivor is not demonstrably
  a successor of ours.
- **The ambiguity path's treatment.**
  `disposeForeignStateLocked` takes the parked deferred
  disconnect and DISCHARGES that action's
  Will against its original deadline
  ([issue #86](https://github.com/nberlee/mqtt-nats-broker/issues/86)).
  **What the discharge does NOT carry is the session's expiry**
  ([issue #30](https://github.com/nberlee/mqtt-nats-broker/issues/30), accepted
  as a residual 2026-10-12): the foreign discharge performs no session
  save and no expiry scheduling, so an ambiguously parked close later disposed as foreign
  leaves session expiry to the surviving record and its recovery, with no guarantee
  measured from the original deadline. Retained `uncertainLanded` continuations are also
  not cleared, and stay reachable while the old object is referenced, with no fixed
  reclamation bound. Both are PRE-EXISTING on the foreign path and rare: they need an
  ambiguous write and then a foreign verdict. This does not claim every parked or live
  Will is preserved; the
  [issue #127](https://github.com/nberlee/mqtt-nats-broker/issues/127) overlap
  is stated separately.
- **The bound 0x89 close leaves the session resident with its marker armed.** For a
  never-expiring session the object survives the close and the state terminates after one
  failed pre-CONNACK reconnect (whose accept save CASes against the forked record and is
  rejected, evicting the object), or sooner if the periodic unbound settlement runs first.
  That reconnect is silent: `c.mqtt.sess` is not assigned until after the accept save.
- **The one-hop limit is reached by ordinary operation**, not only by exotic histories.
  Once a landed save advances the acknowledged pair from `{a,p}` to `{c,a}`, a delayed
  sibling `{b,p}` of the PREVIOUS acknowledged record classifies as unrelated and concedes
  — which is precisely the fork this mechanism is about, missed because the base moved
  first.
- **Detection is LIMITED by an unstamped stored record, not disabled by it.** A save over
  a record that carries no lineage still writes a fresh `WID`, so siblings formed from
  that stamped base are detectable. What concedes is a fork based on the unstamped record
  itself, until one save establishes a new base.
- **Takeover versus takeover at one base is arbitrated by the record CAS.**
  [issue #31](https://github.com/nberlee/mqtt-nats-broker/issues/31) made
  every record write conditional, base 0 included, so two frontends writing off one base
  produce exactly one winner and a definitely-rejected loser that re-drives onto the
  winner's record — and the same-base boundary below makes that unqualified for two
  broker-authored conditional writes rather than true only within a term. What is NOT
  recognised is the pair produced by a write no CAS can exclude — an unconditional
  foreign one — where both records exist and the loser's is
  erased: a create is parentless, so that pair concedes. A clean-start side concedes for
  the same reason. A side whose observation
  was lost still decides nothing until the backstop reaches it.

  **A CREATE IS PARENTLESS, and the recognition it would supply is GIVEN UP.** Since the
  write-lineage audit, no create draws a parent from any source: not from the authority,
  an adopted marker's own `PWID`, `clear()`'s stamp of the record its claim held, or any
  session-interval register. Every route by which such
  an inheritance produced a verdict was reachable equally by a FALSE fork, and there was
  no route on which it was reachable only by a true one.

  There are two failure DIRECTIONS. A **missed recognition** concedes. A **false fork**
  reports a fork where none was proven and mints a repair for it; that is the dangerous
  direction. The create side has only the first.

  - **R-create — the parentless create pair is not recognised.** Two records both carry
    no parent — so arm 2's `ackPWID != ""`
    conjunct concedes from either orientation and the erased side concedes about a
    takeover nothing arbitrated. This
    subsumes every create-side sub-route: a creation, a reopen, a genuine first-ever
    interval and a client whose earlier lifecycle retired all reach the same concession by
    the same conjunct, with no interval identity to diverge, replay or regress.

    Pinned in both orientations by
    `TestMQTTParentlessCreateConcedesFromBothOrientations` across all three production
    create paths, and end to end on the wire by
    `TestMQTTCreateForkE2EAnswersUnsettledToTheDisplacedClient`.

    **Its cost is not vocabulary.** The conceding side reports 0x89 exactly as a
    recognised fork does
    ([issue #86](https://github.com/nberlee/mqtt-nats-broker/issues/86)),
    and destroys no durable Will state either. What differs is the REPAIR: a
    recognised fork mints a grant anchored to a record proven to claim our parent, and a
    concession mints nothing, because nothing was proven.

    **The residual is conditioned on EVIDENCE, not on a rollout.** It stands unless a
    route is found that produces a true create-pair verdict without also producing the
    false ones. A reserved parent token stamped on the record-absent arm is refused
    ([issue #33](https://github.com/nberlee/mqtt-nats-broker/issues/33)).

  - **R3 — a delayed same-base proposal that outlives an interval. CONDITIONAL: every
    consequence below holds IF this interleaving is reachable, which is not settled —
    see the closing note of this bullet.** Suppose a child write admitted
    against record `P` applies after `P` was properly retired and deleted and a create
    `X` took its place. `X` does not inherit `P`'s identity, so the lineage
    verdict is a CONCESSION rather than a fork, and nothing is repaired. Its other
    costs — all equally conditional on the supposition above, and all PRE-EXISTING: the
    survivor wins the
    single slot either way, so `X`'s granted state is lost and unrecoverable; the
    restore's deletion of the survivor, an unmarked record of a noncurrent generation, is
    destructive where it added state;
    the [issue #40](https://github.com/nberlee/mqtt-nats-broker/issues/40)
    stranded-session route applies; and a delayed STATE-CHANGING save can have its client
    acknowledged for membership the fence subsequently deletes — a conditional false
    acknowledgement that is a property of the delayed-proposal window and the fence.

    **What is and is not settled about R3.** The same-base
    boundary below is about two broker-authored CONDITIONAL writes taken from ONE base.
    R3's interleaving is a different shape — it involves a DELETE and a create at base 0 —
    so the boundary neither states it nor closes it. **Whether R3's interleaving is
    reachable at all is NOT settled**: that it is excluded by proposal ordering and
    the in-process per-subject guard is argued but not verified against the pinned
    server. Both writers reach
    whatever remains identically: the batch's apply-layer behaviour is measured
    (`test/depproof/README.md`, R-batch) and its refusals are the same code —
    `ProposeMulti` carries `proposeLocked`'s captured-term comparison verbatim, and a
    batch commit derives its expectation through the same
    `checkMsgHeadersPreClusteredProposal`.

  - **R4 — out-of-band record deletion.** `$MQTT_sess` must have `DenyDelete == false`
    because the broker's own deleter needs it, so an operator deleting a live record
    leaves the authority untouched. What it produces is a concession. Say the
    interval's create is `C{PWID: ""}` and an acknowledged save made it `S{PWID: C}`. An
    operator deletes `S`; the next create is `N{PWID: ""}`. Against a broker acknowledged
    for `S` that is a CONCESSION — `N` carries no parent, so nothing matches. Against one
    still acknowledged for `C` it is equally a concession. Eliminating either would need
    durable evidence of the record actually
    deleted rather than the last one retired, which no in-broker fence can supply for a
    deletion the broker did not perform.

  - **Not a recognition route: a teardown claim can be regressed by a write it cannot
    exclude.** The teardown claim every `clear()` caller takes is a full-body CAS at the
    record's sequence. Its route is
    an UNCONDITIONAL foreign write, which carries no expectation for the check to compare;
    a competing CONDITIONAL successor off the same base is excluded by the same-base
    boundary below.
    **Only ONE ordering is reachable.** The claim is CONDITIONAL, so it cannot be the one
    that lands
    last: if the unconditional write was admitted first it is in the stream's in-flight
    state and the claim is refused, and if it has already applied its new sequence refuses
    the claim too (the same admission rule stated for the re-attempt above). The reachable
    order is claim-FIRST, then the unconditional write, which evicts the marker and leaves
    the hollow survivor; the claim batch already made the generation noncurrent, so the
    restore deletes the survivor as an obsolete record, and a client whose save succeeded
    can lose its resumable state.
    Parentless creates do not narrow it — the claim
    is a record write of its own, not a create. This is the claim-apply window
    every `clear()` caller carries. Narrowing it means
    durable evidence of the interval a claim overwrote, which is new durable state for
    every caller.

  **What the AUTHORED-RECORD fork retains, and why.** Two CAS writes off a base this
  broker actually held still classify as siblings, and `sess_fork_repair.go` still
  repairs the grant one erased.

  At the pinned nats-server no Raft-level field preserves "these entries came
  from one `ProposeMulti`"; entries are pushed individually, popped as whatever prefix
  exists, regrouped by size thresholds, and each group rechecks leadership on its own.
  Batch identity is carried in the stream
  entry encoding and enforced at apply, so a committed prefix applies **nothing**, and
  the accepted CONNECT's authority and record commit together or not at all. The R-batch row
  is measured (`test/depproof/README.md`), and the broker's own use of the batch is
  asserted at the store boundary by `TestMQTTAcceptBatchReplicatedIndivisible`.

  **The same-base boundary (authoritative; other sections reference this one).** State it
  in three parts, and do not collapse them:

  1. **Closed.** Two BROKER-AUTHORED CONDITIONAL writes on `$MQTT_sess` taken from one
     base cannot both apply. Every broker-authored production writer of the record
     subject sets `Nats-Expected-Last-Subject-Sequence` — the accept batch, the
     non-accept save, the teardown claim and the expiry sweep's stamping — and the
     admission trichotomy then closes it: in the same term the second is refused as
     in-process contention; if its expectation was read in a term that has ended it is
     R-old, closed by the captured-term comparison; if it is read and proposed in the new
     term, the leader admitting it must still expose the earlier applied state, which is
     R-new. [issue #34](https://github.com/nberlee/mqtt-nats-broker/issues/34)
     established that trichotomy. No statement here may explain live behaviour by "two
     writes off one base can both apply".
  2. **Still open.** The same durable END STATE — a foreign body in the one slot, off a
     base this broker held — remains reachable, because an **unconditional** write is not
     a write the trichotomy speaks about at all. `test/depproof/README.md` scopes the
     proof to writes CARRYING a per-subject expectation; a headerless direct publish to
     `$MQTT.sess.<domainTk><cidHash>` carries none. Nothing validates record provenance
     at restore: `createOrRestoreSessionWithin` checks JSON, client ID, reserved membership,
     generation, the affine pair, teardown/retirement and overdue state, then adopts
     `WID`/`PWID` exactly as given. The open route is therefore any **foreign-authored**
     write: an unconditional one, or a conditional one expecting the current sequence,
     which applies as an ordinary successor while carrying lineage fields its author
     chose. Elsewhere this corpus names that class "an unconditional foreign write"; a
     publisher able to write one can write the other, so the shorthand changes no
     conclusion. Only the admission-order claims — a foreign write superseding this
     broker's own in-flight conditional write, and the teardown claim's claim-first
     ordering — depend on the write carrying no expectation. The reserved-namespace
     guards deny `$MQTT.>` to MQTT
     clients; they are not a guard against permitted NATS publication.
  3. **Untouched**, and the reasons differ per stream — do not collapse them.
     **Deletes** carry no per-subject expectation, so no admission closure speaks about
     them. **`$MQTT.inflight.`**
     ([issue #38](https://github.com/nberlee/mqtt-nats-broker/issues/38))
     needed no lineage;
     its identity-confusion route is remedied by identity conditioning plus bounded
     destruction. **`$MQTT_qos2assign`**
     ([issue #37](https://github.com/nberlee/mqtt-nats-broker/issues/37)):
     every claim write is funnelled through one CAS helper that always emits its
     expectation, so it needed no lineage;
     [issue #67](https://github.com/nberlee/mqtt-nats-broker/issues/67),
     [issue #68](https://github.com/nberlee/mqtt-nats-broker/issues/68),
     [issue #69](https://github.com/nberlee/mqtt-nats-broker/issues/69) and
     [issue #70](https://github.com/nberlee/mqtt-nats-broker/issues/70)
     are findings this admission closure does not speak to. **`$MQTT_qos2in`**
     ([issue #36](https://github.com/nberlee/mqtt-nats-broker/issues/36)):
     every write there carries its expectation, so it needed no lineage;
     [issue #66](https://github.com/nberlee/mqtt-nats-broker/issues/66) and
     [issue #40](https://github.com/nberlee/mqtt-nats-broker/issues/40) are findings
     this admission closure does not speak to.
     **`$MQTT_origin` and `$MQTT_teardown` are not in scope at all**: neither stream's
     records exist and both streams are REFUSED at startup. Nothing above retires a
     statement about any of these.

  **So the classifier is retained, on part 2.** Its predicate
  `found.PWID == ackPWID && found.WID != ackWID` establishes that
  the surviving body CLAIMS the same parent — never that it is provably descended from
  it, which unvalidated restore forbids anyone from concluding. That is still exactly the
  claim needed: a body claiming our parent does not establish a takeover, and classifying
  it foreign would dispose the session (`sess_rejected_write.go`, foreign arm) and skip
  the repair capsule.

  **What the re-founded route costs the REPAIR, stated as a residual.** The repair's
  conflict predicate (`mqttSurvivorDecidedGrant`) re-asserts our delta for a filter only
  where the survivor's grant EQUALS the retained parent's — read as "the survivor made no
  decision about this filter". Under the route this audit retired (two legitimate brokers
  racing off one base) that inference was sound, because the survivor was another broker's
  record. Under the route that remains, the body is whatever an unconditional publisher
  wrote, and equality with the baseline is no longer evidence about intent. Three things
  bound it, and none of them makes it an invariant. The predicate is conservative in the
  only direction that matters: anything the survivor states DIFFERENTLY is left alone and
  the non-repair is counted and logged, so a deliberate divergent grant is never
  overwritten. The re-assertion is applied by the client's own CONNECT under the accept
  save's CAS, not by a background writer. And an actor able to publish an arbitrary body
  to `$MQTT.sess.<domainTk><cidHash>` can already set that session's state directly, so
  the repair grants it no capability it did not have. What is NOT claimed is that the
  survivor made no decision — only that it recorded none this broker can see. Repair
  authorization is therefore weaker than classifier retention, and deliberately so: the
  classifier's conclusion is negative (no takeover is established) and needs no provenance,
  while the repair acts, and acts on an inference from body equality.

  Two tests carry that, and they are not interchangeable.
  `TestMQTTAuthoredForkStillClassifies` pins the classifier's SEMANTICS; it constructs
  lineage values and calls the predicate, so it says nothing about live reachability.
  `TestMQTTForkedRecordE2EAnswers0x89AndPublishesTheWill` is the retention oracle: it
  lands a valid-shaped record with an unconditional store and proves the live connection
  reaches the classifier, is answered 0x89, and publishes its Will.
  `TestMQTTForkedRecordE2EConnectRebuildsFromRecord` proves the capsule restores real
  delivery. Together they are what stops every concession above from being satisfiable by
  a classifier that had simply been removed.

  Both remaining bounds are unchanged. **No false verdict can resurrect state**: a
  capsule minted by the persist-observation route can never be APPLIED to a create,
  because the anchor requires generation equality and a create carries a freshly minted
  generation. And the **surviving record is deleted by the CONNECT restore wherever it
  carries a noncurrent generation** — R3 by construction, R4 only when the survivor
  happens to carry one.

  What remains structurally excluded is narrower than "no missed detection", and after
  this audit it is narrower still: every pair of creates concedes, whether or not they
  belong to one interval, because neither carries a parent. What no interleaving can
  produce is a FALSE fork between two creates, which is the direction the deletion buys
  and the reason it was taken.
- **The Raft window itself is not reproduced by any test.** What the tests stage is the
  DURABLE OUTCOME — two records off one parent, the later surviving under
  `MaxMsgsPer: 1` — with an unconditional store. Not reproduced: pre-proposal
  admission against stale applied state, the cleared in-process map, two success
  PubAcks to distinct brokers, and a second election. The replicated-JetStream tests
  pin that the pair survives Raft, a broker handoff and a node restart, which is a
  different claim and is stated as one.
- **A drain whose consumer another broker decided is NOT reinstated, and what only it
  carried is lost
  ([issue #107](https://github.com/nberlee/mqtt-nats-broker/issues/107)).**
  Fork repair reinstates a consumer of ours
  only while it still serves; a DRAIN of ours whose consumer the survivor's tenure has
  since disposed of (its record did not name it) is omitted, identity and contents. Where
  that drain carried evidence or pending work no independently continuing exchange
  represents — a PUBREL intent persisted before its exchange's PUBREC advance (the
  inventory still reads `Publish` and cannot infer the PUBREC), or an identity-bound
  release request — an owed PUBREL can stay unproduced, or a nonterminal exchange can keep
  its packet identifier, Receive Maximum capacity and resource holds for the generation's
  life (a Receive Maximum 1 client then receives nothing further); a reconnect alone does
  not repair it. Scope: a recognised erased branch carrying a drain the survivor lacks,
  AND a cross-broker settlement deciding its source, AND such drain-only work. Ordinary
  crash and reconnect recovery is not affected; no completion is inferred and no
  identifier released from the omitted drain. A MEMBERSHIP whose consumer was decided
  keeps its grant and gets a fresh consumer from the resume reconcile; what that consumer
  could no longer deliver is the vanished-durable repair's existing loss.
- **Fork repair's fence can refuse a CONNECT under sustained authority writes.** When fork
  repair reinstates a consumer, the accept's handoff preparation must find the outbound
  authority exactly where fork repair read it, and any write since — a disposal, or an
  unrelated write by a still-live predecessor connection — forces a full re-drive. Under a
  sustained stream of such writes the existing bounds (three full re-drives, the ownership
  deadline) end the CONNECT in a retryable refusal rather than a guaranteed acceptance. An
  unreadable fork-repair read also refuses the CONNECT before its accept, the repair kept
  for the retry.


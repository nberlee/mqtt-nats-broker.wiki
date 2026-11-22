### Delayed-Will suppression: the Will anchor, and what still escapes it

A delay-capable CONNECT allocates a Will anchor in its own acceptance batch on
`$MQTT_sess`, and every later acceptance of the same lifecycle lowers the anchor's
`minAt` to its own acceptance time in its batch
([issue #133](https://github.com/nberlee/mqtt-nats-broker/issues/133)). A claimant
suppresses a delayed Will only when its anchor's `minAt`, an acceptance of that EXACT
client strictly newer than the connection that created the Will, is BEFORE the Will fell
due. See `docs/ARCHITECTURE.md`, "Takeover suppression (the delayed-Will anchor)". Its
boundary and residuals are:

- **Two same-base claimant writes across a leader transition cannot both apply for a
  conforming `$MQTT_willq`**
  ([issue #34](https://github.com/nberlee/mqtt-nats-broker/issues/34)):
  neither claimant DIVERGENCE (a reclaim overwriting a licensing decision) nor terminal
  REGRESSION (a reclaim overwriting a committed `done`) is reachable
  against the supported server.
- **What is refused.** A write conditioned on base `S` can only reach the stream
  after a committed `done` has replaced `S` by one of two routes. **R-old** — an
  operation whose captured proposing term outlives that term — is refused by Raft's
  comparison of the captured term against the current one (`nats-io/nats-server#8370`,
  in the pinned floor since 2.14.4 and re-verified on each bump by `make depproof`),
  with two discriminating mutations and a control run on the pre-fence generation.
  That route is closed. Seven further shapes are refuted in
  writing in `test/depproof/README.md`; post-start mirror/source drift is classified
  outside [issue #34](https://github.com/nberlee/mqtt-nats-broker/issues/34)
  rather than left unnamed or falsely refuted.
  **R-new** — a newly elected leader admitting a CURRENT-term write — is refused by a
  readiness envelope and then by the per-subject expectation a serving leader
  reconstructs from its own applied state. The local fixtures and discriminating
  mutations exercise those boundaries; the pinned source identifies them; and a NATS
  maintainer independently confirmed that in-flight ownership and
  applied-before-serving guarantee correct header enforcement across elections
  ([`nats-server#8469`](https://github.com/nats-io/nats-server/issues/8469#issuecomment-5304075553)).
  Four repaired false-positive paths mean the harness remains a canary rather than the
  sole proof; the independent layers are why the route is closed.
- **Why the DIVERGENCE class closes with R-new.** Its ordering differs — the
  first write is a licensing decision rather than `done` — but the admission question is
  identical, and it reduces to the same inventory. For a second write taken from the same
  base to be admitted after the first: in the same term it is refused as in-process
  contention; if its expectation was read in a term that has ended it is R-old, which is
  closed; if it is read and proposed in the new term, the leader admitting it must still
  expose the earlier applied state, which is R-new. What the record CARRIES does not
  change the stream-level admission and sequence mechanisms that refuse it.
- **What the closure says nothing about.** `$MQTT_sess`, `$MQTT_qos2in`,
  `$MQTT_qos2assign` and `$MQTT.inflight.`: the server mechanisms are stream-independent,
  but each of those findings owns its own consequence, and **all of them have been
  audited on their own terms**
  ([issue #36](https://github.com/nberlee/mqtt-nats-broker/issues/36),
  [issue #37](https://github.com/nberlee/mqtt-nats-broker/issues/37) and
  [issue #38](https://github.com/nberlee/mqtt-nats-broker/issues/38);
  see part 3 of the same-base boundary above). It also
  does not claim the two backstops below
  the proved mechanisms — an entry admitted anyway is discarded by apply-time log order,
  and beneath that by the store's refusal of any sequence that is not the next one — but
  neither is mutation-proved and neither is part of any claim.
- **Post-start source configuration remains outside the closure.** `$MQTT_willq`
  validation rejects sources at manager initialization, but validation is a snapshot. An
  operator can add a source while an initialized manager keeps serving; its foreign
  writes carry no broker CAS expectation and can replace the one-slot subject. The next
  manager initialization refuses that shape, but the live configuration-drift interval
  is not bounded by
  [issue #34](https://github.com/nberlee/mqtt-nats-broker/issues/34)'s
  conditional-write contract.
- **A duplicate is still possible where no terminal evidence exists.** Everything above
  is about a COMMITTED `done` being taken back. It leaves the sanctioned duplicate below
  exactly where it was, and that is the honest boundary: the broker never discards
  completion evidence it holds, and it still republishes when it holds none.
- **The sanctioned at-least-once duplicate, stated by its real boundary.** That
  boundary is **external publication with no durable evidence of completion**. A crash
  is one way to reach it and not the definition, and there are TWO sanctioned triggers,
  each with its own test:

  1. **Lease expiry** with the publish externally done and `done` uncommitted. Recovery
     cannot tell a crash from a pause, a partition, or a live broker stalled inside its
     own process; all four look identical to it.
  2. **Enqueue ambiguity**, with no lease expiry involved at all: retry exhaustion
     leaves an UNCONFIRMED create, `publishWillFailSafe` publishes immediately, and a
     record that did land fires again later
     (`TestMQTTWillOutboxEnqueueExhaustionAfterLandedWriteDuplicates`).

  Republishing is the correct bias in both, because the alternatives are silence about a
  Will that may be owed, or durably cancelling one that may already have gone out.

  **A live broker reaches this without failing.** `mqttInitiateMsgDeliveryJSA` fans the
  Will out to subscribers first — irreversible, external — and then waits on
  `mqttSubsBarrier` before storing the QoS 1/2 copy; that wait is bounded by SHUTDOWN,
  not by the lease. The wait covers the `processSubs` runs in flight when it sampled
  (later SUBSCRIBEs cannot extend it), and each creates a JetStream consumer per
  filter, so one CONNECT session restore with a few dozen subscriptions on a cluster
  timing requests out holds it past the 30s lease. A peer
  reclaims the still-`publishing` record, reuses the persisted decision and publishes
  again. **One stall yields two publications, not unboundedly many.** `mqttSubsBarrier`
  is per account manager, so the stalled broker's `processSubs` does not stall the peer:
  the peer's worker runs through, commits `done` and deletes the record. A third
  publication needs each successive claimant to ALSO outlive its own freshly minted
  lease or fail terminal reconciliation — possible, but a separate condition rather than
  something the first stall causes.
  Bounding the barrier is not the fix — the fan-out precedes it, so abandoning there
  would skip the store that protects the racing subscriber and trade a duplicate for a
  LOSS. **Accepted as a residual (2026-10-12):** subscribers can receive a duplicate Will
  when a claimant stalls past its lease during subscription restoration; do not advertise
  an unconditional maximum of two. End-to-end phase-aware ownership remains the fix if it
  is taken up.

  The anchor did not introduce this: a slow barrier always let a peer reclaim and
  republish. The peer reuses the persisted decision instead of deciding again, which makes
  an already-permitted trace DETERMINISTIC rather than adding a new one. **This is the
  only duplicate class left, now that the
  terminal regression above is retired**, and the line was always evidence rather than
  liveness: here `done` was never committed and the system genuinely lacks proof of
  completion, whereas the retired class had `done` COMMITTED and then taken back —
  evidence it already held, discarded.
- **A Will anchor whose disposition is lost pins its lifecycle.** An anchor leaves only
  through its anchor transition, run by the broker that holds the Will's disposition, and
  a lifecycle retires only with no anchor left. Three routes leave one standing, and each
  is a stated residual rather than something the broker reaps:

  1. *A crash while a broker holds the disposition* (before its anchor transition, or
     with an OWED Will held in memory): the Will is lost as before, and its anchor stays.
  2. *A possibly-landed Will dropped by the retention cap or an orderly shutdown*: a
     create was sent for its `WillID` and never confirmed, so its anchor stays OWED
     rather than being discharged, because discharging would cancel what may be the only
     durable copy. A record that did land still reaches its terminal path and discharges
     the anchor; one that never landed leaves the anchor OWED for good.
  3. *A CONNECT refused before CONNACK whose anchor removal is still owed at an orderly
     shutdown*: the retained removal is dropped with a warning, and the anchor stays
     ARMED.

  Several such anchors accumulate across clients and within one lifecycle. A lifecycle
  holding 32 anchors refuses further delay-capable CONNECTs of that client (a CONNECT
  without such a Will is unaffected), and its authority and outstanding records are not
  reclaimed. That is cumulative retained state and admission pressure, stated as such.
- **An acceptance survives a CONNECT that never receives its CONNACK.** The acceptance
  batch, and with it the lowered `minAt`, commits before the bind and the CONNACK, and
  several exits between them refuse the connection. The lowered `minAt` stays and will
  suppress the prior Will even though the client never learned it was accepted, the
  same family the pre-existing pre-CONNACK disclosure covers. Abandoning the pending
  acceptance removes only the anchors that acceptance allocated, never the `minAt` it
  lowered.
- **`minAt < FireAt` compares two brokers' clocks, in both directions.** A skewed
  accepting broker can date an acceptance before a Will that in truth fell due first
  (suppressing a Will that was owed), or after one that in truth preceded it (firing a
  Will a reconnect was entitled to suppress). No mechanism here bounds skew; the
  comparison is between the accepting broker's acceptance time and the enqueuing broker's
  `FireAt`.
- **An acceptance still UNCOMMITTED when the decision is taken cannot suppress, even
  though it qualifies.** Eligibility is dated by wall clock while evidence arrives in
  durable commit order, and no reader can see an uncommitted write. Worked interleaving,
  needing neither a leader transition nor clock skew: a Will falls due at `FireAt`; a
  CONNECT takes its acceptance time before `FireAt` and begins its accept batch; the
  claimant claims the record, reads the anchor with `minAt` unset, licenses the publish
  and publishes; the accept batch commits afterwards and lowers `minAt`, and nothing will
  ever read it for this Will, because the persisted decision is deliberately never
  re-derived.

  The remainder is irreducible under three premises this design holds: eligibility is
  dated by the acceptance's own clock; a decision must be reached once the Will falls
  due; and an uncommitted write can be neither observed nor prevented from committing
  later. Two executions — one with no qualifying acceptance, one with a qualifying batch
  still uncommitted — are identical in every durable observation through the licensing
  CAS, so the claimant must decide the same way in both, and publishing is right in the
  first and wrong in the second. Closing it means changing a premise: dating eligibility
  by the acceptance's own durable confirmation instead (a specification change, not a
  synchronization fix, since a reconnect that genuinely occurred during the Will Delay
  would then be ineligible for having stored too slowly), blocking a due Will until all
  writers settle, or a cross-subject arbitration JetStream does not offer here. **No
  temporal bound is claimed.** An ambiguous acceptance write re-sends its ORIGINAL
  acceptance time, so settlement can outlive the first request by a wide margin; the
  statement is logical, not a latency budget.
- **Administrative loss withholds or loses a Will; it never fires an obsolete one.** The
  decision reads the Will's anchor through the authority, and the registry when the
  authority is gone ([issue #133](https://github.com/nberlee/mqtt-nats-broker/issues/133)).
  Pruning an authority whose lifecycle the registry still lists as active (or a registry
  shard that cannot be read) leaves the anchor unreadable, and every claim pass defers the
  Will: it is neither published nor cancelled, indefinitely. Removing an anchor from a
  surviving authority reads as discharged, and the Will is cancelled. Both apply to a Will
  not yet decided: one whose publish decision a claimant already persisted (and then
  crashed before publishing) is published by its recovery without reading the anchor
  again. A whole-bundle reset deletes `$MQTT_willq` with the rest, and every queued Will
  goes with it.
- **A slow store defers a Will, never wedges one.** The decision is one authority read;
  a read that cannot be answered defers the Will to lease expiry and a later claimant,
  never publishing or cancelling it. That is a store-availability condition rather than a
  protocol one, and under it the Will is deferred, never lost or spuriously published.
- **Early cancellation is eager, never authoritative.** The claim pass may suppress a
  not-yet-due Will as soon as its anchor shows a qualifying `minAt`, because that half of
  the
  predicate is monotone. The opposite verdict is not: "nothing qualifies" is never
  persisted and never licenses a publication before `FireAt`. The phase is budgeted and
  cursor-fair, so under heavy churn it can fall behind, which delays a suppression that
  the claimant would make anyway at `FireAt` — it cannot change the outcome.


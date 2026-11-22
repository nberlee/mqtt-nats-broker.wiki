### Outbound in-flight identifiers survive a restart and a failover

An unacknowledged outbound QoS 1/2 delivery is re-offered under its **original**
packet identifier after a broker restart, a failover, or a resume on a different
broker — not only on a same-process reconnect. [MQTT-4.4.0-1] requires exactly that,
for PUBLISH and PUBREL alike, and it now holds on every outbound path: plain
subscriptions, shared-subscription QoS 2, and drained filters.

The identity is durable. A started PUBLISH-phase delivery has an **in-flight
slot** in `$MQTT.inflight.` naming its packet identifier and source delivery, and
the PUBLISH is not transmitted until that record is confirmed. At PUBREC the same
slot is re-phased and remains the identifier's owner through terminal cleanup; the
correlated PUBREL record is durable phase evidence and payload, not a second owner.
On resume both are read back before any source interest exists, so the redelivery
reuses the identifier the client is holding and a fresh allocation cannot collide
with one. See "Outbound in-flight registers" in `docs/ARCHITECTURE.md`.

Residuals:

- **Retained-message deliveries are covered across a restart, and so is the identifier**
  ([issue #107](https://github.com/nberlee/mqtt-nats-broker/issues/107) 7c). An admitted
  retained QoS 1/2 delivery has a register, an exchange and a copy, so a restart restores
  it like an ordinary one — replayed from its verified bytes under its original identifier
  (DUP when possibly sent), its PUBREL from the canonical record — and the identifier is
  the ledger's, never re-minted while a QoS 2 client holds it. What
  [issue #93](https://github.com/nberlee/mqtt-nats-broker/issues/93) built for the
  in-memory phase covers only the STAGED allocation between the snapshot and the
  admission, which a crash loses together with the replay ("Retained delivery through the
  manifest" below).
- **A stored PUBREL is not transmitted under an identifier another exchange owns**
  ([issue #94](https://github.com/nberlee/mqtt-nats-broker/issues/94),
  [issue #95](https://github.com/nberlee/mqtt-nats-broker/issues/95)). One
  `$MQTT.inflight.` record — the owner slot — owns an exchange for its whole life, so the
  identifier has exactly one durable claimant; and no SLOT-BACKED PUBREL bytes go out
  without first ATOMICALLY ACQUIRING a non-revocable action on that slot. A live retained
  exchange is no exception: it has a register, and its PUBREL is acquired on it and
  written from its canonical record in `$MQTT.inflight.`. A record naming a different
  exchange is refused and, deliberately, **not acknowledged**: AckWait re-offers it, so a
  refusal can never lose a PUBREL the client is owed. A completed exchange leaves no
  `pendingPublish` entry and no `cpending` mapping, so it does not reserve an identifier
  and a Receive Maximum slot for the life of the session.

  **THE RESIDUAL: an abandoned action holds its identifier for an unbounded TIME.** An
  abandoned action is any acquired action whose holder can no longer confirm its durable
  drain.

  **[issue #100](https://github.com/nberlee/mqtt-nats-broker/issues/100) WIDENS THIS
  RESIDUAL from the PUBREL path to every outbound QoS 1/2 transmission.** A PUBLISH
  transmission acquires a durable action of its own: two brokers may legitimately serve
  one incarnation, so a process-memory hold would fence no peer. The exclusion is real,
  and so is its cost: **an ordinary QoS 1 delivery, or any QoS 1/2 retransmission, whose
  broker dies mid-send strands its identifier, its Receive Maximum capacity and the drain
  serving that source** until the holder confirms the drain, the generation is discarded,
  or an operator intervenes. The ends listed below are the same; only the population
  reaching them is larger.

  **A graceful shutdown joins every admitted PUBLISH send section**, and re-attempts every
  unresolved drain and terminal cleanup by its holder,
  while JetStream requests still work (see `docs/ARCHITECTURE.md`, "A graceful shutdown
  lets every holder finish its own drain"). What still strands one is a shutdown that
  cannot confirm the drain before the process ends — abrupt termination, a forced kill, or
  storage that stays unavailable through the final pass.

  **An acknowledged exchange whose terminal cleanup cannot be confirmed holds its
  IDENTIFIER, not its capacity.** The client has completed it, so Receive Maximum is freed
  at once; the identifier stays reserved until `publish -> publish_terminal -> delete` is
  confirmed, and while storage is unavailable that can be indefinitely. It is an
  availability cost on one identifier, never a release: nothing re-mints it while the slot
  still names the exchange. A terminal record recovery cannot delete costs the same one
  identifier, and nothing else, until its delete is confirmed. An acknowledgement parked
  on a section whose durable action never resolved holds the same identifier for the same
  reason, and its cleanup stays BOUND TO THE TOKEN rather than to a counter that may
  already be stale: whoever resolves that token — the reconciler, or the shutdown's final
  pass — binds it to the record in hand. Storage that never returns leaves both the token
  and the identifier held, which is the same availability cost stated above.

  Finite failures recover — a validation or opener failure aborts before the write,
  an ambiguous acquisition adopts its own draining successor, a recovered panic runs the
  armed abort, a finite CAS or drain failure retries, and a proven generation discard
  retires the holder. What does NOT recover is process termination, a permanently leaked
  goroutine or blocked socket write, and indefinitely unavailable storage.

  **A batched acquisition raises the population per crash.** A subscription's flush
  acquires every admitted delivery's PUBLISH action in one transition before it writes the
  first (`docs/ARCHITECTURE.md`, "A subscription's fresh deliveries are admitted in
  batches"), so a process terminated between that transition and the writes leaves up to
  16 acquired, unwritten sections per subscription holding their tokens, where the one-at-
  a-time send left at most one. Each is the state described above (token, action record and
  standing unsent marker, normally no persisted certificate) and ends the same ways; no
  recovery specific to it exists. A connection that closes instead (a certified close,
  graceful shutdown) ends every section, or its certificate clears them.

  **The single acquisition still decides a lost response by reading the register.** A
  retransmission's, a retained delivery's or a lone delivery's acquisition whose response
  is lost re-reads its register and adopts its own token when it finds it there; finding
  none, it gives the attempt up. A request that was still in flight then and lands after
  that read leaves a token no holder drains, with the cost and the ends stated above. The
  batched acquisition does not decide that way: it settles every submitted attempt by its
  receipt (the create-only abort makes never-landed permanent), and an attempt it cannot
  settle is carried by the custody dispatcher until it can, so the batch adds no such
  token. Converting the single route the same way is not done here.

  There is deliberately no lease, TTL or steal, and that is not conservatism: a broker can
  pause AFTER its own expiry check and resume into the same stale write, and an MQTT client
  cannot validate a fencing token, so the external effect is not fenceable downstream. An
  abandoned action therefore ends only through its own holder confirming the drain, a
  persisted closure certificate of the connection that acquired it
  ([issue #107](https://github.com/nberlee/mqtt-nats-broker/issues/107) 8c), an explicit
  whole-generation discard (clean start or session expiry), or destructive operator recovery
  under the existing whole-bundle reset boundary. Since 8c the residual is NARROWED to an
  ordinary action with no confirmed holder drain and no USABLE matching certificate: a crash
  before the certificate was persisted, a write that failed or was lost, a certificate that
  is unreadable or names another connection, or a clearance write the store cannot take. A
  slot-only (experimental affine) acquisition writes no action record, so no certificate can
  end it (chapter P).

  **The bound.** Per session it is the actions admitted under whatever limits were in force
  when each was acquired — ultimately the 65,535 per-session identifier space, and NOT the
  session's *current* effective capacity, because Receive Maximum is re-evaluated on every
  CONNECT and a session may acquire many actions under a high limit and reconnect
  advertising 1. **Across sessions there is no global bound**; the total is the sum over
  affected sessions. CONNECT and QoS 0 continue and other identifiers stay usable, but at
  Receive Maximum 1 a single reserved identifier stalls further QoS 1/2 delivery for that
  session — and a reconnect at Receive Maximum 1 may find several already reserved.

  **A REFUSAL NOW LEAVES A CONTINUATION, with one stated exception.** A stored PUBREL
  refused because a transmission is live on its slot — either half: the durable action
  token, or the local `pubIdent` naming a PUBLISH send section — registers a waiter that
  the transmission's own end NAKs, so the re-offer is immediate instead of an AckWait
  interval. A retained exchange's PUBREL is no stored record since 7c: an emission that
  could not acquire is re-attempted by the session's continuation worker.

  **Custody is restored at recovery.** Before source interest is restored, recovery
  contests every positively eligible publish or past-PUBREC slot and rewrites its custody
  to the current session acceptance. Admission requires that current claim before it can
  acquire an action. The positive set includes a retired `pubrel_ready` slot only when a
  present PUBREL record names its exact source, identifier and exchange nonce: that
  evidence means the client is still waiting for the step admission can acquire. A retired
  flag alone, a cancelled slot, an active action and a terminal slot receive no custody
  rewrite. A slot observed concurrently moving into an action or terminal state is
  withheld rather than overwritten.

  A stored PUBREL with no surviving authority remains a deliberate fail-closed residual:
  it is refused rather than acknowledged, so genuine residue may occupy `$MQTT_out` space
  until generation teardown or operator removal. **One schedule produces such residue on a
  live connection** (pre-existing; stated by
  [issue #118](https://github.com/nberlee/mqtt-nats-broker/issues/118), which
  did not create it). The PUBCOMP
  handler consumes the PUBCOMP's debt first and then releases the session lock for its
  affine and retired-source discharges before it settles through the entry. An accepted
  ending of the exchange's lineage landing in that window finds nothing owed, so it removes
  the entry rather than converting it to a released delivery; the handler then finds no
  entry and returns without acknowledging the stored PUBREL or terminalizing the slot. A
  surviving terminal slot's records are still disposed by terminal cleanup; with the slot
  already gone nothing reaps the record, which stays until generation teardown deletes the
  PUBREL consumer or an operator removes it.
  [issue #118](https://github.com/nberlee/mqtt-nats-broker/issues/118) adds a
  second route into the same
  outcome, no wider: a released delivery retired when a later attempt on the same
  identifier, refused after entering its write, gives back the last owed unit while that
  PUBCOMP is still mid-discharge. The identifier is correctly free in both, since the
  client answered every PUBREL it received. An absent slot alone cannot prove an
  exchange is over; terminal disposal therefore requires the terminal slot, a complete
  same-incarnation scan, matching owner/source/affine identity, and a final freshness
  reread before the slot is deleted. The source must also be provably non-reofferable
  regardless of whether its `Retired` mark landed: a past-PUBREC phase is sufficient for
  recovery to install source suppression and persist the missing mark while the source is
  live or unknown. A positively lost consumer is distinct from a completed source and
  never licenses PUBLISH-phase reaping, but after PUBCOMP both mean the source cannot be
  offered again. Terminal cleanup retains its phase evidence in every other case. PUBCOMP
  replaces its delivered in-memory entry with a nonce-bound terminal reservation under
  the same lock, so
  allocation cannot re-mint the identifier while those storage round trips run. An
  indeterminate cleanup keeps that reservation and retries through the shutdown-aware
  worker gate until the durable consequence is proven.

  **Related, and narrower.** Custody transfer is still withheld for a slot with a
  live action, so a takeover completes for the rest of the session while that one exchange
  stays non-actionable until the action drains; a holder that already acquired an action
  completes it across a later acceptance, so a successor may see one PUBREL written to the
  predecessor's closing socket for a real past-PUBREC exchange, with nothing durable
  landing under the superseded acceptance. The drain then clears the action fields but
  leaves the predecessor's Claim — and the successor REPAIRS that at admission rather
  than waiting for a reconnect: a stored PUBREL that passes every admission condition
  except custody moves custody to the proving incarnation, once per delivery, and the
  consumer's own re-offer is the retry. The transmission fence
  (`action CAS -> acceptance proof -> socket write`) narrows the acquisition-to-write
  window but does not close it, so the predecessor-socket PUBREL above remains possible.
  **Recovery is redelivery-driven, so completion has no fixed wall-clock bound**: a failed
  attempt leaves the record unacknowledged for a further AckWait, and repeated storage
  failure means repeated intervals.

  **A storage-progress dependency, stated because it is a real availability cost.** A
  finished past-PUBREC slot whose required terminal advance cannot be resolved now REFUSES
  the resume instead of accepting a connection whose identifier would stay charged with
  nothing left to retry it. While the store keeps failing that refusal repeats: the three
  attempts and the request timeout bound one attempt, not the number of refused CONNECTs.
  A permanently malformed record does not reach that path — the scan routes it to the
  opaque disposition instead.

  **A record stored AFTER the resume's PUBREL scan is still not seen by it
  ([issue #101](https://github.com/nberlee/mqtt-nats-broker/issues/101)).**
  Recovery now scans the PUBREL records after every batch of its initial register
  enumeration, so an absence can no longer predate the register it is used against. That
  closes the filed interleaving; it does not make the scan atomic, and a peer inside its own
  store-before-phase window can create a record after the scan has passed. The worked
  schedule:

  1. A PUBREC continuation for an identifier is admitted and pauses before its store.
  2. Another continuation stores and proves the canonical record, advances the slot to
     `pubrel_ready`, and completes the source.
  3. PUBCOMP processing hits the indeterminate-before-terminal cut above; its delivery ack
     removes the canonical record, leaving `pubrel_ready` with no record.
  4. The resuming broker loads that ready slot and takes its scan, correctly finding none.
  5. The paused continuation now stores a same-exchange DUPLICATE, after that scan.
  6. The resume infers the exchange finished and advances the slot to terminal; terminal
     disposal's own scan finds and deletes the duplicate.

  **Direction.** The resuming broker destroys a record a peer created for an exchange it had
  INFERRED finished — from an absence plus source completion, which is all it holds; it has
  no evidence of the client's PUBCOMP. Because this schedule does contain a real PUBCOMP it
  does not by itself demonstrate a further uncompleted-client loss. The late record is a
  duplicate, and what establishes that is NOT the peer's failed phase CAS — a live delivery
  can win the direct arrow to `pubrel_ready` before that CAS runs — but the
  pre-existing canonical tuple and phase history: the slot already named an earlier proven
  record and had already left `publish`.

  No scan ordering can close this. The window spans two streams and JetStream atomic
  batches are per stream. It belongs to
  [issue #100](https://github.com/nberlee/mqtt-nats-broker/issues/100), which
  owns exclusion across terminal cleanup
  and PUBREC advancement including the store-before-phase window.

  **Scope since the [issue #107](https://github.com/nberlee/mqtt-nats-broker/issues/107)
  PUBCOMP arm: affine slots only** (a shared delivery is QoS 1 and has no PUBCOMP at all).
  For an ORDINARY exchange step 3 no longer happens — PUBCOMP withholds the canonical
  PUBREL's acknowledgement until the completion is recorded on the exchange and the slot —
  and step 6 no longer happens either: recovery finishes an ordinary `pubrel_ready` slot
  only beside a durably Terminal exchange, never on an absence. The schedule above remains
  for the slot-only classes.

  **A past-PUBREC reservation with no record is reaped only on a resume that proves source
  completion
  ([issue #101](https://github.com/nberlee/mqtt-nats-broker/issues/101)).** A
  body a custody contest adopts as `pubrel_ready` takes no
  completion verdict from that pass, because the only evidence available predates its
  adoption; it is reserved as owed. The next resume observes it in its initial register load
  and may reap it — but the verdict requires `mqttInflightSourceComplete`, so a source that
  is LOST or UNKNOWN retains the reservation across every reconnect while it stays so, and
  nothing schedules the resume that would clear it. The cost is one held packet identifier
  and one Receive Maximum slot, not a lost message, and it is the conceding direction.

  **What is NOT repaired, and it predates this mechanism.** There is no general
  successor-side reconciliation of stranded LOCAL PUBREL reservations. If a peer completes
  an exchange and removes the slot and its canonical record before this broker completes
  its own local release path, this broker can retain the identifier and its Receive
  Maximum charge indefinitely — including an empty withheld reservation, and an entry
  whose acknowledgement subject was filled before a transmission that did not happen. A
  same-object reconnect does not guarantee release; rebuilding the session object from
  durable state removes purely local residue, and a whole-generation discard clears it. At
  Receive Maximum 1 one such reservation blocks further outbound QoS 1/2 delivery. It
  requires a completion overlapping a takeover or a recovery, has no trigger in
  single-broker steady state or on a clean takeover, and is not a cost of the inline
  custody repair — the same reservation is reachable without it. A malformed or
  marker-less PUBREL record is never interpreted and costs stream space rather than an
  identifier.
- **What IS enforced today, stated narrowly on purpose.** A stored PUBREL carries a
  mandatory `Nmqtt-Q2Owner` exchange identity, and a record whose identity is absent or
  malformed is **withheld** by the delivery callback — never transmitted and never
  acknowledged away, because acknowledging would destroy the only copy of evidence
  nothing can attribute. It reserves no identifier, so the cost is stream space until
  an operator or a generation teardown removes it. A drained exchange's PUBREL intent
  carries a mandatory owner nonce AND the packet identifier the client is waiting on,
  and a record found for that intent must match **both** exactly before the drain claim
  is finalized; a mismatch is treated as no record and the exchange's own is recreated.
  Every production write of an in-flight register is validated against one legal-shape
  matrix and **refused rather than written** if it does not conform.
- **An in-flight register's schema is CLOSED, and its shape is enforced on both sides of
  the boundary.** Every path that WRITES one is validated at the single write boundary and
  refused rather than written. Every path that READS one decodes through a single decoder
  that rejects **any unrecognised field**, any case variant of a known one and any
  duplicate member, and then applies the same matrix — so an illegal body, or one carrying
  a field this broker does not define, is **unreadable**, exactly as malformed JSON is,
  and may not authorize a mutation, a deletion or an identifier release. The rule is a
  property of the one decoder rather than a check repeated per site, so the destructive
  readers — drain identity release, the gated reap and generation teardown — are bound by
  it too. Recovery restores every valid state according to its phase: publish entries
  return to the publish maps, ready/sending states reserve the PUBREL exchange or its
  action, and terminal states finish only through the terminal disposal gate. An invalid
  or absent state is quarantined and cannot authorize a mutation, deletion or release. An
  absent state is not tolerated as an older writer's shape: the compatibility boundary
  forbids that, a developer stream carrying older records resets, and the seven broker-owned
  streams are one recreation unit
  ([issue #70](https://github.com/nberlee/mqtt-nats-broker/issues/70)).
- **A marker-less drain intent does NOT refuse the session record, contrary to the plan.**
  A past-PUBREC intent that nothing can attribute — no usable exchange identity, or no
  packet identifier — is restored and marked **non-finalizable** — the same treatment a
  duplicate register gets, because which record the client holds is unknowable — so
  nothing finalizes on evidence it cannot attribute. The documented whole-record read-only
  refusal is **not built**: it needs an error propagated through normal restore, expiry,
  teardown and fork-repair. The broker does not write such a record — the intent's
  identity is validated before it is saved — so this is a tolerance for records from
  elsewhere, not a supported shape. The PHASE is read from the `PubRel` flag alone, so a
  past-PUBREC but unattributable intent is never restored as an ordinary claimed source
  whose payload could be redelivered to a client that had already answered it. Whether an
  intent can be acted on is a separate question, and its answer is the quarantine; the
  drain's durable also joins the resume SKIP set, so no source interest is restored for
  it. A **SUBSCRIBE** that names such a drain is refused with a failure code, **fork
  repair refuses the whole filter change**, and each refusal covers **every sid the filter
  owns**: a wildcard's level-up companion is quarantined independently of its main sid, so
  the filter is refused as a whole rather than one sid at a time. The client can restore
  the filter only by removing the record.
- **Adopting a drain does not erase an unfinished past-PUBREC intent
  ([issue #96](https://github.com/nberlee/mqtt-nats-broker/issues/96)).** **Every**
  past-PUBREC intent holds its sid against a re-SUBSCRIBE over the draining filter and
  against fork repair's destructive rows, not just the unattributable subset, so the
  unacknowledged source cannot redeliver as a fresh PUBLISH duplicating an exchange the
  client had already answered. The refusal is protocol-visible: the client sees
  `SUBACK 0x80` for that filter. The hold is released when the drain is RETIRED —
  deliberately not "when the PUBREL completes", which would be wrong for a finalized
  intent held beside another outstanding claim. The costs are stated in the drain-section
  residuals above. Delivery readiness on adoption is covered by the live-SUBSCRIBE
  reclaim, and the disposal route to the same duplicate by retirement's delivery barrier
  and classified delete. What remains open is not a route to a duplicate PUBLISH but the
  three disposal residuals stated above.
- **A retained QoS 2 exchange's PUBREL survives a restart and is TRANSMITTED** from its
  canonical record, acquired on the exchange's own register
  ([issue #107](https://github.com/nberlee/mqtt-nats-broker/issues/107) 7c). A `$MQTT_out`
  PUBREL that no slot-backed exchange owns is refused.
- **Promptness, not continuity, still depends on the reconnect being same-process.**
  The identifier is restored either way, but the immediate NAK-driven redelivery needs
  a live per-attempt JetStream ack subject, which a recovered entry does not have — so
  after a restart the redelivery waits out `AckWait`.
- **An unaccountable identifier space withholds new QoS 1/2 deliveries rather than
  refusing the session.** If the durable identifier space cannot be fully accounted for
  on resume — the walk failed, a register's body is corrupt, two registers name one
  delivery on different identifiers, or a register's affine QoS 2 pair is not PROVEN by
  its
  own source (contradicted by it, or unprovable because the source could not be read or
  its
  consumer is gone) — the session stops allocating identifiers until a
  later resume reads it cleanly: QoS 0 keeps flowing and reserved exchanges complete,
  but new QoS 1/2 deliveries are withheld and redelivered by AckWait. This is a
  deliberate choice over denying the CONNECT, and over letting a redelivery proceed
  under an identifier that cannot be proven to be the one the client holds. A session
  discard lifts it, since the identifier space it protected is retired with the
  incarnation.
  **The same withholding can begin mid-connection**, from a live session's own
  admission, on either of two marker reads. Right after an allocation's register and
  unsent marker land, the marker is read back and anything but this exchange's marker —
  absent, another exchange's, or unresolved — withholds it. Beside a same-delivery
  occupant the allocation would replace, the occupant's marker read as neither the
  occupant's nor authoritatively absent withholds it (an authoritatively absent marker
  there instead permits a register-only replacement). Either way the identifier is
  reserved marker-opaque — nothing is sent or settled under it — and the identifier space
  is marked incomplete, so no new identifier is allocated for the session at all, retained
  deliveries included. An indeterminate read can be an ordinary transient failure, not
  only a misreporting store, so this is a stated availability cost rather than a
  data-layer exclusion. It clears only when a later resume completes its reconstruction
  with no unaccountable record and no incomplete apply — which resolves the marker's
  disposition and need not find both records present — or at a session discard; there is
  no live-session release.
- **A copy whose header names a different assignment than its own subject is refused
  forever, not collected.** Both parts of that pairing are well formed, so nothing can say
  which of the two assignments the message belongs to — and this broker writes no such
  copy, so per the compatibility boundary it is refused rather than interpreted. The copy
  therefore stays on `$MQTT_out`, re-offered on the refusal backoff below, holding one
  `MaxAckPending` slot of the session's affine consumer until the consumer is deleted with
  its generation. Deleting it is the alternative and is worse: the assignment whose copy
  subject it is may be live, and acknowledging the copy away would lose that message and
  leave its claim stranded without `AffineDone`.
- **A copy the broker cannot act on yet is re-offered on a backoff, so a refusal costs
  latency rather than throughput.** Every refusal on the session-affine QoS 2 delivery
  path
  hands the copy back with a NAK carrying a delay that doubles from 100 ms to a 30-second
  cap, derived from JetStream's own delivery count for that message. The first retry is
  therefore prompt, which is what the ordinary case needs (a copy is stored before its
  claim records the phase, so a delivery can legitimately outrun that advance), and a
  refusal that persists — an unreadable or absent claim record, an unavailable backend —
  settles at the cap instead of spinning. The cost is bounded added latency on a claim
  that
  becomes actionable late: up to one cap interval per exchange, once the backoff has
  grown.
- **A source acknowledgement that cannot be confirmed costs one discarded
  redelivery.** On the QoS 2 PUBREC path the source ack is confirmed; if that
  confirmation fails the source is *retired* — left unacknowledged on purpose, so
  JetStream re-offers it once more, and that attempt is acknowledged and discarded rather
  than delivered. The client never sees the payload twice: not before its PUBCOMP, not
  after it, and not after a broker restart, because the retirement is recorded on the
  in-flight register as well as in memory. If that record cannot be written, the
  exchange's PUBREL is **not** acknowledged away — while it survives, recovery reads it as
  proof the exchange is past PUBREC and writes the mark itself — so the protection does
  not degrade to best-effort; the cost is a legitimate PUBREL redelivery until the mark
  lands. The retirement is released when the source's acknowledgement is confirmed, so it
  is bounded by failures rather than by traffic.
- **A delivery lost out of band keeps its identifier reserved.** If the consumer
  behind a started delivery is destroyed externally, the delivery was lost rather than
  completed and the client may still hold its identifier, so the identifier is not
  reclaimed for the life of the session. The same applies to a register whose body
  cannot be read: its subject still names the identifier, so that identifier is
  reserved and the record kept. Either way it costs one reserved identifier and one
  Receive Maximum slot — the safe direction, since reusing it would put a second
  message on an identifier the client still has in use.
- **A PUBREL the client never receives holds its identifier for the rest of the
  connection.** A PUBREL transmission reserves its packet identifier until the client's
  PUBCOMP is processed, which is what [MQTT-2.3.1-4] makes the release event and what
  keeps a delayed PUBCOMP from binding to a re-minted exchange. If the enqueue is
  suppressed instead of written — the only case is a packet exceeding the client's MQTT
  5.0 Maximum Packet Size, which a connected client's own success CONNACK makes
  unreachable in practice — no PUBCOMP will ever arrive and the debt is never answered.
  **The cost:** one packet identifier and one Receive Maximum slot, held until that
  connection ends. The debt stops reserving anything the moment the connection is no
  longer the session's, so it does not survive into the next one, and no manual
  intervention clears it. This is the fail-closed direction: the alternative is releasing
  an identifier the client may still hold.
- **Shared-register takeover arbitration excludes unreadable records.** A resumed
  session CAS-claims every readable live or retired shared register before installing
  it, and every nonce-keyed rewrite honors that object claim, so a stale close cannot
  delete a register the new owner has recovered. An unreadable register cannot be
  rewritten while preserving its allocation identity, however, so it remains
  unarbitrated and a stale writer can still know its sequence. This is bounded to the
  existing corrupt-record state: recovery reserves the identifier, withholds new
  allocation and reports the condition loudly rather than reusing an identity it cannot
  prove free.
- **A crash can lose one surviving disconnect's shared purge.** When a session survives
  its disconnect, the purge frees its pending shared-group deliveries in memory and then
  removes their registers. That pair is not atomic: a crash in between leaves the
  registers intact with no durable verdict, and the next resume can restore those pending
  entries as ordinary live state wherever their sources are still live or unprovable (a
  provably complete source is dropped). Only a tombstone or a persisted nonce verdict
  makes recovery drop a register outright, and since
  [issue #90](https://github.com/nberlee/mqtt-nats-broker/issues/90) only while
  the allocation's
  unsent marker stands and no output token is outstanding on the register, so what is
  lost is that close's purge and what returns is the pre-purge state — the identifiers
  and Receive Maximum slots it had freed. Bounded to one crash per close and
  self-limiting: the next surviving close purges again. The same window applies to every
  close, not only the record-restored sessions the purge newly reaches — the DEFERRED
  close included, where the linearization points are the cancellation tombstones
  (written first), the exact deletes, and the one classified record save: a crash
  part-way through the rungs leaves some allocations durably tombstoned and others live
  with no verdict, and a crash after the rungs loses a fallback verdict whose nonce
  existed only in memory.
- **A deferred close whose record write DEFINITELY fails loses restart-survival of the
  deadline — unless a later rejection probe lands.** The in-memory purge stands, the timer
  is armed, and the verdicts stay staged for the next convergence point, but nothing
  durable records the disconnect time — so a restart before any later write reads the
  record as connected and the session waits for a reconnect instead of expiring. The same
  posture as the ordinary close's failed disconnect save. **Narrowed** by the
  record-rejection settlement below: when that failure was a definite CAS rejection, the
  probe re-saves current memory, so a LANDED probe makes the deadline durable after all.
  A contended or unreadable one does not, and neither does a failure that was not a CAS
  rejection.
- **A close parked by an uncertain record write is memory-only until it is applied.** The
  parked action carries the ORIGINAL disconnect time and the Will, both captured while the
  client still existed, and neither is reconstructible: a crash before the discharge loses
  the earned deadline and the Will outright, with the record still describing a connected
  session. For a finite session the origin broker's periodic expiry sweep may later stamp
  a disconnect time of its own — a LATER deadline than the client earned — and a clustered
  non-origin broker does not; a never-expiring session is not swept at all. The pending
  shared state is restored by the next resume and purged by a future surviving close.
- **A crash after the deferred save has landed but before the Will is published can lose
  the Will.** The deadline is durable at that point — including when the save landed
  ambiguously and a readback later proved it — but the Will existed only in the action the
  discharge consumed. Pre-existing: making a parked Will durable earlier is Will-outbox
  scope, not purge scope.
- **A refused discard's obligation is memory-only, so a crash in that window drops it.**
  On a broker running this code, no discard runs on an unclassified
  sequence: `clear` refuses unconditionally, at entry and again with the record fence
  held. FIVE of the seven call sites are REFUSAL-AWARE, each acting on the sentinel
  rather than destroying, and what each then does differs: the deferred discharge re-parks
  its consumed action (pre-existing); CONNECT's clean start rejects without evicting; the
  clean close and session expiry park the discard and restore residency only when the
  shared helper ACCEPTS, failing closed to the historical evict-and-log when it declines;
  and the pending-discard finisher, which completes a discard a drain ceiling parked,
  parks it through the same helper on a session that is still resident, logging at
  error level and evicting nothing when the helper declines.
  The two remaining callers
  that clear a transient object built from a record they just read have an unreachability
  proof rather than a recovery, plus the same fail-closed refusal if that proof were ever
  wrong; and the parking helper itself DECLINES for an already-parked action that is not
  the discard-only shape (below). What remains is that the parked discard exists only in
  session memory, so there are exactly THREE ways to lose it, and every statement below is
  conditional on all three: a crash before the discharge; a remote persist, whose
  classifying eviction worker evicts the re-added object — correctly, since a record this
  broker may no longer write is not its to delete. **Since
  [issue #86](https://github.com/nberlee/mqtt-nats-broker/issues/86) the
  obligation no longer
  goes with it**: that eviction EXTRACTS the parked action and discharges its Will against
  the original deadline, so what this path loses is the discard obligation, not the Will.
  (The eviction is asynchronous, defers to a held ownership gate or record fence, and can
  be refused outright, which changes when the obligation is lost, not whether.) And the
  helper DECLINING, which needs neither of the other two and whose reachability is
  unknown. Absent all three, the next successful local classification retries the discard
  and completes it. A remote persist has two orderings and neither is a guarantee:
  arriving after the re-add it evicts, and arriving in the window between the caller's
  `removeSession` and the re-add it takes the no-local-session branch and starts a
  reconciliation worker that then finds the object resident and deliberately does nothing
  — so convergence there is eventual, through the uncertainty classification calling the
  object foreign, not immediate.
  - For a v5 DISCONNECT that overrode a non-zero Session Expiry Interval to 0, the
    override is persisted as `Clean = true` with `ExpiryInterval = 0` **before** the
    discard is attempted
    ([issue #45](https://github.com/nberlee/mqtt-nats-broker/issues/45)), so a refused
    discard leaves a record a reconnect declines to resume. What remains on these paths is
    the leak — the record, its consumers and the generation's registers survive with no
    resident object — and not a session that reports Session Present true after the
    DISCONNECT ended it (Spec5 [3.1.2.11]). **That is claimed only for a backstop that was
    successfully persisted.** A definite failure of the lifetime write leaves the
    pre-override terms durable and the Session Present deviation stands for that
    intersection; the close reports it at warning level. And for a FINITE override the
    record instead carries the elapsed lifetime with its disconnect stamp, which both
    resume checks read as overdue — a different route to the same refusal, and the reason
    the stamp is written alongside the pair rather than left to the discard. The reconnect
    race ([issue #44](https://github.com/nberlee/mqtt-nats-broker/issues/44)) reaches the
    same write from the other side: a takeover that holds the gate while the DISCONNECT's
    connection is still bound performs it on the close's behalf before deciding (see "A
    reconnect racing its own DISCONNECT" below), so the definite-write-failure
    intersection above is reachable from that caller too, with the same warning.
  - A crash in the CLEAN close's window leaves an expiry-0, `Clean = true` record with its
    consumers: nothing reaps it autonomously (the retry pass needs residency, the expiry
    sweep skips `ExpiryInterval == 0`, and the consumer sweep reads the record's consumers
    as referenced), so only a later CONNECT on the same client ID discards it.
  - **The same crash can lose that close's WILL, because the recovery runs BEFORE the Will
    is published.** The refusal deliberately keeps the Will out of the parked action, so
    the close publishes it by falling through to `mqttHandleWill`, after the recovery has
    parked the obligation and restored residency. The split is kept because an owed-now
    Will must not wait on a teardown the recovery may never complete; since
    [issue #86](https://github.com/nberlee/mqtt-nats-broker/issues/86) every
    RECORD-DERIVED disposal discharges a parked action's Will, so only the LICENSED
    takeover drops one, and there by design. A crash in between loses the Will
    permanently: no durable intent exists for an owed-now Will. The window is PRE-EXISTING
    — a failed `clear()` that only logged reached the same `mqttHandleWill` just as late —
    and the recovery keeps that ORDERING, doing a parking call under `sess.mu` and a
    residency insert under the manager lock where the log was. Whether the window is net
    wider is not established here and is not claimed. Closing it properly needs a durable,
    cluster-visible Will intent, which is Will-outbox scope. Recorded as a candidate
    follow-up rather than claimed safe.
  - A crash in the EXPIRY window can leave a finite record still saying
    `DisconnectedAt = 0` when the original disconnect save had failed, since that save is
    best-effort and the timer is armed regardless. An origin or standalone sweep may then
    stamp a new, LATER disconnect time, and a clustered non-origin broker deliberately
    will
    not — so if the origin never returns, the record can read as connected indefinitely.
    Pre-existing (the failed-disconnect-save residual), reachable through this window too.
  - A CONNECT refused this way asks the client to retry, and a crash after that rejection
    still loses the memory-only continuations the rejection preserved. Strictly smaller
    than
    the eviction it replaces, which lost them immediately.
- **For a session whose ambiguity never resolves, the recovery holds the object and the
  record instead of reaping them.** The expiry sweep's fallback — stamp a disconnect time
  and expire — is suppressed for a resident session, and that trade is deliberate: the
  fallback reaps by WRITING a new deadline onto a record nobody has classified, which can
  turn an ambiguous write that landed into a different record the resolver then calls
  foreign, dropping the local obligation during foreign disposal. A resident object means
  a broker is actively retrying, which is the class `reconcileResidentRecordState` already
  holds every other unresolvable session in. The cost, in full: growth is unbounded
  across client IDs (the residency maps have no quota) and each retained object holds
  its subscriptions, consumers, drains, pending deliveries, retained continuations and
  its parked action; both
  the object and the record keep the referenced consumers out of the orphan sweep's reach;
  and `reconcileResidentRecordState` performs a synchronous readback per unresolved
  candidate
  with no budget, ahead of the expiry, orphan-consumer and orphan-QoS2 sweeps on the same
  goroutine, so N unresolved sessions delay those three by roughly N × the JetStream API
  timeout and make shutdown latency linear in the same walk. For a record carrying
  `DisconnectedAt > 0` the recovery is additionally RE-ENTERED about once per sweep interval
  — the sweep's residency guard covers only its `DisconnectedAt == 0` branch — costing one
  record load, a timer, a gate acquisition and one warning line per stuck session per
  interval. A pass budget for that walk is a candidate follow-up, not part of this change.
- **The protection is PER SESSION, not per account.** It adds no stream, subject, record
  field or cross-broker message: the parked obligation is memory-only, so there is
  nothing another broker can adopt and a takeover simply evicts it. The invariant
  therefore holds for a session while the broker that owns it holds it — which is the
  whole account, because every broker runs this tree (see the Compatibility boundary).
  Stated as scope, not as a rollout condition.
- **A parked action that is not the discard-only shape has unknown reachability, and keeps
  the historical evict-and-log outcome.** The shared recovery helper accepts an existing
  obligation only when it already ends at disconnect AND carries no Will. Anything else —
  a surviving lifetime, or an expiry-0 action owing a Will — declines: the action carries
  no owner identity, so nothing there can prove whose deadline or whose Will a retarget would
  overwrite. Whether those shapes can reach a discard caller at all is not established, and
  the design deliberately does not depend on the answer.
- **Recovery's opaque and duplicate-source reservations are never purged.** A register
  whose body cannot be read, and the loser of a duplicate claim on one source, are held
  as identifier reservations that carry no durable name — so no durable-keyed purge can
  reach them, and a surviving disconnect leaves them reserved. Fail-closed by design:
  the identifier stays out of use rather than being handed to a second message, at the
  cost of one reserved identifier and one Receive Maximum slot each.
- **Scope.** As with the affine protocol: identifier continuity is enforced by the
  brokers that read and sweep `$MQTT.inflight.`, which is every broker serving the
  account — they all run this tree (see the Compatibility boundary). A broker that did
  not read the stream would re-offer a started delivery under a fresh identifier and
  its orphan sweep would leave the registers behind, and there is no runtime capability
  gate that would stop it.


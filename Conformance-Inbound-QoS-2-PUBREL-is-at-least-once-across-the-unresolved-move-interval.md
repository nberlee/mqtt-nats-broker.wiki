### Inbound QoS 2 PUBREL is at-least-once across the unresolved move interval

The QoS 2 hold record on `$MQTT_qos2in` is a two-state machine
(`internal/mqtt/qos2_move.go`): a create-only CAS writes `held`, PUBREL delivers the
message onward **first**, and only then does a CAS at the held record's exact sequence
replace it with a terminal `delivered` tombstone. A later PUBREL that finds the tombstone
answers `0x00` without re-delivering.

The guarantee, stated exactly:

> No silent loss on any PUBREL path **of a session whose ownership does not move under
> it**. Once the terminal state commits, suppression
> of re-delivery is indefinite and independent of the deduplication window, the
> broker's lifetime, and the nats-server's. Across the *unresolved* interval
> between the onward store and that commit, the durable (QoS 1/2 subscriber) path
> is exactly-once only while deduplication survives; otherwise it is
> at-least-once. The live core-NATS fan-out is at-least-once in that same interval
> and cannot be made otherwise.

**What a teardown of an incarnation a peer is still serving can and cannot do.**
*Derived from
[issue #66](https://github.com/nberlee/mqtt-nats-broker/issues/66) (recorded in the
[issue #131](https://github.com/nberlee/mqtt-nats-broker/issues/131) dossier), which is
authoritative for the
mechanisms and their arms; what follows states only what a reader of the guarantee needs.*
It can no longer destroy an acknowledged PUBLISH that no removal was entitled to reach. Every
hold removal carries the highest sequence its remover could prove it was entitled to destroy,
and the `discarded` marker records as its fence the cutoff its writer was entitled to purge
through — an entitlement, not evidence the hold is gone, since the marker is written before
the purge — so a LATER exchange
on the same packet identifier proves the marker is not about it, reaps it and proceeds instead
of being answered `0x92` with its hold released.

**Which cutoff each PURGING arm uses is NOT uniform, and neither is what licenses a
destruction on each.** There are four arms in the analysis and three of them purge: the
arm that waits out a release destroys nothing at all, and re-competes instead. This
document states neither the mapping nor the criterion;
[issue #66](https://github.com/nberlee/mqtt-nats-broker/issues/66) carries the
authoritative mapping and the per-arm criterion; read it there. The one consequence a
reader of this guarantee needs, and the only one stated here: **"accepted after some
teardown enumerated" is not by itself a safety property.**

Neither remedy makes the claim exchange-exclusive; it is not, and must not be described that
way.

Four residuals follow from that, and they are three different kinds. **Two are ordinary
in-contract leaks** (the first and second below). **One is loss but requires record
corruption**, so it is outside this finding's condition. **One is not reachable in contract
at all** and is a fail-closed disposition rather than a hazard. None is conditioned on a
rollout:

- **A spared hold above the cutoff.** `STREAM.INFO`'s `State` and `State.Subjects` are two
  separate store reads, so a hold can appear in the enumerated map while its record sits
  above the returned last sequence. It survives the teardown and is left to the orphan
  sweep. Leak, not loss. Note what the pair does not license: the subject map carries
  per-subject counts, not sequences, and is sampled after `State`, so it is not evidence that
  the subjects returned sit below the watermark. The watermark's only use is to bound a
  destructive purge.
- **A stranded post-enumeration tombstone.** An exchange completing between the
  enumeration and the purge leaves its terminal tombstone above the cutoff, so the bounded
  purge spares it. Leak; the orphan sweep's unclaimed-hold arm reaps it, and a next PUBLISH
  on that identifier takes the existing reap-and-retry path.
- **A corrupt but readable fence** can over-purge up to its own value on the arm that
  adopts a pre-existing marker. This one *is* loss, and it requires record corruption,
  which is outside the condition above; nothing here bounds a corrupt readable fence. The
  `MaxUint64` refusal only stops it degenerating into an unbounded purge.
- **A refused watermark leaves a partially torn-down session.** If a walk cannot obtain a
  usable cutoff it fails the clear rather than reporting the session destroyed, which
  leaves the record marked and refuses that client ID's next CONNECT until an adoption
  succeeds. Fail-closed and self-healing, and **not reachable in contract** — the last
  sequence never rewinds under a delete, a replacement, a filtered purge, a compact at or
  below the tail, or expiry — so it is a disposition rather than an operational hazard.

Every sequence identity above, the fence included, is scoped to **one stream
incarnation**; recreating `$MQTT_qos2in` by itself is no longer a SUPPORTED operation —
the seven broker-owned streams are one recreation unit, and an account holding a proper
subset is REFUSED at the next manager initialization — so the supported operation is an
all-brokers-stopped reset of the whole bundle (`docs/ARCHITECTURE.md`, "The seven streams
are one recreation unit"). Refused is not prevented: nothing stops an administrative
deletion, a manual recreation, a partial restore, or a config mutation behind an already
initialized manager. The refusal is what a broker does when it next starts. Two
neighbouring consequences of the same condition (a delivery after discard, and the orphan
sweep condemning a live remote generation whose record is absent) are answered by
**[issue #40](https://github.com/nberlee/mqtt-nats-broker/issues/40)**: its release
classifier refuses the delivery for the first, and its retirement proof gate retains
rather than condemns for the second. A spared hold stays serviceable by that peer, which
is precisely the population the classifier answers.

This is **not** "exactly-once across a nats-server restart", and should not be
described that way.

The deviations that remain:

- **At-least-once live fan-out.** A failure between the core-NATS fan-out and the
  terminal commit re-runs the fan-out on the PUBREL retry, so QoS 0 MQTT
  subscribers, plain NATS subscribers and the retained store may see the message
  twice. "I fanned out" cannot be committed atomically with the fan-out; the
  window is one JetStream round trip wide and cannot be closed.
- **Best-effort suppression of the duplicate stored copy in that same window.**
  Each PUBREL attempt of one generation stores with the same `Nats-Msg-Id`
  (derived from the record's immutable `Nmqtt-Q2Gen`), so JetStream deduplicates
  the retry. That window is authoritative across a broker restart and a
  stream-leader failover, but not across a nats-server process restart in which
  the first copy had already been consumed and acked — `$MQTT_msgs` is
  interest-retention, so the deduplication rebuild cannot see it. QoS 1/2
  subscribers may then receive the message twice.
- **A delivered exchange whose tombstone was already reaped answers a later PUBREL
  `0x92`** rather than `0x00`. Absence is indistinguishable from never-existed,
  and Spec5 sanctions `0x92` during recovery.
- **A release that has already won its claim may still fan out after the discard
  completed.** A PUBREL takes a durable **release claim** before delivering anything
  (`internal/mqtt/qos2_release_claim.go`): a create-only CAS on a sibling of the hold
  subject, which a session discard competes for and which exactly one of them can win
  **while a record occupies that subject**. So a discard that observes no claim is not
  followed by a delivery **of the exchange it enumerated**, and the finalizer can no
  longer read a purge's absence as proof the exchange completed. Two limits on that
  sentence: the enumeration is a one-shot snapshot, so a hold on a subject it never saw is
  never competed for, and
  [issue #40](https://github.com/nberlee/mqtt-nats-broker/issues/40)'s retirement
  classifier refuses exactly that population (the teardown claim makes the generation
  noncurrent before any deletion, so it is observable there); and the claim subject is
  reused by
  successive exchanges, so exclusivity is per-occupancy rather than per identifier for all
  time. What makes that second limit harmless is not the claim but the fence a `discarded`
  marker records, which lets a later exchange prove the marker is not about it
  ([issue #66](https://github.com/nberlee/mqtt-nats-broker/issues/66)). What the claim
  does not order is the wire: a releaser that claimed before the discard observed the
  register is committed, and its live core-NATS fan-out may reach subscribers after the
  discard released the session record and its CONNACK reported Session Present false. The
  delivery *decision* is ordered against the discard; the delivery is not. A discard that
  observes a claim waits briefly for the exchange to terminate, and on the same broker an
  in-process fence closes the window outright — but a broker that dies mid-release cannot
  be waited out.
- **A discarded session leaves one small claim record per inbound QoS 2 exchange
  that was in flight.** The `discarded` marker is the only durable proof that a
  late releaser must lose, so nothing may reap it at teardown time — "no releaser
  is still in flight" is not provable. It is small (roughly 150 bytes, on a subject
  scoped to the retiring incarnation), and its reach is **not confined to the exchange it
  was written for**: a peer still serving that incarnation can accept a LATER exchange on
  the same packet identifier and read the same marker. What bounds that reach is the
  **fence** the marker carries — the highest sequence its writer was entitled to destroy —
  so an exchange whose hold sits above it reaps the marker at its exact sequence and
  proceeds, rather than being answered `0x92`
  ([issue #66](https://github.com/nberlee/mqtt-nats-broker/issues/66) mechanism
  2). It is retired by the
  periodic orphan sweep
  once it has been **continuously observed as an orphan**, unchanged, for a
  deliberately long grace (one hour, against five minutes for construction-window
  state) and only **after** the hold record it fences has been destroyed and
  confirmed gone. The grace is a stable-observation span on the sweeping broker's
  monotonic clock, not an age: no two JetStream timestamps are from one clock, so
  none is ever subtracted. This is explicit
  reconciliation, not stream expiry: `$MQTT_qos2in` continues to reject any
  `MaxAge > 0`, because age eviction cannot honour that ordering. A session with no
  exchanges in flight leaves nothing.
- **After an aged `discarded` marker is retired, a releaser that preloaded the hold
  answers `0x00` where it would previously have answered `0x92`.** With the marker
  intact such a releaser observes it and reports the identifier as gone; once the
  sweep has destroyed the hold and removed the marker, it wins a fresh claim,
  re-reads the hold as absent, and reports success. For the exchange the marker was
  written for, nothing is delivered and nothing is lost either way — only the reason
  code is more optimistic than the marker-backed one. A LATER exchange is not reachable
  this way: the sweep's purge is bounded to the exact record it observed and re-confirmed,
  so a hold accepted after that observation is spared rather than destroyed, and its own
  PUBREL reaps the marker because its hold sits above the fence. See [issue #66](https://github.com/nberlee/mqtt-nats-broker/issues/66).
- **A `releasing` claim whose broker died is retired the same way**, hold first.
  This does not prove a paused process can never resume; it preserves the ordering
  that already governs one. A releaser that has not passed its authoritative
  re-read delivers nothing, and one already beyond it is inside the post-claim
  delivery-ordering residual above. Age cleanup is not exactly-once coordination.
- **A superseded PUBREL is answered `0x92` after its message was in fact
  delivered.** When a later exchange has taken the same
  `(client, packet identifier)` subject — a client may reuse an identifier as soon as
  its exchange completes, and the subject is generation-scoped so this is never a
  different incarnation — the finalizer abandons without mutating
  anything and reports the identifier as gone. No loss, and the later
  exchange's payload is untouched.

What is handled rather than deviating: a hold lookup that fails for any reason
other than "not found", an unresolved release claim or an unresolved proof of the
hold record, a failed onward store, and an unconfirmed terminal commit all
suppress the PUBCOMP and close the connection instead of reporting a result, so
the client retries against intact session state. A record that cannot be
identified or cannot be parsed, one whose Message Expiry Interval elapsed while it
was held, and one whose release a discard won, are each **released with a
confirmed delete before** the client is answered — an unconfirmed cleanup
withholds the PUBCOMP, because a PUBCOMP frees the packet identifier and the
client's next PUBLISH on it would otherwise be matched against the surviving
record.

A releaser that stalls while a peer completes the same exchange delivers nothing:
after taking its claim it re-reads the hold record and requires both the sequence
and the generation it originally loaded, so an exchange already committed and
reaped is answered `0x00` from the peer's work rather than fanned out a second
time. That check is generation-qualified in every accepting case, including the
tombstone — a later exchange's tombstone on the same packet identifier is
**not** proof that this one completed.

Operational note: `$MQTT_qos2in` requires `DiscardOld` and `MaxMsgsPer: 1` (plus
the write, CAS, subject, acknowledgement, retention, deletion and purge semantics
the protocol depends on). A non-conforming stream fails broker startup with
recreate guidance rather than being mutated in place. Upgrading a pre-existing
development store therefore means stopping **all** brokers for the account and
resetting the whole seven-stream bundle — recreating this stream alone is REFUSED at
the next startup, since the broker-owned streams are one recreation unit; it is not a
rolling upgrade.


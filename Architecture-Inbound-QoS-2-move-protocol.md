## Inbound QoS 2 move protocol

An inbound QoS 2 PUBLISH is **held** on `$MQTT_qos2in` under
`$MQTT.qos2.in.<client-id-hash>.<generation>.<packet-identifier>` and **moved**
onto `$MQTT_msgs` when the client sends PUBREL. The move is recoverable rather
than destructive: the message is delivered onward **first**, and only then is the
hold record replaced. Implementation and the design invariants it obeys are in
`internal/mqtt/qos2_move.go`.

One subject carries two record states, and it is reused by every exchange that uses
the same packet identifier within one incarnation — a client is free to reuse an
identifier as soon as its exchange completes:

| state | shape | written by |
|---|---|---|
| `held` | the encoded PUBLISH plus `Nmqtt-Q2Gen: <22-char NUID>` | a **create-only** CAS (expected last subject sequence 0) |
| `delivered` | empty body, the same `Nmqtt-Q2Gen` plus `Nmqtt-Q2Done: 1` | a CAS at the held record's **exact** sequence |

`Nmqtt-Q2Gen` is the exchange's immutable identity, stamped once at PUBLISH time
and never rewritten. Because subjects are reused, a stream sequence is **not** an
identity: the finalizer compares generations and abandons without mutating anything
when it finds a foreign one, so it can never replace a **later exchange's**
undelivered payload with its own tombstone. The same comparison is what makes the
release claim's post-claim re-read safe (below). A record whose generation is
missing, malformed, or declared more than once is classified `corrupt` — never
`held` — and is disposed of rather than mistaken for a duplicate.

The subject also carries the **session incarnation generation**, so it is never
reused across incarnations and a discard names each hold subject exactly. The two
generations answer different questions and both are needed: the incarnation scopes
the subject, the exchange identity scopes the record on it.

The terminal tombstone is what makes a PUBREL retry safe indefinitely: a retry
that finds it is answered `0x00` with no second delivery, independently of any
deduplication window. The `Nats-Msg-Id` carried on the onward store (derived from
the generation, so it is identical across every retry of one exchange) only
narrows the window in which a retry duplicates the *stored* copy; correctness does
not depend on it. See `docs/CONFORMANCE.md` for the exact guarantee and its
residual deviations.

### The release claim

Delivering onward first makes the move recoverable, but it also means the hold record's
arbitration point comes *after* the irreversible act: a PUBREL that has merely *read* a
held record goes on to fan out, so a read cannot fence a session discard. So a **release
claim** (`internal/mqtt/qos2_release_claim.go`) sits in front of the delivery: a small
create-only CAS record on a sibling subject, the hold subject plus a `rel` token:

| writer | readable shape | when |
|---|---|---|
| the releasing PUBREL | `releasing` + the exchange generation, and **no fence** | before the onward store |
| a session discard | `discarded` + a **mandatory usable `Fence`**, and no generation | before it destroys the hold |

Both pairings are enforced, not conventional: `mqttQoS2RelClaimIdentityOK` refuses a
`releasing` claim carrying a fence and a `discarded` marker whose fence is absent or
unusable, and a refused shape classifies **unreadable** rather than being read leniently.
A usable fence is the same predicate the purge accepts, so a marker can never carry a bound
its own purge would reject ([issue #66](https://github.com/nberlee/mqtt-nats-broker/issues/66)).

Exactly one create can succeed while a record occupies the claim subject, so for the
exchange a discard **enumerated**, exactly one of "release it" and "discard it" wins and
the loser does nothing irreversible. The claim is **discard-exclusive, not
releaser-exclusive**: the generation identifies the exchange rather than the broker,
so a second releaser of the same exchange reads its own generation back and
proceeds.

Two limits belong with that sentence. The enumeration is a **one-shot snapshot**, so a
hold on a subject it never saw is never competed for at all. That population is decided by
a THIRD mechanism on this path,
[issue #40](https://github.com/nberlee/mqtt-nats-broker/issues/40)'s retirement
classifier, rather than by the claim: the claim arbitrates the occupancy a discard
competed for, [issue #66](https://github.com/nberlee/mqtt-nats-broker/issues/66)'s cutoff
bounds what a purge was entitled to destroy, and the retirement classifier decides the
population NEITHER can see. Both of the populations that reach it, the hold the
enumeration never named and the one the cutoff spared above its own watermark, share one
property that makes them decidable: a teardown makes its generation noncurrent in the
batch that marks the record, BEFORE any deletion, so a teardown whose enumeration or
cutoff predates the hold necessarily made the generation noncurrent first. See "Where a
generation stands". And the claim subject is
**reused by successive exchanges**, so exclusivity is per-occupancy rather than per
identifier for all time: a `discarded` marker outlives its own exchange, and the next one
on that identifier reads it. The claim is not exchange-exclusive and must not be described
as though it were. Instead the marker **records the fence its writer was entitled to
destroy**, so a later exchange whose hold sits above that fence proves the marker is not
about it, reaps it at its exact sequence and retries
([issue #66](https://github.com/nberlee/mqtt-nats-broker/issues/66)). The purge that
accompanies the marker carries the same bound: it names a subject, but destroys only up to
the sequence its caller could prove.

Because the claim is a sibling record, the hold record is never
rewritten — its payload, properties and store time (which ages the Message Expiry
Interval) stay as the PUBLISH left them — and a discard can enumerate a session's
inbound QoS 2 state through `STREAM.INFO` without reading a single payload.

**The release path is therefore `R → P → W → S`**: the claim (`R`), the authoritative hold
proof (`P`), the retirement classifier (`W`), the onward store (`S`). `W` sits after `P`
so it classifies only the hold just re-proved at its own sequence, and before `S` because
the fan-out inside the store cannot be taken back; placing it before `R` would lose the
durable arbitration against a teardown that starts afterwards. Its sample takes the
session's RECORD TRANSACTION, because the per-packet completion lease pins the incarnation
and therefore the generation but does NOT pin `sess.seq` — other admitted owners and local
record writers can still advance it, so the fence is what makes the sequence and the
uncertainty flag one observation instead of two adjacent reads. Taking that fence there
cannot deadlock against a local discard: every local destruction closes and DRAINS the
incarnation tracker before `prepareClear` acquires the transaction, so this packet's lease
keeps a destroyer out of it, and a destroyer that closed the tracker first makes packet
admission park or refuse before the handler is entered at all. An unreadable authority or
an unresolved sequence FAILS the release closed — no PUBCOMP, both records retained —
because MQTT 5 gives PUBCOMP no reason code for "the broker could not decide", and a
refusal that answered 0x92 would free the packet identifier over an undecided question.
A confirmed refusal releases the hold NONTERMINALLY and only THEN reaps its own claim, in
that order: reaping first would empty the claim subject while the payload is still
verifiably held.

The claim is paired with an authoritative **re-read** of the hold record, and
neither replaces the other: the claim fences a *discard*, which a re-read cannot,
because read-then-fan-out is check-then-act; the re-read fences an
*already-completed* exchange, which the claim cannot, because a peer that committed
and reaped leaves nothing to contend with, so a stalled releaser's create-only claim
would simply succeed. A discard that finds a `releasing` claim waits briefly; if the
subject frees it **competes for the claim again** rather than reading the emptiness as its
own licence — the claim it waited on may have belonged to an earlier exchange and been
reaped by the current one's releaser, which frees the subject without anything having
terminated — and if the budget expires it leaves both records rather than destroying a
payload a crashed releaser's retry still needs; on the same broker an in-process fence
refuses to admit a release at all. A `discarded` marker is never reaped by the DISCARD
itself — it is the only durable proof that a late releaser must lose — and one that
legitimately fences an exchange is left to be aged out. A RELEASER may reap one, under a
single condition it can prove: when its own hold sits above the fence the marker records,
the marker was never about its exchange, so it is exact-sequence deleted and the claim
retried ([issue #66](https://github.com/nberlee/mqtt-nats-broker/issues/66), and
`claimQoS2ReleaseInner`). Removing that exception would restore [issue #66](https://github.com/nberlee/mqtt-nats-broker/issues/66)
mechanism 2 — a later PUBREC-acknowledged exchange answered `0x92` and its hold released —
so it is load-bearing rather than an optimisation.

**The discard walk arbitrates its holds concurrently, with a bound.** The walk
(`arbitrateQoS2ReleaseClaims`) runs under the teardown that a later CONNECT for the same
client ID waits for, so its duration is the CONNACK latency of that client's reconnect.
Each hold is its own arbitration over its own hold subject and claim sibling, so the walk
hands them to `mqttWalkBounded`, at most `mqttQoS2DiscardWalkWidth` (32) at once. A clean
close's continuation that has already released the client-ID gate walks narrower, at
`mqttQoS2DiscardWalkWidthReleased` (8): see "A clean close releases the client-ID gate once
its retirement is durably owned". Every per-hold decision above is unchanged:

- the claim still strictly precedes the purge;
- every hold shares the one enumeration watermark;
- marker adoption still purges to the marker's own fence;
- an awaited vacancy still re-enters the competition.

What the concurrency does and does not change:

- **Width caps concurrency, not work.** The JS work stays linear in the number of holds,
  and wall time falls until the server saturates. The width of 32 is a heuristic: it
  doubles the width (16) at which the CONNACK latency measured on a single-node file store
  on the same host stopped falling, as headroom for higher per-request latency; replicated
  or remote servers and simultaneous teardowns were not measured.
- **The wait budget is a shared polling budget, not a wall-time bound.** One deadline covers
  the whole walk, as before, and bounds only the sleeps of holds waiting on a `releasing`
  claim. The loads around those sleeps are bounded by the JS request timeout. Up to the width
  can poll at once, and a hold admitted later gets whatever budget remains, possibly none.
- **A failure stops admission.** A hold fails only when its arbitration returns an error
  after its own retries. The failing arbitration publishes the failure before it frees its
  slot, and the walk admits a hold only after checking for a published failure under the same
  lock. So nothing is admitted after a failure, although holds already admitted finish. The
  walk returns the lowest-sorted failing hold's error, wrapped with its subject, and the clear
  fails exactly as it did serially. Without the stop, a walk against an unavailable server
  would pay a request timeout per hold.
- **Crash windows are the serial walk's, per hold:** before the claim; claim but no confirmed
  purge; marker after the purge, possibly with a newer hold spared above its fence; a
  `releasing` claim being waited on; an unreadable claim reaped but not yet re-competed.
  Concurrency only puts up to the width of them in flight at once. A record-backed teardown
  keeps its marked record and its generation's outstanding entry (written before the
  walk), so a
  re-driven teardown or an adoption re-enumerates and resolves them through the same
  arbitration. clear()'s no-record branch has neither. There the orphan sweep is the only
  cleanup, and it destroys a nonterminal hold only with a matching retirement proof, so
  without one the hold is retained, as before.

`$MQTT_qos2in` must be `LimitsPolicy` + `DiscardOld` + `MaxMsgsPer: 1` (`DiscardOld`
is what makes the terminal CAS a *replacement*; `MaxMsgsPer: 1` is what stops it
appending and leaving a stale `held` record underneath), and must not withdraw the
write, CAS, subject, acknowledgement, retention, deletion or purge semantics the
protocol depends on. The purge that `DenyPurge` would block is `purgeQoS2Hold`'s
**confirmed exact-subject** purge — the session discard's and the orphan sweep's
only removal of a hold subject.
The claim adds no requirement of its own: it lives inside the
stream's existing subject space and needs the same single-slot CAS semantics the
hold record already does — under the `<idHash>.<gen>.<PI>` layout and its `.rel`
sibling the field list is unchanged, since the subject check is a wildcard
spanning both layouts and each of the hold and the claim is its own single-slot
register (see "Stream prerequisites"). A stream that does not match **fails
broker startup** with recreate guidance rather than being updated in place.
Nonconformance already present when a broker starts is refused by every
initialization alike; a config mutated *after* a manager initialized leaves that
manager serving on its original decision while any later initialization refuses.
Both recover the same way: stopping **all** brokers for the account and recreating
the stream, under the compatibility boundary above. This is not a rolling upgrade.

### What the write audit established, and the gap it found

*[issue #131](https://github.com/nberlee/mqtt-nats-broker/issues/131)
[issue #66](https://github.com/nberlee/mqtt-nats-broker/issues/66) and
[issue #40](https://github.com/nberlee/mqtt-nats-broker/issues/40) are
authoritative for the gap's
mechanisms, arms, directions and remedies. This section summarises and references them, as
the compatibility boundary's precedent prescribes; it is not a second authority.*

[issue #36](https://github.com/nberlee/mqtt-nats-broker/issues/36) audited every
mutation this protocol makes against
`test/depproof/`'s route inventory. **All four writes carry their per-subject
expectation** — the hold store, the releaser's claim and the discard's claim are
create-only (expectation `0`), and the terminal commit CASes at the exact sequence its
caller loaded, under a generation comparison. The server-side contract for those writes
is **inherited from
[issue #34](https://github.com/nberlee/mqtt-nats-broker/issues/34) rather than
re-proved here**, per "Trusting the backend"; no
lineage is carried on this stream and none is needed, because a create has no base to
descend from and the terminal commit is already generation-guarded.

**The hold purge is bounded, not exchange-bound.** `purgeQoS2Hold` names a subject, so a
purge removes whatever occupies the subject up to its cutoff when it applies, and the
server enforces only the condition the broker sends. Its two callers are arbitrated
differently and **neither arbitration makes it exchange-bound**:

- The **teardown** caller runs only after `claimTeardown` is won, which fences a broker
  that lost the claim but not a peer already serving the same incarnation (a resume
  preserves the generation), and the `discarded` marker the teardown leaves behind
  outlives its own exchange
  ([issue #66](https://github.com/nberlee/mqtt-nats-broker/issues/66)). No arbitration can
  make a subject-named removal exchange-bound, so every call carries a cutoff it can
  prove, and the marker records the cutoff its writer was entitled to purge through: an
  entitlement, not evidence the hold is gone, since the marker is written before the
  purge. A later exchange above that fence reaps it and proceeds. The AWAITED arm does not
  purge on observing the claim subject go empty, which establishes nothing about the
  exchange it enumerated (a releaser also deletes a foreign generation's claim before
  retrying its own create); it RE-COMPETES for the claim and destroys only under a marker
  it won. Of the four analysis arms, three purge; the awaited one does not. The three do
  **not** all use the same cutoff: the arm that adopts a pre-existing marker uses that
  marker's fence, which may exceed the adopting walk's own watermark, and
  [issue #66](https://github.com/nberlee/mqtt-nats-broker/issues/66) carries the
  authoritative mapping. `purgeQoS2Hold` has **no unbounded form**, so no caller can opt
  out, and the two cutoffs that cannot bound anything (`0`, which purges nothing while
  reporting success, and `MaxUint64`, which wraps to the unbounded request) are refused
  rather than sent.
- The **orphan sweep** caller runs under no teardown claim at all, and infers liveness
  from this broker's residents plus persisted records, so a live remote generation whose
  record is absent is invisible to it. The cutoff spares an enumerated hold that landed
  above the watermark rather than destroying it: sparing an acknowledged payload is a leak
  where destroying it would be a loss.
  [issue #40](https://github.com/nberlee/mqtt-nats-broker/issues/40)'s release classifier
  refuses the delivery for the never-enumerated and the spared hold alike, and the sweep's
  retirement proof gate retains instead of condemning a live remote generation. What
  remains is the accepted retention leak stated in `docs/CONFORMANCE.md`.

What JetStream does **not** offer is an expected-sequence (CAS) purge, so no design here
may assume one; the cutoff is a watermark, not an identity. What the cutoff therefore
does not do is make the teardown own exactly the set it enumerated — see
"JetStream behaviors this design depends on" for why `State` and `State.Subjects` are not
one snapshot, and `docs/CONFORMANCE.md` for the residuals that follow.


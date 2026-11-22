### A QoS 0 re-SUBSCRIBE drains rather than destroys

[MQTT-3.8.4-3] requires a SUBSCRIBE carrying a topic filter identical to an existing
non-shared subscription's to **replace** that subscription, and [MQTT-3.8.4-4] forbids
interrupting the flow of publications. So a re-SUBSCRIBE at QoS 0 over a live QoS 1/2
subscription may neither be refused nor made to wait, and the QoS 1 or QoS 2 exchanges
the broker has already transmitted on that filter must still complete.

The downgrade converts its consumer into a **drain** instead of deleting
it: the durable and its messages survive, the started exchanges are retransmitted and
completed under their original packet identifiers, and the QoS 0 filter is served by the
raw subscription — so a fresh message reaches the client once, at QoS 0, while the drain
discards its own copy. A QoS 2 exchange already past PUBREC completes through the drain's
own PUBREL machinery. The membership at QoS 0 and the drain are written in **one** record.

**What it does not claim, each stated rather than implied.**

- **A stream-imposed consumer inactivity limit disables it.** A drain must outlive an
  offline session, and `ConsumerLimits.InactiveThreshold` on the messages stream gives
  every consumer a delete timer it cannot opt out of — reaping a drained durable takes
  its started deliveries with it, because the stream is interest-retained. Where one is
  set, or cannot be read, the downgrade falls back to the destructive teardown and logs
  what it costs. The identical limitation applies to UNSUBSCRIBE and is stated above.
- **The CONNECT restore path is covered too, by a boundary of its own.** A session can hold
  a QoS 0 membership *and* a live consumer entry for the same filter — what a failed drain
  adoption leaves behind. Resume reconciliation skips QoS 0 memberships, so the restore
  reaches the existing-consumer arm; there it defers the delete, and a restore-side
  boundary converts the consumer into a drain and makes that durable before anything is
  torn down; `restoreDrains` then
  gives the drain source interest as it does for any record-restored one. A
  stream-imposed consumer inactivity limit disables it there exactly as it does for the
  live path, and the destructive teardown stands. The drain keeps QoS 0 — the value its
  membership actually has — and the retransmission takes each exchange's QoS from that
  exchange's own in-flight register, so a QoS 2 exchange completes through PUBCOMP under
  a QoS 0 membership. See "A CONNECT restore is the third entry point" in
  `docs/ARCHITECTURE.md`.
- **Missing exchange-QoS evidence on a QoS 0 drain.** For a claimed drained sequence whose
  drain delivery QoS is zero, if no identity-matched pending PUBLISH entry supplies nonzero
  exchange QoS, the PUBLISH callback withholds before allocating a packet identifier or
  storing a new in-flight register. This refusal does not acknowledge the source, release
  an existing register, or clear the claim. Missing evidence is not treated as proof that
  the exchange completed; existing PUBREL and recovery paths retain their own authority to
  advance it.

  This can retain state indefinitely. In particular, a restore-converted QoS 0 drain can
  complete a QoS 1 exchange with the client, release its register, and then definitely fail
  the save removing its claim. The restored claim, durable consumer and source message can
  remain retained even after storage recovers and across reconnects or restarts. The
  broker provides no automatic repair for that state; clearing the session discards the
  retained session state rather than completing an outstanding exchange. Positive-QoS
  drains retain their existing behavior.
- **A retransmission's Subscription Identifier and Retain As Published come from the
  membership that survives.** A restore-converted drain has no subscription to copy delivery
  options from, so those two are taken from the record's current values for the same filter.
  Where the outstanding exchange was started under a different grant, its retransmission can
  carry a different Subscription Identifier from its first transmission. The exchange's QoS
  is *not* treated this way — it comes from the exchange's own register — and No Local is
  not applied to a claimed drained sequence at all, because that arm acknowledges the source
  and would destroy a message the client is still owed.
- **A send already admitted past the delivery barrier is not retracted.** Cancelling the
  not-yet-transmitted allocations at the filter's staging keeps that window from widening
  across the packet; it does not close it.
- **A withheld marker is not crash-safe.** The record that a cancelled or cap-withheld
  delivery was withheld lives in memory, so a process crash loses it and that delivery is
  re-offered at AckWait rather than by a freed slot's NAK. Its DUP flag does not depend on
  the marker: it is the exchange's transmitted bit
  ([issue #76](https://github.com/nberlee/mqtt-nats-broker/issues/76)).
- **"Transmitted" means what the drain's existing classification means.** Register
  confirmation and actual transmission are not equivalent; the exchanges preserved are
  the ones that classification enrols, and the existing transmission and DUP residuals
  stated elsewhere are retained rather than narrowed.
- **A destroyed downgrade's durable is unnamed but not unowned from the confirmed save.**
  The consumer reference leaves `sess.cons` at the packet's final-update boundary, so that
  the record carrying the QoS 0 membership does not name a durable the packet then deletes.
  Between that save and the teardown the durable is named by neither the record nor the
  session, but its name stands LIVE, and no orphan sweep — a **peer** broker's included,
  whose sparing pass cannot see another broker's resident sessions — deletes a durable whose
  name is not RETIRED
  ([issue #107](https://github.com/nberlee/mqtt-nats-broker/issues/107)). The
  packet's own teardown records the disposal decision and
  the retirement owner retires the name and deletes the durable.
- **On an AMBIGUOUS landed save the durable loses its prompt cleanup path.** The packet
  returns before its deferred-delete loop and a destructive downgrade registers no
  continuation, so the record lands carrying the QoS 0 membership while the durable is still
  alive, named nowhere and LIVE. No orphan sweep reaps it. Convergence is the session's
  **next accepted resume**, on any broker: its tenure settlement decides a source consumer
  provisioned under a tenure that no longer serves and named by nothing the serving tenure
  holds, and the retirement owner retires it. A session that never resumes keeps the durable
  until its end discards the generation; until then the durable keeps its filter's messages
  on the interest-retained stream.
  - **Convergence is demonstrated for a broker that is gone, up to a completed graceful
    shutdown.** The cross-broker fixtures stop the owning broker, await its shutdown
    lifecycle to completion, and resume on the peer — in both orderings, resume before the
    stop and stop before the resume — with the peer's sweep withholding the LIVE name
    throughout. An **abrupt** loss of the process is not exercised, because it is not
    constructible in an in-process harness, so nothing here is claimed about an ordering
    only an abrupt death produces.
  - **The session's `MaxAckPending` charge IS recovered, by the resolution rather than by
    the sweep.** Proving those bytes durable runs a refund-only landed continuation for
    every released durable, so the resident session does not keep a charge no consumer of
    its own can spend — a charge nothing gives back would cost a subscription slot for the
    life of the session, refused at the aggregate ceiling. The continuation gives back the
    charge and nothing else: no `Cons` entry returns, and the **durable** is still the
    retirement owner's. A **forked** or **foreign** verdict discards the continuation,
    which is correct, because the session is then being disposed of rather than kept.

**One deliberate deviation.** When a replacement preserves an occupant's QoS and that
occupant was in fact never transmitted, the resulting first transmission carries a QoS
the current grant no longer matches, deviating from [MQTT-3.8.4-6] / Spec5 [3.8.4-8],
which require the delivered QoS to equal `min(published, granted)`. The replacing writer
cannot prove the occupant was never transmitted — a cancellation may live only as a
nonce in the session record — so the alternative is to destroy the only durable trace of
what the client may already be holding and abandon an exactly-once handshake. A
graded-QoS inaccuracy on one message is preferred to duplication or loss. The trigger is
the replacement uncertainty window. **What is guaranteed is narrower than "for that
exchange's lifetime":** the admitted replacement preserves the occupant's QoS byte, and a
successful confirmation threads the QoS the record landed holding back onto the pending
entry. What happens to the inherited exchange after a cancellation or a failed store
is stated in the replacing-allocation limitation above.

**A cancellation of the replacing allocation does not free the identifier.** A
cancellation is not evidence that a PUBLISH was never sent
([issue #90](https://github.com/nberlee/mqtt-nats-broker/issues/90): the release authority
admits a never-transmitted release only on the allocation's standing unsent marker), so a
cancelled register is classified by its marker like any `publish` register (and, by
recovery, as possibly attempted when an output token stands beside the marker), and a
register-only replacement, which mints no marker, reads possibly-attempted. A cancellation
that meets a landed register-only replacement leaves the register in place and keeps the
identifier excluded, and the custody ledger holds the identifier until the exchange ends.
The guarantee this section states for the deviation is still confined to the **QoS byte**.

**A delivery carrying no per-exchange QoS evidence is withheld, not guessed at.** The
identifier stays reserved and the source is not acknowledged. An audit of the removal
sites found none that leaves a source mapping behind a missing entry, so the arm is
believed defensive — but that is an audit result, **not a proof of production
unreachability**, and the behaviour is exercised only by an injected fixture. Where it is
reached the delivery stalls rather than going out at a QoS nothing established, and the
stall is not promised to end at the next resume: only a recovery that rebuilds the entry
from the record clears it.


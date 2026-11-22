## A restored shared membership is arbitrated against the record

The verification above establishes what a group durable *is*. It establishes nothing about
whether this broker still *owns* the membership being restored into it, and those are
different facts needing different instruments. This section is the second one, for the
CONNECT/resume path.

**The finding
([issue #79](https://github.com/nberlee/mqtt-nats-broker/issues/79)).** Broker A
holds a resident session with a shared membership. B
accepts a newer CONNECT for the same client ID, its path removes the membership — a 3.1.1
forced leave, an UNSUBSCRIBE, or `clear()` — and B's release of the group's last
acquisition retires the group durable. Unarbitrated, A would restore that membership
anyway and serve the group. "Serves" includes
**acknowledging**: the QoS 1/2 delivery callback acks and drops on a reserved-subject
violation, on No Local suppression, and delivers-and-acks a shared QoS 0 member. A
subscribe deny on the ordinary shared group consumer hands the message back rather than
acking it, for the reason given under the delivery guards below; it stays terminal on the
affine shared QoS 2 route, where the copy is already one session's and no other member
can take it. The remaining entries destroy a group message for the members
that legitimately hold the membership, which is what this section arbitrates.

**Three routes reach it, and only two of them create anything.** A resume whose durables
all verify present-and-canonical adopts and creates nothing, yet installs delivery interest
under a membership it never revalidated. A resume whose durable is authoritatively absent
recreates it (below). A record-sourced filter — every shared filter of a session
rebuilt from its record, since shared configs are never persisted — takes the join path and
creates. All three are arbitrated.

**The instrument is a classified record write, and it has to be a write.** A read cannot
arbitrate: JetStream returns 10164 from the clustered pre-proposal check while a write for
the subject is in process, so "the record did not move" is not provable from a load — the
contender's proposal can commit a moment later. `proveSharedMembershipOwnership` performs
the ordinary record write under its per-subject CAS at `sess.seq`, inside the CONNECT's
still-open accept transaction, and classifies the outcome. On a resume the body is normally
the same membership that was read, so it looks like a no-op rewrite and is not one: every
write stamps a fresh `WID` and parents it to the current lineage, and the CAS is what no
read could be.

Five outcomes, and the two rejection kinds are deliberately not equivalent:

- **landed** — this broker owned the record at the write's linearization point. The only
  outcome that permits the CONNACK.
- **10071**, the single-writer check, means the subject moved after the accept save — not
  that another broker owns the session, which is the stronger claim
  [issue #86](https://github.com/nberlee/mqtt-nats-broker/issues/86) owns. It
  disposes *without* consulting the contention resolver, so this is the only place a
  sibling lineage can be recognised on that arm: the record is read once and classified,
  which distinguishes a proven sibling from an unclassifiable stranger and mints the fork
  grant for the first only. Both classes now report `0x89`; what separates them is the
  Reason String and, decisively, the mint.
- **10164** is clustered contention rather than a lost race, and gets the bounded
  re-read/retry treatment, whose verdicts map onto the same five.
- **ambiguous** — the mutation is KEPT, no further write is permitted, and the resolver
  settles it. No SUCCESS CONNACK is written, so nothing is served meanwhile; the
  refusal itself carries 0x83 and the step's own diagnostic.
- **definite local failure** — nothing was stored; refuse.

Every refusal reuses the pre-CONNACK abort discipline, which already discards the Will and
leaves the lifetime ungranted. **No `0x8E` reaches the client**: the displacement's
DISCONNECT is gated on the CONNACK having been written, which is false for every refusal
inside the CONNECT, so no DISCONNECT is sent at all. The refusal is not silent, though —
it goes through `refuseDisposing` and carries a **failure CONNACK** whose reason code and
Reason String say what the evidence supports and no more. See "The pre-CONNACK refusal
signal", and "Only a held successor licenses a takeover claim".

**Why this path needs no transmission gate.** The restore gate is armed before the first
subscription the CONNECT installs and opens only after a confirmed success CONNACK, and
every delivery callback consults it — the QoS 0 raw subscription, the QoS 1/2 deliver
subject, and the PUBREL and affine subscriptions a shared QoS 2 filter provisions before
the group consumer exists. So nothing this connection could transmit or acknowledge escapes
the window. One caveat, which is a claim about this connection's outputs rather than about
the group: the gate stops transmission and acknowledgement but cannot undo *queue
selection*, so a shared QoS 0 message selected for this member while the gate is closed is
dropped and reaches no member at all. That is the restore gate's existing residual.

**The trigger is restored interest, and it is stack-local.** The fact that a restore
installed, repaired or adopted shared interest is raised at the sites that do it and
aggregated on the caller's stack — committed per filter only once the whole filter succeeds,
its level-up companion included. It is deliberately not a field on the session: a fact
parked there outlives the operation that raised it and would govern the next one. It is also
never inferred from the two accounting facts. The repair creates a durable this session
already holds the `MaxAckPending` charge for, so it creates while charging nothing; a
verify create gated on the charge would skip exactly the population that just recreated a
durable, and a refund keyed on anything but this invocation's own charge would erase an
earlier connection's.

**Absence is repairable; nothing else is.** The verification's four outcomes are re-cut into
one predicate — *terminal unless repairable* — with the authoritative absence as the only
repairable verdict. That is stated as a class rather than as a special case at each decision
site. Repairability has to move three decisions together, and moving fewer leaves the
repair unreachable: the batch's termination, the pre-pass's filter-failure, and the resume
arm's own return. A chunk-level transport failure is not a per-target verdict and stays
terminal whatever sits around it.

The asymmetry between the two passes is the mechanism. The **pre-pass** treats absence as
repairable, so the join path recreates the durable and the ownership write then proves the
membership is still ours. The **post-pass** treats absence as terminal: a durable absent
again *after* the repair is not one this broker may create, it is one something is deleting
underneath this CONNECT.

**A durable this broker created and then lost the arbitration for is left in place**, and
that is a decision rather than an omission. Every available deletion is refuted — the
acquisition the repair materialized is the RECORD's, and after a takeover the new owner's
record names it, so releasing it here would retire an incarnation the new owner holds;
and the shared release helper refunds a historic charge and purges through an
already-rejected transaction. If the new owner does hold the membership, the durable is
what it needs. It is not inert, though: the messages stream is interest-retained so the
durable keeps interest, it can accumulate pending across the orphan sweep's grace window,
and a later joiner may receive messages published while no authoritative membership
existed. `docs/CONFORMANCE.md` states that rather than implying it away.

**What this establishes, and what it does not.** Ownership of the *record*, at the write's
linearization point — not continuously, and not the presence of the *consumer*.
`CONSUMER.CREATE` and `CONSUMER.DELETE` carry no precondition field at all, so no finite
check binds the durable's existence to the record's ownership: the durable may vanish at any
point after the last verification or write, this write included, and only the next resume
detects it. A takeover *after* a landed write is the session-record watch's and its
committed-read backstop's to converge.

**The live SUBSCRIBE path is arbitrated by the section below**
([issue #80](https://github.com/nberlee/mqtt-nats-broker/issues/80)). It reaches the same
interest by different routes and needs a packet-scoped transmission gate this path does not,
because the restore gate is already open on a live connection.


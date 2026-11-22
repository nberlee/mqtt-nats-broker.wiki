### A limit-evicted in-flight register can revive on a crash recovery — UPSTREAM DEFECT

**This is a defect in the data layer, not in this broker** (tracked in
`docs/known-upstream-issues.md`, MAXMSGSPER-REVIVAL). By the boundary ruling
(`docs/known-upstream-issues.md`) a store that misreports its own contents is
never this broker's issue. The limitation below is real and current; it is recorded so
the behaviour is not mistaken for a broker guarantee, and it closes when upstream corrects
it and the pin moves. It is not yet filed as its own issue — the tracking artifact is the
closed, deferred PR
[nats-io/nats-server#8506](https://github.com/nats-io/nats-server/pull/8506); a minimal
witness is kept with the lane and a report is drafted for filing after alpha.

**What is true of this broker today.** `$MQTT.inflight.` uses a `MaxMsgsPer: 1` subject as
a single-slot register: each rewrite limit-evicts the prior copy, and a terminal ack
deletes the survivor at its exact sequence. On v2.15.1 (store paths unchanged in v2.15.2)
a recovery that rebuilds a stream from raw blocks (a crash, an unclean shutdown, or a
stale or missing `index.db`) can REVIVE an evicted copy when a neighbour keeps the
register's storage block non-empty and the survivor carried an explicit-delete tombstone.
A revived register is read back as a live pending delivery and reserves its packet
identifier at the next resume. **Reproduced on a CLEAN shutdown too (2026-09-24,
[issue #107](https://github.com/nberlee/mqtt-nats-broker/issues/107) PUBCOMP unit):** a
minimal real-server witness (reproduced on v2.15.1; store paths unchanged in v2.15.2) — a
`MaxMsgsPer: 1` register rewritten once (by a plain CAS, and separately by an atomic
batch), a neighbour record, the survivor exact-deleted, the subject reading empty —
revives the evicted first version after an ordinary `Shutdown()` and restart, in both
modes. No index or rebuild cause is inferred from the witness. The witness is kept with
the lane, outside the tree.

**Scope, and what the broker does about it.**
[issue #107](https://github.com/nberlee/mqtt-nats-broker/issues/107) WIDENS the
potential exposure. Since
the cutover every account that accepted a CONNECT keeps `$MQTT.inflight.` non-empty (the
lifecycle registry shard for its recovery epoch, the authority and its outcomes until the
lifecycle retires), single-session accounts included, and each admitted register has
neighbours written in its own admission batch; the population is any account with an
admitted register, no longer only
multi-session accounts. The conditions and what is not claimed (no shared-block placement,
no universal revival) are in "The storage this design keeps in `$MQTT.inflight.`" above.
The shared-group lifecycle records no longer stay off this stream: they had `$MQTT_shared`
to themselves, whose `DenyDelete` left no revival shape, and since 2026-11-09 they are in
the `$MQTT.shared.` space of the same, delete-enabled `$MQTT_sess`
([issue #133](https://github.com/nberlee/mqtt-nats-broker/issues/133)). That isolation is
given up; a group record or ledger is rewritten but never deleted, and no group-record
revival has been witnessed (`docs/known-upstream-issues.md`). The
[issue #107](https://github.com/nberlee/mqtt-nats-broker/issues/107) authority
classes could never move, because an atomic batch is per
stream and the authority commits with the register it authorizes. The broker does not
compensate for the defect and carries no store-integrity layer.

What the broker concludes from a revived register is unchanged in kind: it reads its own
durable records. One case is decided by them positively — an ORDINARY `pubrel_ready`
slot beside an exchange that durably reads Terminal is a completion this broker already
recorded, and recovery finishes it (`docs/ARCHITECTURE.md`, "Recovery finishes an
ordinary slot only on its exchange's word"). That is not a store repair: every other
revived shape is still restored as what it reads — a PUBLISH-phase register as a live
pending delivery, a slot-only class's register by the
pre-[issue #107](https://github.com/nberlee/mqtt-nats-broker/issues/107) rules —
and holds its
identifier.


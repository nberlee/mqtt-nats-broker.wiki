## A deferred QoS downgrade is revocable within its packet

One SUBSCRIBE packet may carry the same topic filter more than once. MQTT 5.0 3.8.4
requires the server to handle it "as if it had received a sequence of multiple SUBSCRIBE
packets ... except that it combines their responses into a single SUBACK"
[MQTT-3.8.4-4], and [MQTT-3.8.4-3] makes a later entry replace an earlier one. So a packet
carrying `foo` at QoS 0 and then at QoS 1 must end with **one** subscription at QoS 1,
its consumer intact and delivering.

The QoS 0 occurrence stages a **deferred teardown**: the delivery barrier goes down, the
consumer's not-yet-transmitted registrations are withdrawn into the packet's own
transaction, and the `CONSUMER.DELETE` waits for the confirmed save — or, where the
consumer still holds started deliveries, never happens at all, because the packet converts
it into a drain instead (see "Where each entry point converts"). The `sess.cons` entry
deliberately stays, so a mid-packet save serializes a record consistent with a durable that
still exists. The QoS 1 occurrence then reaches the existing-consumer refresh arm, which
sees that entry, so the refresh alone would grant QoS 1 on a subscription the packet is
tearing down.

**The staging is therefore revocable, and the later occurrence revokes it.**

- **The packet's deferred-delete list is the single authority** on "this consumer is being
  torn down by this packet". Each entry carries the barrier it lowered and the verdicts it
  recorded, so the staging for one sid can be withdrawn without disturbing any other
  filter's.

- **At most one LIVE entry per sid**, and it needs two proofs rather than one. The staging
  site enforces it by looking the sid up first; that is what makes it hold. The barrier is
  a separate fact: with the subscription closed no *fresh* allocation can accrue, so the
  skip loses no new work — but a second `voidRegistrationsLocked` would still find the
  transmitted entries and re-record verdicts already recorded, so the barrier alone would
  be too weak an argument. The same invariant prevents a double `CONSUMER.DELETE` for
  `[{foo,0},{foo,0}]`.

- **The barrier, the terms and the un-void move in ONE critical section.** It is the
  *split* that is forbidden, not any particular order inside it: the delivery
  subscription's QoS is still the PRE-PACKET one until the terms are applied, so a delivery
  dispatched between a reopen and a later refresh goes out under the old grant — a QoS 2
  PUBLISH under a QoS 1 subscription for a packet that downgrades 2 -> 1
  [MQTT-3.8.4-8]. Every reader holds one of the two locks the section takes, so the order
  of the assignments within it is unobservable and no correctness claim rests on it.

- **Readiness is proved, not assumed.** The saved subscription pointer says only what was
  true at staging time, so the revocation re-checks that `sess.cons[sid]` is still the
  staged config and that the installed delivery subscription is still the one whose barrier
  it holds. Failing that it REFUSES — the filter fails `0x80` and the deferral stands.
  Granting a QoS the broker cannot serve is the defect, not a lesser form of it.

- **The reviver's own failure re-stages, through the same helper.** `sess.update` skips a
  failed filter, so the earlier QoS 0 occurrence's membership stands and the downgrade is
  owed again. Re-staging restores neither the saved barrier nor the saved verdicts: between
  the revocation and the failure the barrier was OPEN and the durable live, so new
  deliveries may have been tracked and new identifiers allocated, and only a fresh snapshot
  withdraws them — into **the packet's own membership-removal write**, which is where a
  cancellation has to be.

- **What the revocation deliberately does NOT undo is the staged cancellations.** The
  not-yet-transmitted allocations were destroyed outright, so their tombstones still owe the
  packet's write, or a register store still in flight lands with nothing to explain it and
  holds an identifier and a Receive Maximum slot. Those messages are untransmitted and
  unacknowledged in JetStream, so they are re-offered through the restored subscription and
  allocate fresh identifiers.

**A revoked entry stays in the list.** The execution loop skips it, and nothing else reads
the flag; keeping it is what lets a later per-filter cancellation find it again. That loop
runs after the confirmed save, on the read loop, so the flag needs no lock of its own.

**Population.** Live SUBSCRIBE only, plain filters only. A shared filter routes to the
group-consumer path and never touches `sess.cons[sid]` or the deferral; the CONNECT restore
path executes the teardown inline with no deferral, and a restored record's filters are map
keys, so duplicates cannot occur there. A multi-level wildcard owns two sids and reproduces
the case twice, once per half.

**What it does not do.** It does not make duplicate occurrences of one filter atomic: the
earlier occurrence's raw subscription is still displaced by the later one's, and a
per-filter failure of the later occurrence still leaves the earlier membership standing.
Deliveries the barrier skipped are not NAKed either, so each waits out `AckWait` and can be
overtaken while it waits, and its first transmission carries `DUP=0` because
[issue #76](https://github.com/nberlee/mqtt-nats-broker/issues/76) moved
that derivation off the JetStream delivery count onto the unsent marker. Both are stated in
`docs/CONFORMANCE.md`.


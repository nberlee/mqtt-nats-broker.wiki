### Per-subject absence (#111) — NOT A BROKER DEFECT, tracked in `docs/known-upstream-issues.md`

Tracked in [issue #111](https://github.com/nberlee/mqtt-nats-broker/issues/111).

**The behaviour gap stands, and it is the data layer's.** A failed per-subject store read
still arrives as a 404 and is still classified ABSENT, so release, ownership, teardown and
retained-index decisions rest on the server's answer. By the boundary ruling of 2026-09-21
the broker is entitled to take "no message" at its word: the conflation of a failed read
with absence is the server's defect (the same root as
[issue #110](https://github.com/nberlee/mqtt-nats-broker/issues/110) and
[issue #112](https://github.com/nberlee/mqtt-nats-broker/issues/112)), and its correction
is what closes this. No broker-side repair is planned, so no enumeration of the decisions
that rest on that answer is maintained. The
[issue #107](https://github.com/nberlee/mqtt-nats-broker/issues/107) operations that read
it (the CONNECT ownership reads and the record loads) are named in "The storage this
design keeps in `$MQTT.inflight.`"
([issue #107](https://github.com/nberlee/mqtt-nats-broker/issues/107) section), beside the
[issue #112](https://github.com/nberlee/mqtt-nats-broker/issues/112) create-only writes.

The shared-group ACQUIRE settlement inherits this. A join's settlement loop
(`abortSharedAcquisition`) reaches its final unresolved exit ONLY when the ledger reads
stay indeterminate, or the fence writes stay ambiguous, through its whole attempt budget —
against a healthy store it always resolves to a definite outcome within the budget (the
acquisition is seen listed and a release verdict is written, or a later write is seen to
have excluded it). Under that persistent store flakiness, an acquire whose J1 landed but
whose landing it could never confirm fails the SUBACK closed and leaves a listed
acquisition with no release verdict. A still-connected session does not reconcile it; the
next teardown seals the ledger and releases everything listed, so it does not survive the
connection. Until then that entry counts as a holder and defers the incarnation's
last-holder retirement. This is a fail-closed consequence of the upstream store defect
class, not a broker-logic gap, and it closes with the same upstream correction.


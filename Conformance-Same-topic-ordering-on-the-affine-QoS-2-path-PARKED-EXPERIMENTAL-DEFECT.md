### Same-topic ordering on the affine QoS 2 path — PARKED EXPERIMENTAL DEFECT

**This remains a demonstrated defect, not a residual or a fixed item.** It is retained as
the experimental implementation record for
[issue #75](https://github.com/nberlee/mqtt-nats-broker/issues/75). The
2026-09-02 scope decision removed
the affine path from the supported alpha, so this is no longer an alpha blocker; it is
gathered under ROADMAP chapter P and becomes actionable only after a decision to invest in
shared QoS 2.

Same-topic QoS 2 messages delivered to a member of a Shared Subscription through the affine
path can reach the client **out of publication order**. This is **not** a bare MQTT
violation: MQTT-4.6.0-5 is conditional on an *Ordered Topic*, MQTT-4.6.0-6 requires ordered
treatment only for **Non-shared** Subscriptions, and §4.8.2 does not extend it to Shared
Subscriptions. Nor does this file promise ordering globally as a conformance claim — its
only conformance-level ordering statement is scoped to the Receive Maximum prompt-release
path. What exists is the **INTENDED implementation property** of the previous section,
stated for EVERY path: each topic-filter+QoS stream is meant to ride "a single ordered
carrier ... on a single dispatch goroutine". It justifies why three upstream ordering tests
were rewritten, so it is load-bearing for those. The affine path adds a SECOND carrier —
copies through a `$MQTT_Q2AFF_*` consumer on `$MQTT_out` — and so **violates the intention
rather than being excluded from it.** Its parked status is a product-scope decision, not a
claim that the behavior is acceptable or conformant with that intended property.

Reproduced from a **SINGLE publishing Client on one connection**, each QoS 2 handshake
completed before the next was sent — 2 inversions in 120 attempts under concurrent load. In
both, exactly one arbitrary message was transmitted first with DUP=0 while every other
followed in publication order with DUP=1. The evidence is the broker's own packet identifier,
minted immediately before the synchronous register gate and enqueue, on a subscription
`nats.go` dispatches with a single goroutine — so the harness cannot be the source.

Scope, as far as it is established: the affine shared-subscription delivery path. Plain
subscriptions had their own reordering route through admission abandonment (previous section),
a different mechanism; no other claim is made about them. Rate is
load-sensitive — 1 in 240 attempts under concurrent `full-suite` load, 0 in 40 unloaded,
which does not establish that load is necessary.

**Cause untested.** Three candidate mechanisms are already REFUTED — an AckWait
redelivery,
a fixture defect, and a register-store race between sibling callbacks — each by evidence
in
the tree. Since a subscription's callbacks are serialized, the reordering must already
exist
in the order JetStream OFFERS the copies. See
[issue #75](https://github.com/nberlee/mqtt-nats-broker/issues/75) before
proposing a fourth, and do not
weaken the ordering assertion that caught it.

**A passing experimental suite means
[issue #75](https://github.com/nberlee/mqtt-nats-broker/issues/75) did not
trigger in that run**, not that this
parked defect is closed. A failure is accumulated under ROADMAP chapter P and does not
invalidate the supported-alpha conformance result.


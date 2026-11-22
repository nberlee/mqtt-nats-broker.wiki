### Orphan reconciliation retains session-generation state without retirement proof

**[issue #40](https://github.com/nberlee/mqtt-nats-broker/issues/40) unit 2.**
Every orphan-sweep arm that can still destroy live session-generation
state requires the candidate generation to read NONCURRENT in its client's authority
(outstanding or retired, or of a lifecycle the registry reads RETIRED;
[issue #133](https://github.com/nberlee/mqtt-nats-broker/issues/133)), and without that
proof it RETAINS. The reason is that the pass's own evidence cannot
support the destruction: a complete `$MQTT_sess` walk plus this broker's residents
establishes that nothing THIS BROKER can see names the generation, which a session live on
ANOTHER broker with no record satisfies equally — and a resume preserves the generation, so
such a session still uses those exact names. Destroying its state is payload LOSS.

**Three resource classes are retained where the proof is not observable:**

- a NONTERMINAL inbound QoS 2 hold on `$MQTT_qos2in`, carrying a full application payload,
  together with the `discarded` fence that is not written for it;
- an absent-generation in-flight register in `$MQTT.inflight.`;
- a `$MQTT_PUBREL_*` consumer on `$MQTT_out`, with every interest-retained PUBREL it
  holds.

**The retention lasts while the generation reads current or its standing cannot be
read.** A noncurrent generation stays provable for as long as its authority stands and,
once its lifecycle retired, from its registry shard, which is never deleted within the
recovery epoch, so a later teardown never makes an earlier generation unprovable. A
restart, or eviction from the bounded positive-only memo, costs only a read.

**Cleanup that does NOT need the proof still runs**, so this is not a blanket retain: once
the payload is authoritatively absent, an unchanged exact-sequence release claim is
deleted, and a terminal tombstone is reaped (confirmed delete, then an authoritative
absence read, then the claim). Neither can destroy a payload, and neither eliminates the
pre-existing post-proof paused-releaser residual recorded elsewhere in this document.

**One arm is deliberately UNGATED and out of scope**: `discardAbsentWinnerClaim`, which
commits `Discarded` for an affine winner whose record is absent. It is affine assignment
mutation, and [issue #40](https://github.com/nberlee/mqtt-nats-broker/issues/40)'s
supported-scope ruling of 2026-09-02 accumulates affine-only regressions under ROADMAP
chapter P rather than widening this finding. The census of gated arms is today's
enumeration and is **not** claimed to stay complete: no structural inventory guard
enforces it, because a primitive-only AST inventory cannot catch a new unsafe CALLER of an
already-inventoried destructive helper.

**The retained population also costs recurring WORK, and the PUBREL arm's share is
bounded per pass but not per rotation.** The arm takes no `$MQTT_out` listing: it discovers
RETIRED PUBREL names from their ownership records on the in-flight walk, which stops after
handing on 128 of them, so a pass costs at most the walk's 512 record reads and 128
session reads and consumer lookups (plus a delete where a consumer stands). What grows is
the rotation: it covers the whole `$MQTT.inflight.` record population (the outcomes and
closures of every unretired scope, every ownership record, registers, markers), and every
RETIRED `$MQTT_out`
name costs one lookup per rotation for the life of the epoch, almost always NotFound. So
a consumer resurrected under a spent name waits up to one rotation, and a rotation grows
with history. Eventual visitation holds only for an append rate the pass can serve against
BOTH the record budget and the 128-name allowance: the walk samples the stream's last
sequence per pass, so appends that permanently outrun it keep the cursor chasing the tail.
Fairness against such an arrival rate is not claimed. The complete session-record walk the
other arms need is a separate per-pass cost on another population, also unbounded.

**Why this is accepted.** A leak is preferred to a loss, which is the same trade course E
took below. No bounded variant exists from the facts available: a dead generation with an
absent record and a live remote generation with an absent record are observationally
identical to this pass, and waiting longer does not distinguish them; only the authority's
standing does. No stream gains a `MaxAge` or a message limit for
this, because their bound is implemented by deleting the acknowledged payload.


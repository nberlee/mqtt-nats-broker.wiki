## Shared group durables are verified on resume, not assumed

The plain reconciliation above deliberately covers only plain filters: shared
subscriptions live in `SharedSubs` and their group durables have their own machinery
([issue #78](https://github.com/nberlee/mqtt-nats-broker/issues/78)). This section is it.

`processSharedJSConsumer` has three arms. A re-SUBSCRIBE with a live delivery subscription
refreshes the mutable per-subscription fields. A filter with **no resident `cons` entry**
joins: it creates the group durable, which proves it. A resident entry with no live
subscription — a session resume on a new connection — takes the resume arm, which must
not subscribe to the recorded deliver subject on the strength of a configuration
remembered from an earlier connection, because that proves nothing.

That is the ordinary same-broker reconnect, not an edge case. Shared consumer configs are
**never persisted** (`buildPersistedSessionLocked` skips every entry whose `DeliverGroup`
is non-empty, because `SharedSubs` is the sole authority), so a session rebuilt from its
record has no shared `cons` entry at all and takes the join path. A resident `cons` entry
therefore means the session object survived in this process. If the group durable has been
deleted meanwhile — the orphan sweep's grace window, an operator — an unverified resume
would tell the client Session Present = 1 and hand it a live subscription on a subject
nothing publishes to, silently.

**Two batched passes, around `processSubs`.** A pre-pass collects exactly the shared sids
with a resident entry — derivable before restoration runs, since the sid is the filter's
session key and the level-up companion follows the same rule `processSubs` applies — and
resolves them through `lookupConsumersMulti` in **bounded chunks** of
`mqttInflightLoadBatch`, the same cap every other resume-time batch here uses. The bound is
a correctness property, not tuning: a session's shared filter count is client-controlled,
each lookup carries its own timeout, and an indeterminate verdict refuses — so one
unbounded request would let a single lost response fail a large session closed on every
reconnect. For the same reason the **first** chunk-level failure stops the pass and marks
every unresolved target indeterminate rather than paying a timeout per remaining chunk:
one indeterminate filter already refuses the CONNECT, so continuing cannot rescue it, and
in the post-pass the stall would run while this connection's queue interest is already
installed and dropping QoS 0 deliveries. The resume arm then acts on its verdict
**before** subscribing, which keeps the join path's own rule that a group durable must not
deliver to a member until the join is proven.

A post-pass runs after `processSubs` returns, after its phase-sub sweep, and immediately
before the per-filter aggregation. It repeats the **full** classification rather than a
presence check, because a consumer can be deleted *or altered* between the two readings,
and it adopts the second one — a member-variable field may legitimately have moved. A
filter that regresses is marked failed and refused by the restore gate's existing
aggregation, so there is one refusal path rather than two.

**Four outcomes, and the distinctions are the mechanism.** *Present and canonical* adopts
a clone of the live configuration in place of the remembered one. *Present and not canonical*
refuses, and neither updates nor deletes: the durable may be serving other members, and a
configuration this broker would not have built is not one it may normalize on their behalf.
*Authoritatively absent* is **repairable** — the durable provably is not there, so the next
section recreates it and arbitrates the membership it is recreated into. *Indeterminate* —
a failed read, a reply carrying no consumer, a consumer carrying no configuration — refuses,
and is kept distinct from absence precisely because recreating on an unproven absence turns
one broker's transient error into a group-wide change. That distinction decides which
verdict may be acted on.

**Validation is whole-struct and closed by construction.** Every `ConsumerConfig` field
carries exactly one disposition, enforced by a reflection bijection, because a list of
fields worth checking cannot close a struct a dependency bump can extend — the same
reasoning the affine path records. Three fields are legitimately variable across members
and are bounded rather than ignored; two are server-normalized and compared against an
**expected value** rather than accepted from the live consumer, since copying `MaxDeliver`
would admit a durable that discards a delivery after one attempt; one, `Metadata`, is
server-**owned**, its content moving with the dependency, and is constrained instead by
requiring it to carry nothing but the three named server keys. A test measures the
normalized set against a real create, so the expected values are observed rather than
remembered.

**What this establishes is CONFIGURATION evidence, never OWNERSHIP evidence.** A present
canonical durable does not prove this broker still owns the membership the restore is keyed
on. That is a separate fact needing a separate instrument, and the next section is it: on
the CONNECT path every restoration of shared interest — whether it created, repaired or
merely adopted — now proves ownership with a classified record write before the CONNACK. On
the **live SUBSCRIBE** path is arbitrated by its own packet-scoped gate and the same
classified proof
([issue #80](https://github.com/nberlee/mqtt-nats-broker/issues/80), below).

The window is narrowed, not closed: `CONSUMER.DELETE` and `CONSUMER.CREATE` are
unconditioned, so a durable deleted or altered after the post-pass gets no further check on
that CONNECT. Self-repair now exists for exactly one verdict — an authoritative absence is
recreated — while a non-canonical or unreadable durable still goes on refusing until the
condition clears by any means. All of it is recorded in `docs/CONFORMANCE.md`.

A record carrying a shared group consumer configuration in `Cons` is a shape this broker
never writes, and is **refused** at every ingress that reads one rather than accommodated:
the CONNECT restore prologue, record-driven expiry, the session-expiry sweep, the
orphan-consumer sweep, and the shared record validator. The same refusal meets a record whose
`shared_subs` values are the pre-transfer numeric QoS rather than a membership carrying
acquisition references. The refusals divide by what each one protects. The two **expiry**
paths would claim, rewrite and delete the record, normalizing a format nothing here
understands, so they refuse to act on it — the session-expiry sweep only once the record is
otherwise eligible for expiry processing, since a zero or never-expiring interval ends that
pass before the shape is reached. The **delete-by-absence** reader decides what to destroy
from the absence of a reference across the whole record set, so for it a partial view must
never be reported as a complete one: the orphan-consumer sweep **aborts** its pass rather
than skipping. (A group durable's deletion is authorized by the group record's arbitrated
count, not by a scan: "A group durable is held by arbitration, not counted by a scan",
below.)


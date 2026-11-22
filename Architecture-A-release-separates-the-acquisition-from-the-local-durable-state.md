## A release separates the acquisition from the local durable state

A release has two different targets with two different rules, because "this acquisition is
released" and "this session still reaches the consumer" are different facts. Every removed
ACQUISITION gets a verdict and exactly one execution, whether or not another of this
session's keys still reaches the same consumer: `$share/g/foo.>` and `$share/g/foo` hold TWO
acquisitions on the parent group, and unsubscribing either releases its own and leaves the
count at 1. LOCAL DURABLE STATE — this session's delivery subscription, pending state and
ack-budget charge for a physical consumer — is released only when no SURVIVING key reaches
that consumer, the
[issue #84](https://github.com/nberlee/mqtt-nats-broker/issues/84)/
[issue #85](https://github.com/nberlee/mqtt-nats-broker/issues/85)
surviving-membership property, unchanged in meaning: it decides
the close/purge/refund/unsubscribe half and decides nothing about acquisitions.

**Three dispositions per group consumer, therefore, not two.** Own-held: discharge
nothing locally and delete nothing — the pending purge, the ack-budget refund and the
unsubscribe are all whole-durable, so acting would silently stop a live subscription
delivering — while the leaving key's acquisition on it is released all the same. Held by
another session's acquisition, or the release withheld (a group record that cannot be
read leaves the verdict standing for a later executor): discharge this session's own
state, the consumer stands. Sole holder: both, the incarnation retiring and its consumer
deleted. The overlap that makes this real is deterministic rather than exotic — a
multi-level key acquires a second group consumer for its level-up parent, and that parent
IS the consumer of the plain filter one level up, so `$share/g/foo.>` and `$share/g/foo`
share a durable.

**`sess.cons` is not the authority for what a failed filter must release.**
`addJSConsToSess` runs only once a whole filter has succeeded, so the join a FAILING
filter made has no resident config — while its `MaxAckPending` charge, its pending
deliveries and its deliver-subject subscription are all already real. Everything a shared
key joins is derived instead from the key's membership — its own acquisition references —
through the one derivation `mqttSharedGroupNamesFor`, which is also what
`mqttSharedDurablesFor` and `mqttSharedOwnsDurable` project rather than re-deriving. The
release then takes `(durable, deliverSubject)` for the local half, and the consumer's
fate is the group record's count, executed from the verdicts the compensating write made
durable, so no path can reach a `CONSUMER.DELETE` except through a released acquisition.

**The same keying applies to the pre-save delivery barrier**, and there the ownership test
must
EXCLUDE the key being released: the barrier is lowered before the membership removal, so the
doomed key is still present and counting it would make every closure suppress itself. Two
independent fences protect a live membership from a release it never owed — that
exclusion, and
the rule that a rollback which RESTORES a membership registers no landed release at all.

**The fence is a PROPERTY over the membership that survives the operation, not a rule per
caller**
([issue #84](https://github.com/nberlee/mqtt-nats-broker/issues/84),
[issue #85](https://github.com/nberlee/mqtt-nats-broker/issues/85)):
an enumeration of callers is the defect, not the sites. The question is always the same —
*does
a membership that SURVIVES this operation still reach this durable?* — and only the membership
it is asked of differs. `mqttSharedSurvivors` is that membership, and every operation supplies
its own as an explicit immutable set of keys:

| Operation | Its surviving membership |
|---|---|
| UNSUBSCRIBE, staging half | the live map **minus the packet's whole doomed set** — the removals have not been applied yet, and one packet can leave BOTH overlapping filters, so excluding only the key in hand lets each protect the other |
| UNSUBSCRIBE, commit half | the live map as it stands: `sess.update` has already applied the removals, so it IS the surviving membership |
| a failed shared filter's release, both halves | the live map; the compensating removal is already durable |
| a SUBSCRIBE packet's rollback, both halves | the **pre-packet snapshot** — a historical value, because the live map still names the very key being rolled back |

Passing the membership is what keeps the last row honest. An exclusion-list API would encode
the UNSUBSCRIBE's ordering rather than the invariant, and would misdescribe a rollback whose
authority is a snapshot. The set is built under `sess.mu` and immutable thereafter; what keeps
it TRUE once the lock is released is the session's **ownership gate**, which every production
route holds. That truth is LOCAL to this session — it says nothing about another broker, and
the non-snapshot join/delete race and the same-client-ID skip are untouched by it.

**Two sites are vacuous rather than exempt**, and the difference matters because only
one of
them owes anything. The 3.1.1 forced leave removes EVERY shared membership and teardown runs
after `sharedSubs` is niled, so no key survives at either and the whole-durable release is
always owed. Teardown carries nothing further.

**The forced leave's own target derivation.** It uses **two authorities, for two different
obligations**:

| Obligation | Authority | What only it can see |
|---|---|---|
| the doomed configs, and the CANDIDATES for a consumer release | the membership keys **plus** the `cons` entries | a membership with no config (every record-restored resume), and a config no surviving key names |
| the pending-state purge | the **pending maps** — `cpending`, `deferred`, `srcAckOwed`, filtered by the shared durable prefix | pending state named by *neither* structural view |

For this caller the two questions
[issue #85](https://github.com/nberlee/mqtt-nats-broker/issues/85) separates —
is this config doomed, is this
durable owed
a release — **collapse**, because every membership is going, so nothing local survives
to hold
anything. That is what licenses one candidate set here where UNSUBSCRIBE needs a
surviving-key fence. But a target found **only** through the pending maps is purged and
**never deleted**: pending state is not an acquisition, and only the release of a group's
last acquisition — the group record's count reaching zero — authorizes a `CONSUMER.DELETE`.

The pending derivation runs at **both** halves, not just the commit. The write that
removes the
membership is the write that must also say "these allocations were never transmitted",
so a
pending-only durable's verdict has to be staged with the rest; left to the commit, a
crash in
between would leave a live register with no cancellation recorded and **no membership
able to
trigger another leave**, and recovery would reserve its identifier indefinitely. `srcAckOwed`
retirements stay exempt from voiding, for the reason `voidRegistrationsLocked` already
gives: the source-side retirement suppresses a completed payload, while
[issue #94](https://github.com/nberlee/mqtt-nats-broker/issues/94)'s associated
slot remains the packet identifier's whole-life owner until PUBCOMP. Voiding either fact
would re-offer a completed payload as a QoS 2 duplicate or free an identifier the client
still holds.

**"This config is doomed" and "this durable is owed a release" are different
questions**, and
the second does not imply the first. A multi-level key's level-up companion has its own
`sess.cons` entry but shares its durable with the plain filter one level up: when the
multi-level key leaves alone, that durable is NOT owed, yet the companion's config must still
go or it outlives the membership with nothing left to reach it by. So an UNSUBSCRIBE's commit
half is three operations — remove the doomed keys' configs unconditionally, compute the owed
targets, then sweep every remaining config naming an owed durable and release it.

**Nothing may discriminate a shared sid from a plain one lexically**, and that includes a
rollback deciding whether a raw subscription predates its packet: both membership snapshots
are consulted, because the two keyspaces are disjoint by construction and a prefix test
misfiles a plain filter that merely looks shared.

`mqttToNATSSubjectConversion` encodes a literal `.` as `//`, so the ordinary plain filter
`$share.foo` has the sid `$share//foo` and satisfies a `$share/` prefix test. The authorities
are `f.shared`, set at parse time, and `cc.DeliverGroup` on a resident config. A plain
UNSUBSCRIBE therefore routes through the same deferred plain-consumer teardown a QoS downgrade
uses.

**An ungated `CONSUMER.DELETE` on a shared durable is prevented three times over, and the
three are REDUNDANT WITH EACH OTHER.** The commit half removes the doomed shared configs
before the plain loop runs, so a shared sid reaching that loop finds no config; `f.shared`
dispatches away from it; and the plain accessor refuses a config carrying a `DeliverGroup`.
Removing any ONE changes no observable behaviour, so none of the three is individually pinned
by a test; only removing all three together produces the failure, which is what the paired
mutation demonstrates. That establishes the conjunction and nothing finer — **it does not
license removing any one of them**, and a change that drops one would be invisible to this
suite rather than proven harmless.


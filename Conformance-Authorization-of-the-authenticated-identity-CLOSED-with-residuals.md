### Authorization of the authenticated identity — CLOSED, with residuals

[issue #81](https://github.com/nberlee/mqtt-nats-broker/issues/81),
[issue #82](https://github.com/nberlee/mqtt-nats-broker/issues/82) and
[issue #83](https://github.com/nberlee/mqtt-nats-broker/issues/83) are closed: the broker
asks for the authenticated identity's NATS account and permissions on the client's own
connection, with `$SYS.REQ.USER.INFO`. The mechanism is in `docs/ARCHITECTURE.md`, "Auth
passthrough"; what follows is only what the broker still does not promise.

A publish the account denies is not stored in `$MQTT_msgs`, not retained, not held for QoS
2 and not acknowledged as success; credentials from another NATS account do not
authenticate; and a wildcard subscription overlapping a narrower subscribe deny does not
receive QoS 1/2, retained or affine shared QoS 2 deliveries on the denied subject.

**Residual 1 — the permission snapshot is taken at CONNECT and never
refreshed.** An ACL changed while a client is connected is enforced immediately
on the routes NATS owns (QoS 0 on a user topic, and SUBSCRIBE admission) and
only after the client reconnects on the service-owned routes (QoS 1/2 delivery,
retained replay, and every durable store). There is no NATS notification for a
permission change, and polling would put a round trip on every delivery while
still not being atomic with a later service publish. Bounded instead by the
connection: the snapshot dies with the per-client NATS connection.

**Residual 2 — an MQTT connection does not survive a per-client NATS
disconnect.** Because the snapshot's validity is the connection's validity, a
disconnect or close on the per-client connection closes the MQTT socket. A
transient NATS outage therefore disconnects MQTT clients that would previously
have stayed connected. This is deliberate and it is the fail-closed direction:
before, such a client stayed connected with its QoS 0 traffic silently broken
and its cached rights still authorizing durable stores.

**Residual 3 — an MQTT 3.1.1 publisher is not told why.** 3.1.1 has no
per-publish refusal code. [3.3.5.2] permits either a positive acknowledgement or
closing the network connection; the broker closes the connection, so the client
learns that something was refused but not which publication or why. MQTT 5
clients get PUBACK/PUBREC reason 0x87 with a reason string. Note this
deliberately differs from the reserved-`$MQTT.>` refusal, which still answers a
3.1.1 client with a success-shaped acknowledgement; both are legal, and matching
that behaviour here would have preserved the very outcome
[issue #81](https://github.com/nberlee/mqtt-nats-broker/issues/81) reported.

**Residual 4 — the security principal is account plus client ID.** Any
credentials valid in the account may resume any session in it by presenting its
client ID, and a QoS 2 exchange held under one identity is completed under
whatever identity presents the PUBREL. MQTT 5 [4.3.3] / [5.4.2] recommends
authorizing access to the Client Identifier itself; doing so would require
persisting the authenticated identity with the session, which the compatibility
boundary in `docs/ARCHITECTURE.md` rules out. Stated rather than enforced.

**Not a residual, two deployment requirements - and the second is UNCHECKABLE.**
The MQTT identity must be able to publish `$SYS.REQ.USER.INFO` (a blanket publish
deny on `$SYS.>` refuses every CONNECT and cannot be carved back with an allow,
because NATS evaluates deny before allow). It must also be **denied publish on
`$MQTT.>`**, and the broker cannot verify that: the identity reply is an unsigned
account subject whose request is observable to an account subscriber, so a
principal able to publish there can answer for any client, and every test of the
claimed permissions is one that forger controls. The deny is therefore a security
prerequisite of auth passthrough, not an enforced invariant. It is the same deny
the reserved namespace has always required, and for a stronger reason: such a
principal can already forge session records directly. See `docs/ARCHITECTURE.md`,
"Auth passthrough".

**A third deployment requirement, corrected 2026-10-24: deny the JetStream API.** The
MQTT identity must also be denied publish and subscribe on `$JS.>` (and, as default
isolation, `$KV.>` and `$O.>`). An MQTT topic maps onto a NATS subject, so an anonymous
client publishing to `$JS/API/STREAM/DELETE/$MQTT_sess` sends a stream DELETE as the
default user; through the previously recommended ACL, which denied only `$MQTT.>`, that
deleted the broker's session stream (witnessed in external and embedded mode). The
recommended ACL (`test/conformance/nats.conf`) and the embedded image's configuration
now deny all four prefixes, and `cmd/mqtt-nats-broker/deployment_acl_test.go` checks
every shipped ACL and the attack itself. A corrected recommendation, not a residual: a
deployment that copied the earlier ACL must add the denies. Administrative services an
operator exposes under other names (imports, subject mappings) are theirs to deny.

**Not a residual, a mode.** With `-auth-passthrough=false` there is no
per-client identity, so no per-client enforcement exists: every client acts as
the service identity. The mode assumes that credential is trusted and suitably
privileged.

**Not a residual since
[issue #65](https://github.com/nberlee/mqtt-nats-broker/issues/65): a refused
CONNECT is told which refusal it was.** Every
refusal above writes a CONNACK before the close, at both protocol versions: 0x05 / 0x86
for a credential the server refused, 0x05 / 0x87 for an identity the broker will not admit
(or a refused default credential when the client sent no user name), and 0x03 / 0x88 when
admission could not be completed (`docs/ARCHITECTURE.md`, "A refused CONNECT is told which
refusal it was"). This discloses the failure stage to a peer that has not authenticated,
which 5.0's non-normative text advises against and both versions permit; it is chosen. Two
limits remain. A per-client connection that dropped during discovery may close the socket
before the CONNACK is written, and the client then sees a bare close. And a client denied
publish on `$SYS.REQ.USER.INFO` gets no answer to its identity request, so a deployment that
denies it is refused as server-unavailable, not as not-authorized.

**Residual 6 - a denied QoS 2 PUBLISH costs one JetStream read.** MQTT transfers
ownership of a message at PUBREC, so a later PUBLISH on the same packet
identifier must be answered from the existing exchange whatever subject it names.
The broker therefore cannot refuse a denied QoS 2 subject without first reading
that identifier's hold to see whether an accepted exchange is there. An
authenticated but publish-denied client can drive one bounded read per such
packet. It is one read, no write and no retry, and it requires valid credentials.
A session-scoped occupancy cache would remove it and is deliberately not built:
it would be a second source of truth about which identifiers are occupied.

**Residual 7 - the account check is a check, not a transaction, and this is a
CLASS rather than one window.** Every gate, guard and Will discharge requires the
service connection to be bound to the account the identity was discovered
against, and the check is repeated immediately before each durable write - the
`$MQTT_msgs` store, the retained store, the derived Sparkplug publication and the
QoS 2 hold CAS. None of those checks is atomic with the write it guards, and
there is more than one layer that can hold a write in between:

- nats.go's reconnect buffer on the service connection, which holds a publish
  across a reconnect;
- the JSA send queue (`mqttJSA.sendq`), which is drained later by the internal
  service client and carries no record of the account that authorized each entry;
- the per-client connections' own reconnect buffers, which can hold a live
  fan-out (not durable state) across a reauthentication.

So a write authorized against one account can, in principle, be emitted after the
service connection has come back bound to a different one. Closing that
absolutely needs the authorized account carried through the transport and checked
at the socket, which is a transport change this item did not take. It is filed as
[issue #87](https://github.com/nberlee/mqtt-nats-broker/issues/87) in
`docs/ROADMAP.md` §8, with the stopping rule stated there.

**Residual 8 - a Will can still be lost when its authorized account is
unavailable, but only in the cases named here.** A Will refused because
`deliverWillRecord`'s account fence cannot establish the destination is now
RETAINED in memory and published when that same account returns
(`will_blip_retry.go`), so an ordinary NATS blip does not destroy it: an outage is
an UNKNOWN, and answering it the way a DENY is answered destroys a Will the client
was entitled to.

What remains lost, and each of these is a deliberate bound rather than an
oversight:

- **A broker restart or shutdown.** The retention is in memory, and it cannot be
  otherwise: the only durable park is `$MQTT_willq`, which is exactly what is
  unreachable while the service connection is down. Shutdown reports every Will it
  is still holding at error level rather than publishing it, because the
  destination is still unestablished and publishing into an account nobody has
  re-identified is the failure that would be worse.
- **The capacity bound.** A broker holds at most `mqttOwedWillMaxBytes` of Wills
  across an outage; beyond that the Will is refused and the loss is logged with a
  running count. A byte bound rather than a count, because the cost is the
  payloads.
- **An account that never comes back.** A Will whose account is replaced rather
  than restored stays parked and is never published into the new one. It is
  released at shutdown with a log line.
- **A delayed Will whose enqueue could not reach `$MQTT_willq` at all.** Narrowed:
  an enqueue refused because the service account is unestablished, or is not the
  one the Will was authorized against, is now RETAINED and its ENQUEUE
  re-attempted when that account returns (`will_delayed_retry.go`) — it is not
  published, because publishing a delayed Will skips the anchor's arbitration and
  a still-future one would go out before its deadline. It carries the original
  `FireAt` and an immutable `WillID` (its anchor's token), so every re-attempt is the
  same create-only CAS. What is still lost here: a broker restart or shutdown, its
  own separate capacity bound, and an account that never returns — the same three
  bounds as above, on a separate queue with its own budget so a delayed backlog
  cannot starve the immediate one. A possibly-landed entry so lost keeps its anchor
  (see "A Will anchor whose disposition is lost pins its lifecycle").

Only the fence's own refusal is retried. A generic delivery error is not, because
it can follow a partial effect - a fan-out that reached some subscribers, a store
that landed - and re-attempting it would duplicate that. Such a Will is reported
as lost rather than retried.

**The delayed enqueue classifies by EXIT, not by error value, and that distinction
is what keeps this safe.** An attempt whose store retries are exhausted and whose
immediate-publish fail-safe then refuses the destination returns the SAME sentinel
a pre-effect refusal does - but its create may already have landed, so it is
TERMINAL rather than retainable. Retaining on the error value would re-attempt an
obligation that may already be durable and write a second record for one Will.

**Two exits still publish a delayed Will without arbitration, and both are
pre-existing.** `enqueueDelayedWill`'s fail-safe publishes when the record is
refused by its own writer validation, and when the store attempts are exhausted
without confirming. The Will Delay is sacrificed rather than the Will, deliberately,
because the record is UNCONFIRMED and not proven absent. The cost is four things,
not one: the sacrificed delay, the bypassed suppression arbitration, a possible
DUPLICATE publication where a record did land, and a possible delivery failure.
Anchoring the deadline to the close and routing every parked delayed Will through
the outbox send MORE expired actions down that path, so the population widens even
though the mechanism is untouched. The writer-validation exit is an invariant
assert no production caller can reach - every one supplies valid generated
identities, the startup-validated stream epoch and a nonzero session baseline -
though tests reach it deliberately.

**A degraded suppression boundary when an owed Will has no close observation.** The
Will Delay is measured from the observed close. A Will that reaches a producer OWED
but with no observation recorded is an invariant violation; it is enqueued with its
delay measured from that moment and the violation is logged, rather than being
discarded. Suppression-boundary correctness is then lost both ways (an acceptance in
`[trueFireAt, now)` can wrongly suppress, and one in `[now, trueFireAt)` would
wrongly fail to), and the true boundary
cannot be reconstructed from a state that never recorded it. The producers enqueue such
a Will as **due now** rather than restarting its delay: it is already owed, so a fresh
full delay would hand back a suppression window it has already spent.

**The close-to-observation interval is not bounded.** The Will Delay runs from the
observed close, which removes the teardown gap that used to sit inside the deadline —
the session gate, a clean-session discard and two JetStream round trips. It does **not**
bound how long the close takes to be observed. Closing the socket ends a failed write
but does not bound the read loop's outstanding packet work (it processes packet data
before handling the read error), and it interrupts neither a gate wait nor a JetStream
operation inside packet processing. So **deadline correctness is not delivery
promptness**: this removes a restarted delay and a wrong suppression boundary, and
bounds neither teardown latency before the enqueue nor publisher blocking after it. The
write deadline does not cover this interval.

**Whole-second truncation against the session expiry deadline.** The close stamps that
date session expiry are whole seconds while `FireAt` is nanoseconds. Expiry is dated
conservatively from the stamp (`mqttSessionExpiryDeadline`: stamp + interval + 1 s), so
a deadline derived from it is never before the true close plus the interval and can no
longer precede a capped `FireAt`; what remains is the extra second, stated with session
expiry below.

**A takeover no longer destroys an owed-delayed Will; what it leaves.** The takeover tail
consumes an owed-delayed Will into the outbox (`mqttSettleWillOnTakeover`), so a delay
that had already run out is published and a reconnect within it suppresses through the
Will's anchor. Three limits remain, all pre-existing in kind:

- *Between the take and a confirmed create the Will is in memory only.* A crash in that
  interval loses it, as it does for every delayed Will between its consumption and its
  enqueue; and the enqueue's two fail-safe exits still publish without the delay, as
  residual 8 states.
- *An earlier connection's parked action outranks this connection's lifetime.* When a
  connection closes under an unresolved write onto a session that already carries a
  parked action of an EARLIER connection (a drain-timeout repark followed by a resume),
  the first action keeps its deadlines. This connection's Will is now discharged from
  its own baseline (`parkClose`'s occupied outcome) where it used to be taken and dropped,
  but its lifetime obligations — the disconnect stamp and the expiry it would have
  parked — are still not recorded.
- *[issue #127](https://github.com/nberlee/mqtt-nats-broker/issues/127): a
  disposal that meets both a parked action and a live client completes one of
  the two Wills.* `disposeCaptured` and `disposeForeignStateLocked` share one selection,
  keyed by the licence: a licensed disposal with a live client settles the live Will and
  leaves the parked action's Will undischarged; otherwise the parked action is discharged
  and the live client's Will is left unconsumed. Both Wills are owed. Reachable through the
  same drain-timeout repark and resume; T1b reaches `disposeCaptured`. Accepted as a
  residual, not a roadmap item: a fix needs `mqttForeignDisposition` to carry and complete
  both obligations, with `applyWill` and the disposal fixtures reworked.

**Residual 9 - an affine QoS 2 copy whose group cannot be derived is withheld at
a bounded rate, not disposed of.** The affine delivery guard recovers its queue
from the claim's group durable, because its own subscription carries none. A
durable this broker did not generate leaves the guard unable to say whether the
delivery is denied - and an unknown is not a denial, so the copy is refused
WITHOUT being acknowledged rather than consumed on a verdict that was never
reached. A permanently malformed claim therefore redelivers indefinitely, paced
by the existing refusal backoff. Withholding is the fail-closed direction;
acknowledging would destroy a message no one judged.

**Residual 10 - a delayed Will whose account never comes back accumulates.**
`deliverWillRecord` refuses a record whose `Account` is not the one the service
connection is currently bound to, and leaves it in `$MQTT_willq` rather than
finalizing it, so that a broker pointed back at the original account still fires
it. The cost of that choice is the case where it never is: an operator who
permanently repoints the service credential at a different account leaves every
record authorized against the old one retrying for as long as the stream keeps it.
Nothing publishes them and nothing deletes them. Dropping them instead is the
alternative, and it is worse in the direction that matters - it discards a Will
the client was entitled to have published, for what may be a transient
misconfiguration. There is no legacy-record case here: every writer in the tree
stamps the account it was authorized against, so a mismatch is a live operational
change and not a persisted shape from an earlier build. See the compatibility
boundary in `docs/ARCHITECTURE.md`.

**Residual 12 - two of the four Will discharge sites read the authorization
decision without a fixture that proves it.** The decision is captured at CONNECT
and read at four sites: the immediate path, the delayed-outbox gate, the
lost-session-gate route (`mqttPublishOwedWill`), and the uncertainty-parked gate
in `sess_uncertain.go`. A per-site mutation census - forcing each site's verdict
to `true` in turn and running the whole suite, tagged and untagged - establishes
which of those reads are load-bearing in test and which are only asserted in
prose. The immediate site and the delayed-outbox site each fail their paired
fixture under that mutation. **The other two survive it**, so for those two the
claim rests on reading the code, not on a falsifiable test. Both are the same
one-line read of the same captured flag, and reaching them needs a record-derived
eviction or a session-record ambiguity respectively - neither drivable from a
connection. Filed as
[issue #88](https://github.com/nberlee/mqtt-nats-broker/issues/88) in `docs/ROADMAP.md`.

**Residual 11 - a group message offered to a denied member has no delivery deadline
while that member stays in the group.** A group message offered to a member the
account denies is handed back paced, on the delivery-count backoff, because a sole
denied member otherwise loops against `MaxDeliver` of -1. The cost is on the other
side of that trade. Each re-offer selects a queue member without consulting its MQTT
ACL - nats-server starts from a random member - so selecting a denied member again
costs another paced refusal, and the next gap is longer. With one allowed and one
denied member, the number of offers until the allowed member is selected is
geometric: two on average, with no finite guaranteed delivery deadline. The 30s cap
limits each refusal delay, not the total wait. A member who joins after the backoff
has grown is not woken by the join, and waking the consumer would not remove the
wait either, since a woken offer still selects at random. An isolated run observed
an allowed member that joined at about 3s receive the message at 81.1s, on delivery
11; that is an instance, not a bound. Nothing is lost - the message stays
unacknowledged and keeps being offered. Once the denied members have left and an
allowed member remains, the next offer goes to an allowed member, but a refusal delay
already scheduled still runs first, so that offer can itself be up to the cap away.
Upstream NATS avoids this by filtering denied queue members before selection, which
this broker cannot do because the selection happens on the service connection.

**Residual 13 - a starting broker's JetStream account-info reply was observable on
`_INBOX`. CLOSED 2026-10-20.** The service connection carries
`CustomInboxPrefix("$MQTT.inbox")`, so the startup `AccountInfo` probe's reply arrives
under the reserved namespace, which the broker refuses for MQTT subscriptions and
publications and the recommended client ACL denies in both directions; the mechanism is
stated in `docs/ARCHITECTURE.md`.


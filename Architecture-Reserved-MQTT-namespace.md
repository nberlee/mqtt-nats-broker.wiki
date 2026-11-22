## Reserved `$MQTT.>` namespace

MQTT topics map to NATS subjects by swapping the separators: `/` becomes `.`, so
`foo/bar` is published as `foo.bar` and read back as `foo/bar`. MQTT wildcards
map the same way (`+` to `*`, `#` to `>`).

The broker reserves `$MQTT.>` for its own state, and that state moves as ordinary
NATS traffic on those subjects:

| Subject | Contents |
|---|---|
| `$MQTT.msgs.<subject>` | every QoS 1/2 message (the `$MQTT_msgs` stream) |
| `$MQTT.rmsgs.<subject>` | every retained message |
| `$MQTT.sess.[<domain>.]<hash>` | session records |
| `$MQTT.JSA.<run id>.<kind>.<nuid>` | JetStream API replies; the run id is one token, so the kind's position is fixed |
| `$MQTT.inbox.<...>` | replies to requests the NATS client library makes on the service connection (the startup JetStream probe) |
| `$MQTT.uinfo.<nuid>` | replies to auth passthrough's identity requests, collected on the service connection |
| `$MQTT.willq.[<domain>.]<hash>.<will id>` | delayed-Will outbox |
| `$MQTT.qos2.in.<hash>.<gen>.<pi>[.rel]`, `$MQTT.out.pubrel.<hash>.<gen>`, `$MQTT.out.q2.<hash>.<gen>.<claim>.<nonce>` | inbound QoS 2 move state and its release claim, outbound PUBREL state, and session-affine shared QoS 2 copies |
| `$MQTT.qos2.assign.<group-durable>.<seq>` | shared-subscription QoS 2 assignment claims |
| `$MQTT.inflight.<hash>.<gen>.<pi>` | outbound in-flight registers: the durable identity of a started QoS 1/2 delivery |
| `$MQTT.inflight.<hash>.<gen>.<pi>.unsent` | the sibling **unsent marker**: present ⇔ nothing transmitted under this identifier yet, so the outgoing DUP flag derives from its absence ([issue #76](https://github.com/nberlee/mqtt-nats-broker/issues/76)) |
| `$MQTT.shared.grp.<qkey>`, `$MQTT.shared.shl.<hash>.<gen>` | the shared-group **group record** (live incarnation, holder count, retiring incarnations), never deleted within the recovery epoch, and the per-generation **acquisition ledger** (acquisitions held, tenure, seal), created by the generation's first acquisition and purged when the generation retires |
| `$MQTT.inflight.ob.<class>.<...>` | the outbound obligation authority's records, one class token each (`auth`, `lreg`, `closed`, `txn`, `cert`, `shard`, `root`, `led`, `duty`, `own`, `done`, `rel`, `res`, `pay`, `chunk`, `rdy`, `xch`, `act`) |
| `$MQTT.sub.<nuid>`, `$MQTT.sub.<run id>.rmsgs.<g>`, `$MQTT.sub.<run id>.sessw`, `$MQTT.deliver.pubrel.<hash>.<gen>`, `$MQTT.deliver.q2.<hash>.<gen>`, `$MQTT.qsub.<qkey>_<inc>` | delivery subjects, all on the service connection: per-subscription, the retained observer, the session-record watch, PUBREL, affine shared QoS 2, and a shared group's (one token after `qsub.`, whatever the incarnation) |

The table describes the families; it is not the permission contract, which grants or
denies `$MQTT.>` whole (see "The permission contract"), and no test proves it complete.

Anything able to read `$MQTT.msgs.>` reads every QoS 1/2 message in the account,
so the namespace is closed on every path a client can reach:

- **PUBLISH** into it is always dropped. MQTT 5.0 QoS 1/2 gets reason `0x87`
  (Not authorized) in the PUBACK/PUBREC. **MQTT 3.1.1 QoS 1/2 gets an ordinary
  success PUBACK/PUBREC**, because 3.1.1 has no reason codes -- the message is
  still discarded, and the broker logs a warning, but a 3.1.1 publisher cannot
  tell. QoS 0 is dropped silently in both versions.
- **SUBSCRIBE** to it is rejected with SUBACK `0x80` in both versions (5.0 also
  carries a reason string). This covers the whole prefix, not just the delivery
  subjects: a wildcard filter such as `#` already cannot match a `$`-topic
  ([MQTT-4.7.2-1]), but an explicit `$MQTT/msgs/#` filter is not "reserved" by
  that rule and would otherwise be honoured. A session **record** carrying such a
  filter is **refused** at the restore boundary instead: only a development broker
  predating this deny could have written one, there is no released persisted-state
  contract to migrate from, and the CONNECT fails closed before anything derives a
  consumer name from the record or rewrites it. The refusal names the offending
  key and tells the operator to stop the account's brokers and recreate the
  broker-owned `$MQTT_*` streams. It deliberately offers no work-around: moving the
  client to another ID would leave this record and its consumers behind, and for the
  generationless shape below nothing would ever reclaim them. A clean-start
  CONNECT is refused too, because its discard would delete the record's consumers,
  which is the same migration under another name. The record itself is not
  quarantined: with a valid generation it is still expired and reaped as ordinary
  state. The realistic record has **no** generation — this deny predates
  generation-scoped naming, so a broker old enough to have written a reserved
  membership wrote no `gen` either — and such a record is reclaimed by nothing until
  the streams are recreated (see the teardown section). The reserved check therefore
  runs *before* the generation check, so the operator is told which key is at fault
  rather than only that the generation is missing.
- **Will topics** in the namespace are rejected at CONNECT: `0x05` in 3.1.1,
  `0x87` in 5.0. A Will never passes through the PUBLISH path, and a *delayed*
  Will is replayed from the outbox over the service connection where the client's
  own NATS permissions no longer apply, so it is refused up front.

### Recommended NATS permissions

The permissions are the permission contract's (see "The permission contract"): every
MQTT identity denied `$MQTT.>`, `$JS.>`, `$KV.>` and `$O.>` in both directions, with no
response permissions, and the service identity granted the namespace, the JetStream API
and the acknowledgements.

Both layers are required and neither is redundant. The broker's own checks bind
anything speaking MQTT; the ACL is what binds someone who takes the same
credentials and connects to NATS directly. Under auth passthrough an MQTT client
holds real NATS credentials, so that is not a hypothetical.

The service account itself needs the whole prefix, including `$MQTT.inbox.>` for the
startup probe's reply; a service account denied it fails that probe and the broker does
not start. Under auth passthrough the prefix is all it subscribes to.

The service account also publishes every JetStream acknowledgement, under `$JS.ACK`. A
grant that is positional on the v1 layout (`$JS.ACK.$MQTT_msgs.>`) denies every
acknowledgement in the v2 layout, which inserts the domain and account-hash tokens before
the stream (see "JetStream behaviors this design depends on"), and the denial is silent:
the broker starts, deliveries flow, and nothing is ever acknowledged. `$JS.ACK.>` is the
simple sufficient grant; a positional one must cover both layouts.

This deny is safe because the broker creates its own delivery subscriptions
(`$MQTT.sub.>`, `$MQTT.deliver.>`, `$MQTT.qsub.>`) on the **service**
connection rather than on the per-client one. If they were on the client
connection this ACL would break QoS 2 delivery and retained replay, and NATS
evaluates deny before allow, so the three could not be carved back out. The
conformance environment (`test/conformance/nats.conf`) ships this ACL and grants the
service identity subscribe on `$MQTT.>` only, so the suite passing is what keeps that
separation honest, and `TestBrokerServesUnderThePermissionContract` witnesses it with
the exact grant.


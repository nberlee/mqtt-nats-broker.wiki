## Eclipse Paho interoperability suite ✅ runs; 26/27 pass, 1 baselined

The MQTT 5.0 suite (`client_test5.py`) is cloned at a pinned revision by
`test/conformance/run.sh` and driven by `test/conformance/paho_driver.py`, which
runs **one test method per process** under a `timeout` (several suite tests
busy-wait for their expected messages with no internal timeout and would
otherwise hang). The driver also sets the `host`/`port`/`topic_prefix` module
globals that the suite only assigns in its own `__main__`, not in `setData()`.

Of 27 tests, **26 pass**. The remaining 1 is baselined
(`test/conformance/baseline/paho.txt`) as deliberate, documented divergences —
CI gates on *new* failures only:

| Test | Why baselined |
|------|---------------|
| `test_subscribe_identifiers` | Spec-permitted delivery choice. The suite requires overlapping subscriptions on one client to arrive as a single PUBLISH carrying every matching Subscription Identifier; the broker delivers one PUBLISH per matching subscription (MQTT 5.0 [3.8.4], matching EMQX / Mosquitto 2.1+ / NATS). |

`test_subscribe_options` can fail on slow storage, where a retained message arrives after
the test's 1 s wait (see "The SUBSCRIBE-time replay has no arrival bound" under "Retained
delivery through the manifest";
[issue #156](https://github.com/nberlee/mqtt-nats-broker/issues/156)). It is not
baselined: it has not failed on CI's storage, and a baseline entry would hide a regression
there.

A test can also fail intermittently with a `TimeoutError` in `connect`, when a clean-start
CONNECT misses the suite's 0.3 s CONNACK read (see "CONNECT latency on an R1 file-backed
session stream" under "Known deviations";
[issue #183](https://github.com/nberlee/mqtt-nats-broker/issues/183)). It is not
baselined: the test is otherwise passing, and the failure is explained by an upstream
defect.

### Broker behavior fixed to pass this suite

- **Outbound flow control** (`test_flow_control1`): QoS 1/2 deliveries are throttled to
  the client's advertised Receive Maximum (JetStream `MaxAckPending` capped by
  `sess.rmax`), and a message withheld at the cap is **released promptly** when the client
  frees an in-flight slot. When a PUBACK / failed-PUBREC / PUBCOMP frees a slot, the
  broker NAKs the oldest withheld delivery on its JetStream ack subject
  (`sess.deferredNaksLocked` → `jsa.sendMsg(subj, AckNak)`), forcing JetStream to
  redeliver within milliseconds instead of after the consumer's AckWait (default 30 s).
  Ordering is preserved on THIS path (ascending stream sequence, Spec5 §4.6); the claim is
  about the withheld-delivery NAK, and it does **not** extend to the experimental affine
  shared-subscription path, where
  [issue #75](https://github.com/nberlee/mqtt-nats-broker/issues/75) records a parked
  same-topic ordering violation (see Known deviations) — and the redelivery is a first
  transmission (DUP=0, [MQTT-3.3.1-1]) since the withheld message was never sent. The same
  NAK path drains deferred deliveries on session resume (`resendPendingRedelivery`). A
  re-offer of a message the client has already been sent is never recorded as withheld,
  so it never takes a freed slot's NAK from a delivery waiting at the cap: that exchange
  is resent by the resume's replay, or after a restart or failover, whose rebuilt entry has
  no ack subject to NAK, at AckWait. A withheld source that is already past its exchange
  (acknowledged, being disposed of, or past PUBREC) can still take one NAK, whose re-offer
  goes to that exchange's owner and transmits nothing
  ([issue #162](https://github.com/nberlee/mqtt-nats-broker/issues/162)). Spec5
  [4.9]. Tests: `TestMQTTv5ReceiveMaximumPromptRelease` /
  `TestMQTTv5ReceiveMaximumPromptReleaseQoS2` (`internal/mqtt/mqtt_v5_test.go`).
- **Zero-payload JetStream ack/management delivery** (uncovered while fixing
  `test_flow_control1`): the JSA transport's payload-trim guard in
  `processInboundClientMsg` (`internal/mqtt/shim_engine.go`) applies to zero-length
  payloads too (`c.pa.size >= 0`), so an empty-payload message (a bare JetStream ack, or a
  `$JS.API.CONSUMER.DELETE` request) is published without the sendq drain loop's trailing
  `"\r\n"`. nats-server's `processAck` matches ack payloads exactly / by prefix with no
  default case, so a 2-byte `"\r\n"` would be silently ignored and the consumer's
  ack-pending slot never freed. This affects every `jsa.sendAck` /
  `jsa.sendMsg(subj, nil)` call site, not just flow control.
- **Deliver-subject interest flushed before SUBACK**: the JetStream consumer for a QoS 1/2
  subscription is created synchronously before SUBACK, and the post-Subscribe `Flush` in
  `processSub` (`internal/mqtt/shim_engine.go`) covers `$MQTT.sub.*` subscriptions on the
  deliver subject (`$MQTT.sub.<nuid>`) too, so SUBACK implies the subscription is
  deliverable; without it a publish arriving between SUBACK and interest registration
  missed the consumer's delivery attempt and waited out AckWait (30 s). (These internal
  delivery subjects live on the service connection rather than the per-client one, and the
  flush follows them — see
  [Reserved `$MQTT.>` namespace](Architecture-Reserved-MQTT-namespace#reserved-mqtt-namespace).) Regression
  test: `TestV5SubscribeThenImmediatePublish` (`internal/mqtt/v5_test.go`). The remaining
  pre-SUBACK race is closed by the subs barrier below.
- **QoS 1/2 publishes wait out in-flight SUBSCRIBEs** (`test_request_response`,
  `test_subscribe_options`): both tests race a publish against the second client's
  still-in-flight SUBSCRIBE (a suite bug makes their post-subscribe wait return
  instantly). The messages stream uses interest-based retention, so a message stored
  before the subscription's JetStream consumer registered interest is discarded outright
  by the stream — **permanently lost** to the new subscription (never delivered, not
  merely delayed; the store's PubAck even reports a normal sequence). No consumer
  start-position setting can fix this: the message is never stored. Instead, SUBSCRIBE
  processing (`processSubs`) holds an entry in a per-account barrier and the single QoS
  1/2 store site (`mqttInitiateMsgDeliveryJSA`) waits out every SUBSCRIBE in flight when
  it samples the barrier, before storing (`mqttSubsBarrier`,
  `internal/mqtt/sess_manager.go`), matching the effectively-synchronous subscription
  registration of in-memory brokers. A SUBSCRIBE that enters after the sample is not
  waited for: the publish preceded it, so it may miss this message, and it cannot extend
  the wait. A publish is only delayed while a SUBSCRIBE it sampled is still being
  processed; otherwise the barrier is a single uncontended mutex check. No elapsed-time
  bound is claimed: a wait lasts as long as the slowest sampled SUBSCRIBE's own JetStream
  work. Regression tests: `TestV5SubsBarrierHoldsAPublishUntilInterestExists`,
  `TestV5PublishWaitsOnlyForSubscribesItSampled` and
  `TestMQTTSubsBarrierWaitIgnoresLaterEntrants` (`internal/mqtt/v5_test.go`,
  `internal/mqtt/subs_barrier_test.go`).
- **Payload Format Indicator** (`test_payload_format`): a v5 PUBLISH/Will that
  declares PFI=1 but carries non-UTF-8 bytes is now rejected — PUBACK/PUBREC
  reason **0x99** (QoS 1/2), DISCONNECT 0x99 (QoS 0), CONNACK 0x99 (Will). See
  `mqttProcessPub` / `mqttParseConnect` in `internal/mqtt/publish_inbound.go` and
  `internal/mqtt/connect_process.go`.
- **QoS2 hold purge on session discard** (`test_payload_format`,
  `test_publication_expiry`): a force-disconnected session (e.g. `myclientid` flooded QoS2
  PUBLISHes past Receive Maximum in `test_flow_control2` and was disconnected with reason
  147) must not leave its `$MQTT_qos2in` dedup/hold entries behind (`MaxMsgsPer: 1`,
  `DiscardNew`): a later session for the same client ID would collide by Packet Identifier
  and could have a stale payload resurface on PUBREL. `sess.clear()`
  (`internal/mqtt/sess_clear.go`), the single funnel for every session-discard path, also
  destroys the discarded session's QoS2 hold entries: it enumerates the retiring
  incarnation's generation-scoped hold subjects and arbitrates each one, purging only
  where it wins the release claim. See "Inbound QoS 2 PUBREL is at-least-once across the
  unresolved move interval". Regression test: `TestSessionClearPurgesQoS2Hold`
  (`internal/mqtt/qos2_purge_test.go`).
- **Reconnect after a discard of many held QoS 2 exchanges** (`test_keepalive` after
  `test_flow_control2`, and the `cleanup()` CONNECTs of every test): a Clean Start
  CONNECT for a client ID whose previous connection is closing no longer waits for that
  connection's teardown. The close of a session that ends at close (Session Expiry 0)
  releases the client-ID gate as soon as its retirement is durably owned — Will action,
  drain, and the teardown claim batch with its discarding closure — and the successor
  displaces the marked record instead of finishing the teardown; the inbound QoS 2 hold
  walk and the rest of the reclamation run after the successor's CONNACK
  ([issue #155](https://github.com/nberlee/mqtt-nats-broker/issues/155); see ARCHITECTURE
  "A clean close releases the client-ID gate once its retirement is durably owned").
  **What remains:** the successor still waits for that durable prefix, a handful of
  JetStream writes, and for a finite or never-expiring predecessor's close bookkeeping.
  The wait is for the release and is
  bounded by the CONNECT's ownership deadline; past it a v5 client gets CONNACK 0x89 with
  the Reason String "session is still completing the previous connection's teardown" and
  a 3.1.1 client is closed. A client whose own CONNACK timeout is shorter than that
  prefix on its storage still times out. Regression tests:
  `TestMQTTCleanStartAnsweredDuringPredecessorTeardown`,
  `TestMQTTCleanStartRedrivesWhenPredecessorReleasesFirst`, `TestMQTTLockedSession`
  (`internal/mqtt/sess_teardown_gate_release_test.go`, `internal/mqtt/mqtt_test.go`).
- **Retained replay after acknowledged retained QoS 1** (`test_subscribe_options`, and the
  0.3 s CONNACK timeouts it cascaded into `test_unsubscribe` and `test_user_properties`):
  a retained acknowledgement installs no source owner, and every ordinary-source sink
  refuses empty coordinates in any shape, so a retained QoS 1 PUBACK cannot leave an
  attempt holding foreground authority and stalling the session's retained replay (see
  ARCHITECTURE "Retained delivery through the manifest
  ([issue #107](https://github.com/nberlee/mqtt-nats-broker/issues/107) 7c)"). No
  residual. Regression tests: `TestRetainedPubAckInstallsNoSourceOwner`
  (`internal/mqtt/outbound_retained_live_test.go`),
  `TestRetainedReplayTooLargeIsAbandonedQoS1`
  (`internal/mqtt/outbound_retained_abandon_test.go`) and
  `TestSourcelessCoordinatesAreRefusedAtEveryOrdinarySink`
  (`internal/mqtt/outbound_retained_sink_guard_test.go`).
- **Server Keep Alive** (`test_server_keep_alive`): configurable cap via
  `MQTTNB_KEEPALIVE_MAX` / `-keepalive-max` (0 = no override), advertised in
  CONNACK. The conformance environment sets it to 60.
- **Subscribe failure** (`test_subscribe_failure`): with auth passthrough, a NATS
  subscribe-permission denial is detected (a post-`Subscribe` `Flush` surfaces
  the violation in `LastError`) and returned as SUBACK **0x80**. The conformance
  NATS config (`test/conformance/nats.conf`) denies the `mqtt` user subscribe on
  `test.nosubscribe`. The SUBACK Reason String is kept concise: the interop
  client mis-parses multi-byte property-length varints, and a long reason string
  would trip it (its own bug, but concise reasons are good practice regardless).
- **Response Information**: `MQTTNB_RESPONSE_INFO` / `-response-info` supplies a
  CONNACK Response Information string when a client sets Request Response
  Information = 1 (spec MAY; off by default, not required by the suite).

### Running it locally

```sh
docker compose -f test/conformance/docker-compose.yml up --build -d
SUITES=paho BROKER_HOST=127.0.0.1 BROKER_PORT=1883 ./test/conformance/run.sh
```

The compose file wires auth passthrough + the deny ACL + `MQTTNB_KEEPALIVE_MAX=60`.
Note the service connection uses `MQTTNB_NATS_USER`/`MQTTNB_NATS_PASS` with a
credential-less `MQTTNB_NATS_URLS`: `DialClient` reuses that URL for every
per-client auth-passthrough dial, and a URL-embedded userinfo would override the
per-client credentials (nats.go `connectProto`), so all clients would inherit the
service's rights.


## Measuring the request paths

What an MQTT operation costs the JetStream boundary is measured, not estimated:
`make bench-jspaths` (`TestMQTTJetStreamPathCosts`, opt-in) runs connect, disconnect,
subscribe, publish (QoS 1, QoS 2, and a window of 32 outstanding deliveries), reconnect,
retained store and replay, session recovery (warm, and cold after a broker restart), one sweep
tick and a broker start, each on a fresh broker, against a standalone server and a three-node
cluster. The record of what it measured, and what changed because of it, is in
[issue #132](https://github.com/nberlee/mqtt-nats-broker/issues/132), "JetStream
path benchmark".

What the request costs add up to at a subscriber is measured separately: `make
bench-outbound` (`TestMQTTOutboundDeliveryThroughput`, opt-in) publishes a burst before
the subscribers read, so the whole burst is backlog, and reports per case the unique and
duplicate deliveries, the rate overall and per window of 50 first deliveries, the gaps,
the contention waits and the requests per delivery by record class (QoS 1 and QoS 2, one
and four subscribers, and delivery at rest after a burst; standalone and three-node). A
row counts only when every subscriber received every message with its first deliveries
in publish order (`TestMQTTOutboundDeliveryBenchOracleDiscriminates`); duplicates are
counted, not failed. The record is in
[issue #132](https://github.com/nberlee/mqtt-nats-broker/issues/132), "Outbound
delivery throughput".

Three instruments, because no one of them can see everything:

- **The request census** (`jetstream_request_census_test.go`) is a plain subscriber on
  `$JS.API.>`, `$MQTT.>` and `$JS.ACK.>` on the broker's node. It counts requests,
  publications, acknowledgements and replies by class, with their bytes, pairs each request
  with its unique reply subject (order-independently: a reply can reach it first), and needs
  nothing from the broker, so it measures any tree alike. It drains by a fence of its own
  that follows everything the server had routed to it once the broker's connection has
  flushed. It cannot tell a pipelined round from serial reads: they issue the same requests,
  and a request and its reply come from different publishers with no common order there.
- **The request observer** (`jsa.testObserveRequest`, per JSA instance, nil in production)
  sees every send in send order before it is published, and every reply on arrival and on
  delivery to its waiter. Depth (requests outstanding at once) and send-to-delivery latency
  come from it. **The reply hold** (`jsa.testHoldReply`) parks decoded replies without
  blocking the reply dispatcher and releases them exactly once; with the head of a round
  held, a pipelined implementation shows the whole round sent and a serial one shows one
  read. That is what the committed overlap tests assert, deterministically.
- **The server's API counter**, reported raw. It does not count successful message GETs (see
  "JetStream behaviors this design depends on"), so it is not reconcilable with the census.

No window opens before a broker start has finished its own work: the startup sweep pass
(`mqttOrphanSweepRuns`) and the claim loop's initial Will scan (a seam). An `idle` row,
a window with no operation, must read zero broker requests at the census and zero
adjusted requests at the server's counter; it is the accounting's self-check. Latency
and concurrency are reported per request class (verb and stream), since a window's
overall maximum is set by whichever round is widest.

A window closes only when the operation's asynchronous work has ended: tenure settlements
(a seam on `runTenureSettlement`), every resident session's custody (nothing running,
nothing owed) and exclusion reclaim, the initial Will scan after a start (a seam), and then
the broker's sender idle for longer than `mqttActionReconcileDelay` (the delay most deferred
continuations are armed with) with nothing outstanding; these alternate until they hold
together, and a quiet window after the close must see no broker traffic or the row is not
reported. Counts and bytes are deterministic and are what a request reduction is judged by;
overlap is judged by the committed hold tests; latency and wall time are descriptive. Session
recovery's counts are descriptive too: whether an exclusion-reclaim pass lands inside a round
varies with its backoff.

### A slow CONNECT names its steps

When a CONNECT takes `mqttSlowConnectThreshold` (250 ms) or longer to its success
CONNACK — or to its return, when it wrote none — the broker logs one WARN line naming
where the time went (`internal/mqtt/connect_timeline.go`). `mqttProcessConnect` begins
a span at the entry of each step: `admit`, `authorize`, `account` (the account manager
and its streams), `gate` (the client-ID gate and the flapper jail), `session` (the
record load and restore, numbered `session#2` on a re-drive), `ownership` (each
ownership drive, numbered per attempt), `predecessor` (a clean-start handoff's
predecessor cleanup), `tenure` (minting and installing the acceptance tenure), `bind`,
`resume` (register recovery, consumer reconciliation and subscription restore),
`finish` (from the restored subscriptions to the CONNACK: the shared groups' post-pass,
the membership ownership CAS and the other checks and writes) and, after the CONNACK,
`after-connack`. Every deferred cleanup is its own `cleanup:<name>` span, and the body
step the function returned from is marked, with "(failed here)" when it returned an
error. The reporter is the function's first defer, so it runs last and reads the final
error.

A step that waited on JetStream through the views the CONNECT's ownership budget hands out
(the session settlement read, the acceptance, the tenure and the bind) says how:
`[2 batches 300.0ms max 280.0ms / 1 requests 1.0ms]` counts its atomic batches, their
summed and longest wait, and its other requests (a step with no batch prints only the
latter). A wait runs from the request's enqueueing to its reply or timeout, so it holds
the broker's send queue, the transport and the reply's delivery as well as the server's
own work; a long batch wait says the time went to that request, not that the store
queued it. Only those views count: the tenure step's installation and reconciliation
(`installAndReconcileTenure`) run on the session's own view and are not counted, so a
long tenure step with short counted waits may still have spent its time on JetStream,
and no background writer of the session is attributed to the CONNECT.

The line is diagnostic text, not part of the operational interface: its wording and
fields may change until §1 "Operational interface" freezes what operators alert on.
The threshold is provisional — below the Paho suite's 0.3 s CONNACK window and above
the ≈100 ms a clean-start CONNECT measured on a store that syncs every write. The line
explains a slow CONNECT after the fact; it does not warn before a client's timeout,
and its clock starts once the CONNECT packet is parsed.


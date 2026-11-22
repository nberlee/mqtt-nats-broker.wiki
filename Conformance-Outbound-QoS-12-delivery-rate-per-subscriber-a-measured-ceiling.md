### Outbound QoS 1/2 delivery rate per subscriber: a measured ceiling

**Residual, stated with its measurement.** Stored QoS 1 and QoS 2 messages reach one
subscriber at roughly 25-100 messages per second, against several hundred for stock
nats-server's MQTT listener on the same storage. The cost is the design's: each delivery
is admitted through the outbound obligation authority (docs/ARCHITECTURE.md, "The outbound
obligation authority"), which reads and writes through atomic batches re-checked at the
write boundary. A subscription's fresh deliveries are admitted several per batch and their
PUBLISH actions acquired several per batch (docs/ARCHITECTURE.md, "A subscription's fresh
deliveries are admitted in batches"), but every ordinary QoS 1 delivery still makes one
atomic commit of its own, its completion (one per PUBACK, on the client's read loop),
followed by serial reads, the source settlement and the register reclamation. The same
work remains on both rigs with different measured contributions: standalone (file storage)
the completion's store write is a substantial part (about 7 of the 19 ms a PUBACK held the
read loop, and atomic batches of 2, 8 and 16 members measured about 6 ms there against
0.36 ms for a plain store write); on R3 the write measured 1.3 ms, and the write
boundary's sequential member reads, on the read loop and in the batched admission and
acquisition, made up most of the time.

Measured with `make bench-outbound` on 2026-10-28 (one machine, embedded JetStream on local
disk; the burst published and acknowledged before the subscribers read; every message
delivered, first deliveries in publish order, every QoS 2 exchange completed and every
consumer settled, in every row; no row delivered a message twice or retransmitted one;
three interleaved runs of each tree, medians), against the tree before batched admission
(6548ed9), measured the same day:

| Case | Standalone | Three nodes, R3 | 6548ed9 (standalone / R3) |
|---|---|---|---|
| QoS 1, one subscriber, 500 | 60.6 msg/s | 89.5 msg/s | 25.3 / 46.1 |
| QoS 2, one subscriber, 200 | 25.6 msg/s | 33.1 msg/s | 14.1 / 20.9 |
| QoS 1, four subscribers, 200 each | 104.2 msg/s in aggregate | 215.1 msg/s in aggregate | 42.0 / 123.3 |
| QoS 1, one subscriber, 20 at rest after 300 | 41.1 msg/s | 52.1 msg/s | 24.1 / 31.1 |

A QoS 2 delivery's PUBREL acquisition still CASes the authority record a flush's
acquisition also CASes, so the two still contend
([issue #132](https://github.com/nberlee/mqtt-nats-broker/issues/132)).

Measured again on 2026-10-30 after the write boundary began requesting the records it
re-reads in one pipelined request (docs/ARCHITECTURE.md, "The boundary reads what it
re-reads in one request"): QoS 1 burst of 500 at 66.1 msg/s standalone and 109.7 on R3
(same-day 6548ed9: 25.4 / 35.5; three interleaved runs, medians). The rate is still far
below stock nats-server's MQTT listener. What remains per delivery is the completion's
work on the client's read loop (one advance per PUBACK with its reads, the source
settlement and the register reclamation), the commits of the batched admission and
acquisition (about 6 ms each on standalone, where atomic commits serialize), and their
remaining sequential reads.

**A takeover re-offers what the old connection's delivery callback had not started.** A
takeover's retirement waits for the old connection's delivery callbacks, and a callback
stops starting work once its incarnation begins retiring (docs/ARCHITECTURE.md, "A
retiring incarnation stops its delivery callback's work"): offers it held but had not
processed, deliveries not yet admitted and admitted ones not yet acquired or written are
left to JetStream, NAK'd forward when a resumed session frees a slot or re-offered at
AckWait, as a callback refused its lease always left them. Measured with three overlapping
subscriptions and 16 queued messages, a clean-start CONNACK took a median 108 ms, p95 153,
maximum 188 (187 / 274 / 344 with the broker and nats-server pinned to one core). A
takeover still waits for the one step in progress (an admission or acquisition attempt and
its settlement, or a write).

**The identifier walk no longer re-detects a corrupted duty it has validated before.**
Identifier exclusivity caches each duty position's validated identity (kind, reference,
identifier) and does not re-read it (docs/ARCHITECTURE.md, "The walk remembers a
position's identity, never its state"). A duty record rewritten out of protocol or
corrupted after it was cached is not re-detected by that walk; the census still reads every
position. A restore of the stream under running brokers would leave stale identities the
same way, so a restore requires every broker stopped.

**And a subscription can stall.** An admission, or a flush's batched acquisition, that
loses only to stale expectations is re-attempted for its connection's life rather than
abandoned, because an abandoned offer's re-offer arrives behind later messages (next
section). A subscription whose admissions or acquisitions keep losing therefore stops
delivering until they win or the connection closes, and the session's background authority
writers stay yielded meanwhile; a stalled acquisition also keeps its flush's sections open
and their identifiers reserved. No such stall was observed in the measured runs.


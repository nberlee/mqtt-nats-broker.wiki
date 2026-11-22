### Per-(Topic, QoS) delivery order: an intended implementation property

MQTT orders delivery only per (Topic, QoS): an *Ordered Topic* server sends PUBLISHes "for
the same Topic and QoS in the order that they were received" (MQTT 5.0 §4.6, whose
normative statements end at MQTT-4.6.0-6). It does **not** order across topics or across
QoS levels. This broker **intends** that per-(Topic, QoS) order on every path: each
topic-filter+QoS stream rides a single ordered carrier (one core-NATS subscription for QoS
0, one JetStream push consumer for QoS 1 and 2) on a single dispatch goroutine. That
carrier is ordered only while no delivery is abandoned and re-offered: a re-offer queues
behind everything already pushed to the subscription, so the message it carries reaches
the client after messages published later. An admission defeated only by stale
expectations is re-attempted for the connection's life instead of abandoned
(docs/ARCHITECTURE.md, "An admission defeated only by contention keeps the subscription's
order"), which removes that route. It is not a universal ordering guarantee: an admission
refused for any other reason (a dependency not ready, a withholding, a closing connection)
still abandons its offer, and that re-offer still arrives late. The order is the intent on
every path, and it is what justified rewriting three inherited upstream tests that
asserted order across topics or QoS levels (`docs/PROVENANCE.md`): two
Subscription-Identifier cases accept either arrival order of their topic/property pairs,
and `TestMQTTv5OutboundTopicAliasMixedQoS` lets whichever QoS path arrives first bind the
alias. The affine shared-subscription QoS 2 path violates it (next section).


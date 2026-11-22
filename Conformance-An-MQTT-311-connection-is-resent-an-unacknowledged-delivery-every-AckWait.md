### An MQTT 3.1.1 connection is resent an unacknowledged delivery every AckWait

When JetStream re-offers a QoS 1 or 2 delivery that was transmitted and is still
unacknowledged (the consumer's AckWait, 30 s by default, passed), or a stored PUBREL whose
PUBCOMP has not arrived, an MQTT 3.1.1 connection receives it again on the SAME
connection: the PUBLISH under the same Packet Identifier with DUP set, the PUBREL as it
was. This is a decision, not a gap: 3.1.1 §4.4 requires the resend on a reconnect with a
session and does not forbid one at other times, and it is the inherited nats-server
behavior (`TestReofferOfUnacknowledgedDeliveryIsRetransmitted`,
`TestMQTTQoS2RetriesPublish`, `TestMQTTQoS2RetriesPubRel` pin it). An MQTT 5.0 connection
is not resent either packet while it may already hold it ([MQTT-4.4.0-1]); see
docs/ARCHITECTURE.md, "A transmission is not repeated on the connection that may hold it".


### No Local is decided when the message is owned

[issue #119](https://github.com/nberlee/mqtt-nats-broker/issues/119): No Local is decided
when the broker takes ownership of a message and carried by the message, rather than
re-judged from the subscription's live option when a re-SUBSCRIBE changed it before the
message's offer reached the subscription ([MQTT-3.8.3-3], [MQTT-3.8.4-4]); see
`docs/ARCHITECTURE.md`, "No Local is decided when the message is owned". Three gaps
remain.

- **Another server run does not enforce it.** The tags are keyed by a per-run
  secret that is neither persisted nor shared, so a self-published message
  forwarded by a run other than the one that owned it (after a restart, a
  takeover to another node, or a QoS 2 hold moved to another broker) does not
  verify and is delivered to its publisher. No Local fails open, never dropping
  a legitimate message.
- **The order is per connection.** A connection's PUBLISH and SUBSCRIBE packets
  are ordered on its read loop. Where a displaced connection keeps serving after
  ownership moved, a message owned through one connection is judged by that
  connection's options, and a re-SUBSCRIBE on the other is not ordered against
  it.
- **The QoS 2 PUBREL window.** QoS 2 onward fan-out and storage occur at PUBREL,
  so matching subscriptions created after PUBREC can receive the message despite
  not existing at ownership ([MQTT-4.5.0-1]). With the ownership-time No Local
  stamp, this also permits self-echo to a publisher's own No Local filter
  created in that interval, which the former live-option check suppressed. That
  self-echo is new behavior from
  [issue #119](https://github.com/nberlee/mqtt-nats-broker/issues/119); the
  window it rides is pre-existing and
  is the defect to repair. `TestPubRelWindowSelfEchoResidual`
  characterizes it and changes when the window is repaired.


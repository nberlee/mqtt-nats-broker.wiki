### A started exchange keeps the QoS it was first transmitted at

A subscription's maximum QoS is an input to a message's **first** transmission and to
nothing else. A re-SUBSCRIBE may replace a filter's maximum QoS at any time
([MQTT-3.8.4-3]) and must not interrupt a publication already in flight, so once
transmitted a message's QoS is a property of that exchange and every retransmission
carries it unchanged. Both directions are honored: a downgrade does not abandon a
QoS 2 handshake, and an upgrade does not drive a PUBREC whose slot transition the
CAS refuses.

**Two limitations are stated rather than implied.**

- **The replacing allocation keeps the inherited exchange but does not serve it on this
  connection.** Where a register for the same delivery already exists, written by
  another broker, an admitted replacement **preserves the occupant's QoS** and a
  successful confirmation threads the QoS the record actually landed holding back onto
  the pending entry. A cancellation before confirmation that meets a landed
  register-only replacement destroys nothing: the cancelled placeholder goes, the
  identifier stays excluded and the custody ledger keeps the exchange's charge. A store
  that fails after adoption with the allocation still uncancelled keeps the identifier
  excluded until a confirmed absence settles it and, when the attempt may have landed,
  withholds the source's offers under admission continuity (the residual "An admission
  that may have landed withholds its source rather than doubling it" above); one
  cancelled while its store was in flight is settled by the cancellation's own durable
  rung. In both cases no live entry is rebuilt for
  the inherited exchange on this connection: it is neither retransmitted nor enrolled in
  a drain there, and the next resume restores the register as a possibly-attempted
  delivery. While the replacement's store is unconfirmed, a client's PUBACK or PUBREC
  for the inherited exchange is declined, and nothing replays it. The closed analysis is
  [issue #90](https://github.com/nberlee/mqtt-nats-broker/issues/90)'s and
  [issue #99](https://github.com/nberlee/mqtt-nats-broker/issues/99)'s.
- **Shared-subscription QoS 2 is not covered.** An effective-QoS-2 shared delivery
  branches into the affine move before the identifier is allocated, so that route is
  untouched. Shared subscriptions are capped at granted QoS 1 for the alpha, so the
  route is outside supported scope.


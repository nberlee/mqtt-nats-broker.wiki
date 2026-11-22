### A possibly-transmitted PUBLISH without a deliverable source holds its identifier

[issue #100](https://github.com/nberlee/mqtt-nats-broker/issues/100). If a QoS 1
or QoS 2 PUBLISH remains nonterminal after its action drains, and its
source can no longer be delivered, the broker retains its durable slot, packet identifier
and Receive Maximum capacity. Any outstanding drain release request and dependent claim
remain durable; their dependent acknowledgement and drain retirement are withheld. A valid
identity-bound acknowledgement can advance the exchange; otherwise confirmed generation
discard ends the hold. Reconnect alone does not guarantee progress.

The hold itself is the shape the oversize-refusal cost above already reserves; the drain
release request and the claim held with it are added to it, and the withheld
acknowledgement is what keeps the two consistent across a crash.

**A SUBSCRIBE rollback reaches this shape too.** A delivery whose send section is open on
a consumer that a SUBSCRIBE packet created, while that packet's final save fails DEFINITELY
and the packet rolls back, records its intent and so is possibly attempted even when its
write meets the connection the rollback closed. The rolled-back membership installs no
delivery subscription, so nothing re-offers the source: on a Clean Session 0 reconnect the
PUBLISH is not retransmitted ([MQTT-4.4.0-1]), and the exchange stays at Publish with its
identifier. The consumer is decided `rolled-back` and the retirement owner withholds its
deletion while the exchange holds it, so the consumer stays too (observed for 45 s; no
cleanup bound is claimed). It takes a store failure on that save while a delivery on a
consumer the same packet created is mid-send. An admitted delivery whose section never
opened is not in this population: it is proven unsent, and the next accepted resume
withdraws it and the consumer is retired and deleted.
The request's settlement is attempted at every resume, not only on a source delivery, so
what remains held is a register whose release is genuinely refused rather than one nothing
is trying to release.

A supported `publish` retirement carrying contradictory cancellation evidence stays
reserved on the same terms. **`Retired`, or source completion, is never promoted to
terminal authority merely to end that hold**: retirement is backed by the client's own
PUBREC, so the transmission provably happened, and freeing the identifier would be exactly
the premature release the whole item exists to prevent.


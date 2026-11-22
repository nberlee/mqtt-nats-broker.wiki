### A drained delivery with duplicate in-flight registers does not complete

When recovery finds MORE THAN ONE `$MQTT.inflight.` register naming one drained delivery on
different packet identifiers, which one the client holds is unknowable — a stream sequence
orders the writes and not the sends. The pre-existing posture is that all such registers are
reserved, none is released, and new outbound QoS 1/2 allocation is withheld for the session.

Since [issue #38](https://github.com/nberlee/mqtt-nats-broker/issues/38) the drain does
not **finalize over** that state: the delivery is withheld, rather than removing its
claim and acknowledging the source while both registers survive behind a consumer about
to be deleted, which would strand them and reserve their identifiers for the life of the
session.

**Convergence is at the next resume, not mid-connection.** The ambiguity is an observation
rather than a latch: it is not persisted, and every complete recovery scan recomputes it
over all claimed entries — clearing first, so a pair that has since vanished entirely does
not leave it standing. Nor does it clear on group SIZE: a scan finding exactly one
surviving register clears the ambiguity only when that register is on the identifier this
delivery addresses. A lone survivor on a DIFFERENT identifier leaves the delivery withheld,
because it does not say which identifier the client holds — which is the same fact the
duplicate pair recorded. A session that never resumes stays degraded, which is the same bound
`piSpaceIncomplete` already carries for the same underlying state: that flag too is cleared
only by "the next resume that completes its scans and finds nothing unaccountable". While
allocation is withheld, an exchange already bound to its acknowledgement still completes
and releases its custody ([issue #99](https://github.com/nberlee/mqtt-nats-broker/issues/99)).
Every readable register the scan finds naming the delivery counts, whatever recovery then
does with it: still in the PUBLISH phase, quarantined, handed off to its stored PUBREL, or
already past PUBREC, so a pair stays ambiguous on every resume that finds both. Only a
cancellation fence, a retained register and a terminal PUBLISH, whose ended exchange its own
cleanup owns, do not count
([issue #71](https://github.com/nberlee/mqtt-nats-broker/issues/71)).

So the cost is one drained exchange that does not complete until the session resumes, on a
session the broker has already declared unable to allocate. The alternative — completing it
— is a false completion, and it is what
[issue #38](https://github.com/nberlee/mqtt-nats-broker/issues/38) removed.


## Recovery reservation lifecycle (issue #113)

Tracked in [issue #113](https://github.com/nberlee/mqtt-nats-broker/issues/113).

A complete successful resume transfers absent recovery reservations to
identifier exclusion before removing their scheduling charge. Incomplete
evidence, conflicting identity, or an active send retains the reservation.
A local successful read alone does not authorize absence release.

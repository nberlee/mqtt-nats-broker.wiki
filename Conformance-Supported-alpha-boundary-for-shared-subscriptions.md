## Supported-alpha boundary for shared subscriptions

The alpha supports shared subscriptions through granted QoS 1. By production default, a
shared filter requesting QoS 2 receives SUBACK Granted QoS 1 (`0x01`) and is persisted as
QoS 1; messages published at QoS 2 may consequently be delivered to that shared
subscription at QoS 1. Non-shared QoS 2 remains supported. MQTT 5 continues to advertise
Shared Subscription Available, because shared QoS 0/1 is supported.

The session-affine shared-QoS-2 implementation remains in the tree behind a programmatic
test option that the production command does not expose. It is **not** part of the alpha
conformance claim. Every affine residual and deviation below is retained as an experimental
implementation record, not as an alpha release gate, unless the same section separately
demonstrates a non-affine route.
Other finding implementations may break an affine-only route without taking that repair
into scope; ROADMAP chapter P gathers the fallout for a future investment decision.

Experimental persisted state has no compatibility promise. Disabling the gate, moving it
across an upgrade or rollback, or restoring it into another build is unsupported. Detection,
automatic QoS-2-to-QoS-1 persisted-state downgrade and migration readers are not provided.
Before leaving the experiment, operators must use the complete seven-stream bundle reset in
`docs/ARCHITECTURE.md`, which also discards supported MQTT state in that account.


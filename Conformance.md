# Conformance status

The broker is tested against the conformance suites named in the project plan.
Results below are from running each suite against the running broker
(`cmd/mqtt-nats-broker`) backed by a JetStream-enabled NATS server.

**No NEW residual may be conditioned on a rollout.** Every broker in existence is built
from this tree — see "Compatibility boundary" in `docs/ARCHITECTURE.md`, which is
normative — so "protection is per broker until the fleet upgrades" is not a real
qualification, and writing one invites a future change to preserve behavior for a broker
that will never run. State what a broker running this code does.

The rule applies throughout this document: every residual below states what a broker
running this code does, and a limit that is real is stated as the scope of the
mechanism that enforces it, not as a property of a fleet's version mix.

That holds until the first release. Alpha still promises no version compatibility and
decides each break case by case; beta keeps the contracts and guarantees compatibility
within them. See "Release phases" under the compatibility boundary.


Sections:

- [Supported-alpha boundary for shared subscriptions](Conformance-Supported-alpha-boundary-for-shared-subscriptions)
- [vibesrc/mqttconformance (primary) ✅](Conformance-vibesrcmqttconformance-primary)
- [Eclipse Paho interoperability suite ✅ runs; 26/27 pass, 1 baselined](Conformance-Eclipse-Paho-interoperability-suite-runs-2627-pass-1-baselined)
- [nats-io/mqtt-test](Conformance-nats-iomqtt-test)
- [Client-ID handling](Conformance-Client-ID-handling)
- [Known deviations](Conformance-Known-deviations)
- [Recovery reservation lifecycle (issue #113)](Conformance-Recovery-reservation-lifecycle-issue-113)

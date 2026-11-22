# Architecture

```text
        MQTT clients (3.1.1 / 5.0)
     │        │        │        │
     ▼        ▼        ▼        ▼
┌──────────┐      ┌──────────┐        (stateless frontends,
│ broker #1│ ...  │ broker #N│         scale horizontally)
└────┬─────┘      └────┬─────┘
     │  nats.go (service conn + per-client auth-passthrough conns)
     ▼                 ▼
┌─────────────────────────────────────┐
│      NATS / JetStream cluster        │   (replicated → HA state:
│  sessions · retained · QoS1/2 · pub  │    sessions, retained msgs,
└─────────────────────────────────────┘    QoS state, message routing)
```


Sections:

- [Why standalone](Architecture-Why-standalone)
- [Source layout of the protocol core](Architecture-Source-layout-of-the-protocol-core)
- [Compatibility boundary](Architecture-Compatibility-boundary)
- [High availability](Architecture-High-availability)
- [Reserved $MQTT.> namespace](Architecture-Reserved-MQTT-namespace)
- [No Local is decided when the message is owned](Architecture-No-Local-is-decided-when-the-message-is-owned)
- [Inbound QoS 2 move protocol](Architecture-Inbound-QoS-2-move-protocol)
- [Session-affine shared-subscription QoS 2](Architecture-Session-affine-shared-subscription-QoS-2)
- [UNSUBSCRIBE drain](Architecture-UNSUBSCRIBE-drain)
- [Plain QoS 1/2 consumer reconciliation on resume](Architecture-Plain-QoS-12-consumer-reconciliation-on-resume)
- [Shared group durables are verified on resume, not assumed](Architecture-Shared-group-durables-are-verified-on-resume-not-assumed)
- [A restored shared membership is arbitrated against the record](Architecture-A-restored-shared-membership-is-arbitrated-against-the-record)
- [A SUBSCRIBE rollback restores the shared state it attempted](Architecture-A-SUBSCRIBE-rollback-restores-the-shared-state-it-attempted)
- [A live SUBSCRIBE arbitrates its shared interest before it serves](Architecture-A-live-SUBSCRIBE-arbitrates-its-shared-interest-before-it-serves)
- [A group durable is held by arbitration, not counted by a scan](Architecture-A-group-durable-is-held-by-arbitration-not-counted-by-a-scan)
- [A release separates the acquisition from the local durable state](Architecture-A-release-separates-the-acquisition-from-the-local-durable-state)
- [A deferred QoS downgrade is revocable within its packet](Architecture-A-deferred-QoS-downgrade-is-revocable-within-its-packet)
- [The restore gate: the CONNACK follows a complete restoration](Architecture-The-restore-gate-the-CONNACK-follows-a-complete-restoration)
- [The 3.1.1 forced leave is a convergence obligation, not a CONNECT exit](Architecture-The-311-forced-leave-is-a-convergence-obligation-not-a-CONNECT-exit)
- [Only a held successor licenses a takeover claim](Architecture-Only-a-held-successor-licenses-a-takeover-claim)
- [A withheld marker names an unmapped source](Architecture-A-withheld-marker-names-an-unmapped-source)
- [Outbound in-flight registers](Architecture-Outbound-in-flight-registers)
- [Session incarnations and teardown](Architecture-Session-incarnations-and-teardown)
- [Lifecycles and generations: acceptance, teardown and reclamation](Architecture-Lifecycles-and-generations-acceptance-teardown-and-reclamation)
- [The outbound obligation authority (issue #107, integrated and accepted)](Architecture-The-outbound-obligation-authority-issue-107-integrated-and-accepted)
- [Orphan reconciliation](Architecture-Orphan-reconciliation)
- [Measuring the request paths](Architecture-Measuring-the-request-paths)
- [JetStream domain](Architecture-JetStream-domain)
- [Backend seams](Architecture-Backend-seams)
- [Configuration validation](Architecture-Configuration-validation)
- [Auth passthrough](Architecture-Auth-passthrough)
- [TLS material reload](Architecture-TLS-material-reload)
- [Plaintext MQTT beside TLS](Architecture-Plaintext-MQTT-beside-TLS)
- [MQTT over WebSocket](Architecture-MQTT-over-WebSocket)
- [Connection liveness bounds](Architecture-Connection-liveness-bounds)
- [Resource lifetime and shutdown release](Architecture-Resource-lifetime-and-shutdown-release)
- [The Go memory limit follows the container limit](Architecture-The-Go-memory-limit-follows-the-container-limit)
- [The runtime image](Architecture-The-runtime-image)
- [The example Kubernetes deployment](Architecture-The-example-Kubernetes-deployment)
- [Embedded NATS](Architecture-Embedded-NATS)
- [The Helm chart](Architecture-The-Helm-chart)
- [The wiki is generated from docs/](Architecture-The-wiki-is-generated-from-docs)
- [C5 recovery reservation ownership](Architecture-C5-recovery-reservation-ownership)

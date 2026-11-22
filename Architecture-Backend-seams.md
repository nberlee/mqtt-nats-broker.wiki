## Backend seams

| Concern            | Mechanism                                             |
|--------------------|-------------------------------------------------------|
| Sessions           | JetStream stream (last-msg-per-subject), keyed by CID |
| Retained messages  | JetStream stream + subject tree metadata              |
| QoS1/2 persistence | JetStream durable consumers                           |
| QoS0 routing       | NATS core pub/sub                                     |
| Asset management   | `mqttJSA` request/reply over the service `*nats.Conn` |
| Per-client authz   | Auth passthrough: one `*nats.Conn` per MQTT client, plus the identity snapshot taken on it at CONNECT. NATS enforces SUBSCRIBE admission and QoS 0; the broker enforces publication and service-owned delivery |

`mqttJSA` is the MQTT core's only JetStream operation layer, and every runtime JS API
reply it awaits is routed under the reserved `$MQTT.JSA.` prefix. The high-level
`nats.go/jetstream` client is used once, for the backend's startup `AccountInfo`
probe; migrating operations to it was assessed and not adopted, for the reasons in
[the platform audit](https://github.com/nberlee/mqtt-nats-broker/issues/132).
That probe is the only check that runs before the MQTT listener opens, and it replies
under the reserved `$MQTT.inbox.` prefix: the service connection is configured with that
custom inbox (`internal/backend`), because the default `_INBOX.` is reachable by an MQTT
`#` subscriber in the same account (`docs/CONFORMANCE.md`, residual 13).

### The shim surface

The core still speaks in nats-server's internal types. Upstream, an MQTT connection
*is* a nats-server `*client`, and persistence and routing ride server internals; here
those types are re-implemented against the public `nats.go` client, so the core runs
against an external NATS/JetStream cluster. The compiler is the authority on the exact
members the core reaches; this is what each stands for.

- **Aliases** (`shim_natsalias.go`): exported nats-server symbols (wire types, enums,
  JS API request and response structs, error identifiers) aliased to
  `github.com/nats-io/nats-server/v2/server`. The core touches only their exported
  fields.
- **Vendored helpers** (`compat_helpers.go`, `compat_proto.go`): self-contained
  utilities copied verbatim or lightly adapted (hashing, header parsing, subject
  tokenisation, varints, ack-reply parsing, constants), with no runtime coupling.
- **`client`** (`shim_engine.go`): the per-connection engine. `readLoop` feeds the MQTT
  parser; `processSub`/`processUnsub` attach `nats.go` subscriptions on the client's
  routing connection (its own per-client connection under auth passthrough) and reframe
  each NATS message for the core's callbacks; `processInboundClientMsg` publishes on that
  connection. Writes are synchronous under `wmu` in `writeSocket`, bounded by
  `mqttWriteDeadline`, and `writeLoop` is a no-op (see "Every MQTT application write is deadline-bounded").
- **`Server`** (`shim_engine.go`, `shim_public.go`): the listener and accept loop, the
  client registry, shutdown and drain, the per-client dialer behind
  `authorizeClient`, and the node name used for JS API reply routing. `NewServer`,
  `Start`, `Addr` and `Shutdown` are the public surface the command uses.
- **`Account`, `subscription`, `ipQueue`** (`shim_small.go`): a named single account
  with no subject mappings, a thin wrapper of a `*nats.Subscription` carrying the MQTT
  delivery metadata, and a generic queue with a drain channel.
- **`Options`/`MQTTOpts`** (`shim_engine.go`): the option structs the core reads,
  validated once by `ValidateOptions` (see "Configuration validation").

The persistence seams in the table above are where those types meet JetStream:
`mqttJSA` speaks the JS API over request/reply on the service connection, QoS 0 rides
core subscriptions, and QoS 1 and 2 ride JetStream consumers.


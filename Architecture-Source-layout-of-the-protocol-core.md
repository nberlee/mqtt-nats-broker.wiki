## Source layout of the protocol core

The core derived from nats-server's `server/mqtt.go` is split along this broker's
responsibilities, not upstream's layout (`docs/ROADMAP.md` §2). The split moved
whole declarations verbatim; it changed no behavior. Every file keeps the NATS
Authors' Apache-2.0 header, and the per-feature protocol files (`qos2_move.go`,
`sess_teardown.go`, `unsub_drain.go`, ...) sit beside them.

| Responsibility | Files in `internal/mqtt/` |
|---|---|
| Wire and stream constants, errors, per-server and per-connection state | `mqtt.go` |
| Packet framing, parsing, reader/writer, generic protocol output | `protocol_codec.go`, `protocol_output.go` |
| MQTT 5.0 properties | `protocol_properties.go` |
| Topic and subject conversion | `subject_convert.go` |
| Connection lifecycle, CONNECT, CONNACK, DISCONNECT | `conn_lifecycle.go`, `connect_process.go`, `connect_ack.go`, `conn_disconnect.go` |
| The account session manager, eviction, expiry | `sess_manager.go`, `sess_evict.go`, `sess_expiry.go` |
| The session, its record, clear and update | `sess_state.go`, `sess_persist.go`, `sess_clear.go` |
| In-flight types and QoS 1/2 tracking | `qos_pending.go`, `qos_track.go` |
| The Will | `will_disposition.go` |
| PUBLISH inbound, acknowledgements, outbound delivery | `publish_inbound.go`, `publish_ack.go`, `publish_deliver.go` |
| SUBSCRIBE, its rollback and consumers; UNSUBSCRIBE | `sub_process.go`, `sub_rollback.go`, `sub_consumer.go`, `unsub_process.go` |
| Retained messages | `retained_msgs.go` |
| The JetStream request layer (`mqttJSA`) | `jsa.go` |
| Test hooks consulted by production code | `testhooks.go` |


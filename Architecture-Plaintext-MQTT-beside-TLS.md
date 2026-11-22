## Plaintext MQTT beside TLS

`-plain-port` (`MQTTNB_PLAIN_PORT`, off by default) adds a plaintext MQTT listener on the
`-host` address beside the TLS listener on `-port`, so one broker serves 8883 and 1883 at
once while clients move to TLS. `-port` keeps its meaning: plaintext, or TLS when
`-tls-cert`/`-tls-key` are set, the same rule the WebSocket listener follows. So
`-plain-port` is refused without TLS, since `-port` is then already the plaintext
listener, and on `-port`'s own value. The core refuses it on the WebSocket listener's
address too, and beside the programmatic `AllowNonTLS` (which would also admit plaintext
on `-port`, so the TLS listener would not be TLS-only). An ephemeral request (`-1`, tests
only) is never a collision.

**A connection's mode is its listener's.** `createMQTTClient` takes the listener's mode:
on the plaintext listener `tlsRequired` is false whatever `TLSConfig` holds, so the
connection never handshakes and never sees the client CA. Since `AllowNonTLS` is
refused beside it, the TLS listener never sniffs a plaintext connection in either. A
client certificate is required (`-tls-ca`) on the TLS listener only. This is two ports
with fixed modes, not upstream's `AllowNonTLS`, which guesses the mode per connection on
one port and holds a silent peer for the TLS timeout.

**What is shared.** `MaxConn` counts the clients of every listener (one `s.clients`
map). The CONNECT deadline is per connection. There is one `TLSConfig` and one reload,
which the plaintext listener does not use. Every listener is bound before any accepts,
so a failed bind closes those already bound and Start fails with every port free.
`BeginShutdown` closes all three synchronously, and readiness turns true only after
`serveMQTT` returns with every listener accepting.

**In clear.** On the plaintext listener MQTT credentials (auth passthrough's user and
password) and payloads cross the network unencrypted, and no client certificate is
checked, even with `-tls-ca`. That is the operator's choice in enabling it, stated
here and in `docs/TLS.md`, not a conformance residual.


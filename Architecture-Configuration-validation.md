## Configuration validation

`Options` has one startup validation implementation, `ValidateOptions`. It checks
the broker's local interpretation and encoding constraints: connection bounds,
a stream replica count of at least 1, timeout conversion, supported protocol values,
TLS pinning support, and Response Information encoding. It does not guarantee that
every accepted option is usable by the backend or duplicate backend validation and
timer arithmetic. Backend-owned limitations are recorded in `docs/CONFORMANCE.md`,
including "Programmatic AckWait near the duration limit". It runs at two entry
points. `Start` runs it
first, before the service identity request, the listener and any goroutine, so a
refused configuration leaves nothing to tear down; that is the boundary for every
caller, the tests included. The command runs the same function on the options it
built, before dialing NATS or binding the health port. `internal/config` validates
only the CLI contract and settings outside `Options`: a port greater than 0 (the
core accepts 0 and -1 as ephemeral), a connect timeout greater than 0 (the core
reads a nonpositive one as the default), NATS URLs without credentials (see "What a
deployment must allow"), the JetStream domain token, the stream replica count
(at least 1, so a missing count is refused before NATS is dialed), TLS file
pairing, the TLS reload interval (greater than 0), the drain delay, the log level,
`-plain-port` (0 to 65535, only with TLS, not `-port`'s value), and
the WebSocket flags (`-ws-port` 0 to 65535, `-ws-handshake-timeout` greater than 0, and no
other `-ws-*` flag without `-ws-port`). `ValidateOptions` checks the WebSocket options
themselves: a port, a setting for a disabled listener, the MQTT listener's own address, a
path that is not an escaped absolute path, an allowed origin that is not
`scheme://host[:port]`, and a plaintext opt-out without TLS. It checks the plaintext
listener beside TLS too: its range, TLS configured, no `AllowNonTLS`, and a positive port
that is not the MQTT or WebSocket listener's (see "Plaintext MQTT beside TLS").
The TLS files themselves are judged by `internal/tlsreload`, the same validation at
startup and at every reload (see "TLS material reload").


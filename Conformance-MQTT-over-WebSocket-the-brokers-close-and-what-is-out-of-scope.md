### MQTT over WebSocket: the broker's close, and what is out of scope

`docs/ARCHITECTURE.md` "MQTT over WebSocket" has the mechanism. MQTT 3.1.1 and 5.0 §6
([MQTT-6.0.0-1] to [MQTT-6.0.0-4]) are met: binary frames only, no frame alignment
assumed, `mqtt` required in the offer and selected in the answer.

**The transport residual.** A connection the BROKER ends gets no WebSocket Close frame:
the core tears a connection down by closing the accepted socket, never `c.nc`, so that no
teardown path blocks on a write or touches transport state (the certification and drain
paths depend on that). RFC 6455 §7 expects the closing handshake for a normal closure, so
a browser reports code 1006 (abnormal closure) for every broker-initiated close, including
one that an MQTT DISCONNECT preceded; the DISCONNECT, when one is sent, is where the reason
is. A close the PEER starts is a full closing handshake: its Close is echoed.

**Scope statements, not conformance gaps:**

- No WebSocket extension is negotiated; permessage-deflate is declined by omission, which
  RFC 6455 permits.
- The legacy `mqttv3.1` subprotocol on its own is refused; a client must offer `mqtt`.
- `X-Forwarded-For`, `Forwarded` and the other forwarding headers are ignored, and the
  PROXY protocol is not supported (its preamble fails the handshake). The broker records no
  client address, so nothing would consume them.
- NATS `connection_types` cannot tell a WebSocket client from a TCP one. Under auth
  passthrough NATS sees the broker's per-client NATS connection, a standard client, whatever
  MQTT transport was used, so a NATS user cannot be restricted to or from WebSocket. This
  is the substance of upstream's `TestMQTTWebsocket`, retired with the parked reference file.
- `-ws-no-tls` drops encryption and client-certificate verification for WebSocket clients;
  a TLS-terminating ingress has to provide both.


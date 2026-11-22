### Embedded NATS: a refused in-process connect waits out the write deadline — UPSTREAM

In embedded mode (`-nats-embedded-config`) the broker's connections to its own server are
in-process. A connect the server REFUSES over that transport is not refused promptly:
nats.go's handshake write deadline is replaced by its `FlusherTimeout` (1 minute by
default) while nats-server writes its `-ERR` on the unbuffered `net.Pipe` from
`InProcessConn`, so both sides block until nats-server's write deadline (10 s by default)
closes the pipe, and the client reports `io: read/write on closed pipe` rather than the
server's error. Witnessed against the pin for a wrong password and for an account
connection limit, each refused over TCP within milliseconds with the real error. Recorded
in `docs/known-upstream-issues.md` (INPROCESS-REFUSAL); the broker does not work around
it.

What it costs here, stated for the observed default configuration (not a universal
bound):

- **An MQTT CONNECT with wrong credentials is refused about 10 s late.** The
  auth-passthrough dial is what the server refuses. The broker's CONNECT deadline has
  already stopped by then (it bounds the wait for a CONNECT, not its authentication), so
  for those seconds the attempt holds a goroutine, the pipe pair and a connection slot
  counted against `-max-conns`. It is still refused, but with the server-unavailable
  CONNACK (0x03 / 0x88) rather than the bad-credential one: nats.go reports a closed pipe,
  not the refusal, and the broker reports what the dependency told it ("Authorization of
  the authenticated identity").
- **A wrong service credential fails startup about 10 s late,** with the pipe error
  rather than "Authorization Violation", before the JetStream wait (whose cancellation
  does not interrupt the handshake).

External mode is unaffected.


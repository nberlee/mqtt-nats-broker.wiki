### A connection that never sends CONNECT is closed; a connected one may still be silent forever

MQTT 3.1.1 / 5.0 [3.1.4]: if the Server does not receive a CONNECT Packet within a
reasonable amount of time after the Network Connection is established, the Server
SHOULD close the connection. The broker's timer implements that SHOULD **for a connection
that stays silent or incomplete** — the qualification matters, and the paragraphs below give
the case it excludes. Such a connection is closed after `-connect-timeout`
(default 5s, `MQTTNB_CONNECT_TIMEOUT`); the window is absolute rather than
restarted per byte received, and the bound is fail-closed — a value of `0` or
below is refused at startup rather than read as "unlimited". See
`docs/ARCHITECTURE.md`, "Connection liveness bounds".

**A CONNECT arriving after the window is refused before any authentication is attempted**,
whether the expiry callback already ran or is late: admission compares the recorded
deadline itself
([issue #77](https://github.com/nberlee/mqtt-nats-broker/issues/77)). So a
connection the deadline condemned never dials a per-client
NATS connection, never binds session state and gets no CONNACK, not even the refusal
CONNACK the parser would send a malformed or unsupported CONNECT. CONNECT authentication
itself is unchanged: credentials are still adjudicated by the configured client dialer.

**What "closed after `-connect-timeout`" promises, both halves.** The bound makes a silent
connection's LIFETIME finite: the timer callback closes the socket whenever it is
scheduled, so no such connection is held indefinitely, and that is the resource guarantee.
And a CONNECT arriving after the configured window is refused, measured at admission
(after the CONNECT was parsed) against the instant the deadline was armed for, not against
whether the callback has run. Nor is the timeout a strict pre-authentication admission
bound, which is the reading to guard against: once admitted, authentication runs on its
own bound.

On [3.1.4]: it is a SHOULD, and the timer implements it — a connection that stays silent is
closed, and one whose CONNECT arrives too late is refused and closed.

**The residual is on the other side of CONNECT**, and it is pre-existing rather
than introduced here: a client that completes CONNECT with **Keep Alive 0** is
bounded by nothing afterwards, because the keep-alive read deadline is armed only
while the negotiated value is nonzero. The consequence for ownership convergence
is stated above ("A silent client with keepalive 0 converges only at unbind"); the
consequence here is simply that this bound covers the pre-CONNECT window and no
other. `-keepalive-max` is the operator surface that caps a v5 client's requested
Keep Alive.

This bound is not a denial-of-service defense and is not documented as one. It makes an
idle connection's lifetime finite; a peer can still hold roughly `accept rate x window`
connections open, and `-max-conns` is the absolute cap. An unset `-max-conns` means no cap
at all ([issue #56](https://github.com/nberlee/mqtt-nats-broker/issues/56)).


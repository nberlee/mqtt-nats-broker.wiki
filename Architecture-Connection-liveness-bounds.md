## Connection liveness bounds

Five bounds cover a connection's life. The first four are sequential, each starting
when the previous one ends; the fifth bounds every write. None substitutes for another:

1. **TLS handshake deadline** — a socket read deadline set before the
   server-side handshake and cleared on success (`mqttTLSTimeout`,
   `shim_engine.go`). TLS listeners only.
2. **WebSocket handshake deadline**: a read and write deadline over the opening
   handshake, cleared once the 101 is written (`-ws-handshake-timeout`,
   `transport_websocket_upgrade.go`). The WebSocket listener only; see
   "MQTT over WebSocket".
3. **CONNECT deadline** — from the accepted (and, on a TLS listener,
   handshaked, and on the WebSocket listener, upgraded) connection until its
   CONNECT is admitted (`internal/mqtt/connect_deadline.go`).
4. **Keep-alive read deadline** — armed from the negotiated Keep Alive after
   CONNECT, and re-armed per read only while that value is nonzero
   (`mqttParse`). A client that negotiates Keep Alive 0 is bounded by nothing
   after CONNECT; see `docs/CONFORMANCE.md`. WebSocket Pings do not re-arm it.
5. **Write deadline** — installed on every MQTT application write and cleared
   after it (`mqttWriteDeadline`, `shim_engine.go`). It is the only one of the
   five that bounds the SERVER's side of the connection, and it is the subject of
   the next subsection.

The CONNECT deadline exists because a connection that has not sent CONNECT has no client
id, no session and no subscriptions, so nothing else in the broker can name it, evict it
or bound it. Unbounded, such a connection would hold its socket, its `s.clients`
registration, its `clientWG` token, a readLoop goroutine and a writeLoop goroutine for as
long as the peer kept the TCP connection open. MQTT 3.1.1 / 5.0 [3.1.4] says the Server
SHOULD close a Network Connection that does not deliver a CONNECT in reasonable time.

**Two promises, both enforced.** The bound makes a silent connection's LIFETIME finite:
the callback closes the socket whenever it runs, which is the resource argument. And it
bounds ADMISSION: `armConnectDeadline` records the instant it arms the timer for
(`connectDeadline`, on the same monotonic clock), and admission compares it, so a CONNECT
that arrives after the window is refused even when the callback is late or has not run
([issue #77](https://github.com/nberlee/mqtt-nats-broker/issues/77)). The compared instant
is admission time, after the CONNECT was parsed.

**Unconditional and fail-closed.** It is armed for every accepted connection,
not only when an authentication mechanism is configured: the resources a silent
connection holds are the same either way, and `-auth-passthrough=false` is a
supported configuration. `mqttConnectTimeout` resolves the window per server from
`*Options` at the point of use (MQTT-specific value, else top-level, else
`mqttDefaultConnectTimeout` = 5s), and a zero or negative value falls back to the
default rather than reaching `time.AfterFunc`, where it would close every
connection immediately. `-connect-timeout` is the operator surface; `Validate`
refuses `<= 0`, so "disabled" is not expressible.

**The arbitration is a state under `c.mu`, not `Timer.Stop()`.** Exactly one of
two racing facts wins for a connection: the CONNECT arrived inside the window
(`mqttAdmitConnectLocked`), or the deadline expired (`mqttExpireConnectLocked`).
`Stop` reports that the timer had already fired; it cannot order itself against a
callback that is about to decide, so it is not an arbitration. The deadline wins
either way it can: its callback already ran, or admission finds the recorded window
elapsed and makes the expiry transition itself — so one transition still happens, and
the late callback finds the connection expired and closes nothing. A connection whose
deadline was never armed has nothing to compare. The loser does nothing: a late
callback that finds the CONNECT admitted leaves the socket alone, and a CONNECT that
finds the deadline expired is refused with `errMQTTConnectDeadlineExpired` **before**
`authorizeClient` — so a connection that lost dials no per-client NATS connection,
binds no session state and gets no CONNACK. That refusal closes the socket itself
(`closeTransport`, a second harmless close when the callback won), since after a clock
refusal no callback will. A CONNECT the parser itself refuses (an unsupported protocol
level, a rejected client identifier, a malformed 5.0 CONNECT) is arbitrated the same way
before its refusal CONNACK, through `mqttConnectExpiredLocked`, which expires by the clock
but admits nothing: after the window no CONNECT is answered at all.

**The callback closes `c.rawConn` only**, never `closeConnection`. The ordered
teardown belongs to `readLoop`'s `disconnect()`, which runs
`mqttHandleClosedClient` (nil-safe pre-CONNECT) before `closeConnection`; closing
the accepted socket also tears down any TLS layer above it. `shutdownDisconnect`
has the same shape for the same reason. The timer is stopped in
`closeConnection`, which is the teardown every connection that can have an armed
timer reaches — a malformed first packet, a non-CONNECT first packet, a peer
hang-up. On those paths the admission state stays `pending`, which is correct:
neither racer won.

**Not tracked by a WaitGroup**, unlike the delayed-Will timers on `willTimerWG`.
A Will timer publishes through JetStream and must finish before shutdown stops
the service connection; this callback closes a socket and returns. It depends on
nothing shutdown tears down, and every armed deadline belongs to a client that
shutdown Phase 1 already waits for — registered (drained, readLoop exits,
`closeConnection` stops the timer) or still in setup (`connSetupWG`).

**What it is not.** It makes an idle connection's lifetime finite; it is not a
DoS defense. A peer can still hold roughly `accept rate x window` connections
open. `MaxConn` remains the absolute cap and `admitConnSetup` the shutdown gate.

### An inbound packet's length is bounded before it is buffered

A fixed header claims a Remaining Length of up to 268,435,455 bytes, and the read loop
keeps a partial packet until that many bytes arrive. So the claim is judged when the
fixed header is read, before any of the body is buffered (`mqttReader.readPacketLen`,
`protocol_codec.go`;
[issue #122](https://github.com/nberlee/mqtt-nats-broker/issues/122),
nats-io/nats-server#8692 forward-ported into this broker):

1. **Against the connection's bound** (`mqttInboundPacketBound`). Before CONNECT it is
   max_payload. A connected MQTT 5.0 client is held to the Maximum Packet Size its
   CONNACK advertised and to nothing else, because the enforced value must be the
   advertised one [MQTT-3.2.2-15]; a larger packet gets DISCONNECT 0x95. When nothing
   was advertised, max_payload is beyond what an MQTT packet can encode and the variable
   byte maximum is the bound. A connected MQTT 3.1.1 client has no Maximum Packet Size,
   so it is held to max_payload plus `mqttConnectedPacketOverhead` (fixed header 5,
   largest topic or filter 2+65,535, packet identifier 2) and closed past it. The
   overhead exists because max_payload bounds the NATS message and a topic or filter is
   not payload: a 3.1.1 PUBLISH whose payload fits max_payload is never refused here.
2. **Against the length its type fixes** (`mqttCheckRemainingLength`, per protocol
   level), so a PINGREQ claiming a body is malformed at its fixed header. This runs
   after the bound, so a v5 packet over the advertised size is Packet Too Large even
   when its length is also wrong for its type.

The complete-message max_payload check in `mqttProcessPub` is a different fact and
stays: it bounds the NATS re-encoding, headers included, across the QoS 2 forms, and
for v5 it answers Quota Exceeded (0x97) rather than disconnecting. The framing bound is
a claimed wire length; neither replaces the other.

**Partial buffering is linear.** `reset` appends a read to the partial packet it owns
instead of copying the whole partial into a fresh buffer every read, so a trickled
packet costs amortized copying. A buffer is kept as the partial's only while it is the
reader's own (`owned`) and holds nothing but the partial (`pstart == 0`). The readLoop
recycles its read buffer on the next read, and a buffer with a parsed packet before the
partial would parse that packet again and may back slices `readBytes` handed out, so
in both of those cases the partial is copied out.

### Every MQTT application write is deadline-bounded

Two functions put bytes on the socket, and both install `mqttWriteDeadline` and
clear it before returning. `writeSocket` (`shim_engine.go`) takes `c.wmu` for one
write; `queueOutbound`, `enqueueProto`, `writeActionlessFrameBy` and
`mqttEnqueueProtoLocked` reach it. `writeAuthorizedFrame` (`outbound_frame_write.go`)
takes `c.wmu` itself and holds it across the whole logical frame, writing each part
through `writeFramePartLocked`, which installs the same deadline per part. The only
other production acquirer of `c.wmu` is certification, which crosses it to wait out
an in-progress write rather than to write. So every PUBLISH, every acknowledgement,
every CONNACK, every server DISCONNECT and every courtesy write is bounded by the
same deadline value, with **no per-site machinery** beyond those two writers.

The bound is upstream's, not a new policy. Upstream nats-server sets `c.out.wdl` from
`opts.WriteDeadline`, installs it on every flush, clears it afterwards, and closes a
client that misses it as `SlowConsumerWriteDeadline`; `DEFAULT_FLUSH_DEADLINE` is 10s,
which is the value used here. The shim replaced upstream's `writeLoop` and outbound buffer
with a synchronous write under `wmu` and a no-op `writeLoop`, so the deadline is installed
per write instead (above). See `docs/PROVENANCE.md`.

**The optional cap.** `writeActionlessFrameBy` (and `writeSocket` beneath it) takes
an ABSOLUTE earlier bound, and only the shutdown drain supplies one: its shared
deadline, when that is sooner than
`mqttWriteDeadline`. An already-past cap is installed as-is so the write fails at
once. Passing the cap through the call keeps it out of connection state, where an
ordinary writer and the drain would race over it.

**The clear is not tidiness.** `c.nc` may be a `*tls.Conn`, and Go's TLS
implementation writes bytes that never pass through `writeSocket` — a TLS 1.3
KeyUpdate response is written from `Read`. A deadline left installed after a
successful write expires through subsequent idle time and hands that write a
PERMANENT outbound error which no later MQTT write can repair. The clear runs
under `wmu` (defers run in reverse order) and on every exit, including the
zero-progress `io.ErrShortWrite` return. It does not serialize TLS-generated
writes — `tls.Conn`'s deadline setter delegates straight to the underlying
connection while KeyUpdate uses TLS's own output lock — so the clear may overlap a
TLS write, which is supported concurrent transport use rather than a race. It
cannot repair an error TLS has already recorded; what it removes is a deadline
left to expire. Its own result is ignored, as upstream's is.

**The slow-consumer disconnect is the existing error path.** A write that times out
returns an error, and `queueOutbound` closes `c.rawConn`, never `closeConnection`, which
re-locks `c.mu`. That unblocks `readLoop`, whose `disconnect()` performs the single
ordered teardown. No new close path, no new `ClosedState`, no timer and no goroutine. A
client that cannot absorb a write within the deadline is therefore disconnected.

**What the bound buys, and what it does not.** The claim is exactly this:

> Restoring the per-write deadline removes indefinite blocking **caused by a
> non-reading MQTT socket**, under ordinary transport and scheduling assumptions.

It puts no figure on how long any lock or the ownership gate is held, and it does
not bound work that is not a socket write. Two facts make the stronger claim
false, and both are live at HEAD:

- **A `c.mu` section can contain more than one bounded write.**
  `mqttEnqueuePreparedPublishMsgTo` writes one PUBLISH under the receiver's `c.mu`,
  its header and payload a separate `queueOutbound` each, or two parts of one
  `writeAuthorizedFrame`. Retained frames are not written in that section:
  `mqttSendRetainedMsgsToNewSubs` transfers them to the session's replay driver, which
  writes one frame per `c.mu` section. A peer that absorbs each part just before its
  deadline occupies that section for both deadlines. So a PUBLISH frame gets two
  deadlines rather than one, and upstream likewise bounds batches rather than a whole
  queue.
- **A gate-held Will phase can block on something that is not a socket.** `mqttHandleWill`
  reaches `subsBarrier.wait`, which has no elapsed-time deadline. The barrier is
  per-entrant: the wait covers only the SUBSCRIBEs (and CONNECT restores) in flight when
  it sampled, so later traffic cannot extend it; it is bounded by the slowest of those,
  whose duration depends on that processing's own JetStream work (timed requests, a flush,
  attempt-capped retries), not by any elapsed-time figure. It is not created by this
  mechanism and not bounded by it.

`mqttWriteDeadline` is a package-level default with no operator knob. It is a
`var` only so tests can shorten it.

### Unit C settlement-owner lifetime

The terminal-owner exit predicate is:
`retained restriction => active settlement owner OR positive settlement`.
An active owner is an executing attempt, an ACK-resolution handoff, a scheduled
retry, or an exact server owed entry. A cached source record alone is not an
active owner.

`finishTerminalSource` applies this predicate before terminal completion can
consume its continuation. Proven slot absence releases an acknowledged ordinary
allocation's terminal identifier hold independently; output holds and successor
exclusions remain in force. Live/Unknown source work retains its retry or owed
owner, which can settle a Live source using a validated offer reply. An absent
slot alone does not end an unanswered abandoned exchange. Positive source completion or
generation discard discharges the restriction. A successor observed before
terminal establishment hands the source back to ordinary protocol ownership,
without lifting the successor's identifier exclusion. An established terminal
carrier with a Live or Unknown source remains owned and retried, including
when its register has disappeared.

Source suppression is keyed by allocation and source; retries additionally
distinguish acquisition, ACK authority and store epoch. Neither an older
acquisition nor a recovery-only callback can consume a newer ACK's retry.
The final shutdown pass retains entries during attempts and compare-deletes
only completed exact instances. Failed final attempts remain owed.
Connection close is not generation discard. Clear and clean-start reuse share
the generation reset; failed clear does not reach that reset. An epoch mismatch
withholds old work and cannot manufacture completion evidence in the new store.

Abandoned ACK bindings are protocol-routing capabilities while an exchange
awaits its next MQTT packet, not autonomous settlement jobs. Positive ending
or displacement removes the exact binding; unresolved packet-derived work
retains its intent resolver. A competing PUBLISH-terminal result installs
terminal cleanup before releasing the PUBREC resolver.


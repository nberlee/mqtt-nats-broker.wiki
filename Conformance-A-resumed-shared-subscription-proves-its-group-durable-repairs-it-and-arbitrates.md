### A resumed shared subscription proves its group durable, repairs it, and arbitrates

A resume verifies the JetStream group durable behind every shared subscription whose
consumer configuration is still resident on this broker, and refuses the CONNECT before
the CONNACK when it cannot prove the durable exists and is usable
([issue #78](https://github.com/nberlee/mqtt-nats-broker/issues/78)). It then proves that
this broker still **owns** the membership it is restoring, through a classified record
write under the accept transaction's CAS
([issue #79](https://github.com/nberlee/mqtt-nats-broker/issues/79)).

**The self-repair residual is closed for one verdict and retained for the others.** An
**authoritatively absent** durable is recreated rather than refused, so a session whose
group consumer was deleted out of band recovers on its next reconnect instead of refusing
forever. The other two verdicts keep their refusals, and the reasons are the ones that made
them distinct in the first place: a **present but non-canonical** durable may be serving
other members, and a configuration this broker would not have built is not one it may
normalize on their behalf; an **indeterminate** reading established nothing at all, and
recreating on it would turn one broker's transient error into a group-wide change. Both
still recover as soon as the condition clears by any means, and a clean start always
recovers at the cost of the session.

**The messages published while the durable was absent are gone, and the repair does not
recover them.** The messages stream is interest-retained: with no consumer there was no
interest, so nothing was kept. What the repair restores is future delivery, not the backlog.

**Ownership is proven at the write's linearization point, not continuously.** A takeover
that lands after a landed ownership write leaves this broker serving a membership it no
longer holds until it learns otherwise, which is the session-record watch's and its
committed-read backstop's convergence window rather than an admission check.

**The proof does not extend to the consumer.** `CONSUMER.CREATE` and `CONSUMER.DELETE` carry
no precondition field, so nothing binds the durable's existence to the record's ownership.
A durable deleted — or altered into a shape this broker would not provision — at any point
after the last verification or write receives no further check on that operation — the
interval between the ownership write and the CONNACK on a resume, and between the ownership
write and the SUBACK on a live SUBSCRIBE. What detects it later is an operation reaching
the create-and-verify arm: a resume, whose pre-pass classifies every resident shared sid,
or a SUBSCRIBE for a filter this session holds no resident entry for, which creates the
durable and thereby proves it. A **re**-SUBSCRIBE on a filter the session already holds
takes the refresh arm and verifies nothing.

**A durable this broker created and then lost the arbitration for is left in place** — on
**either** path. The live SUBSCRIBE's `!exists` create produces the same state as a
resume's repair. Every available deletion is refuted: the acquisition the create
materialized is the RECORD's, and after a takeover the new owner's record names it, so
releasing it here would retire an incarnation the new owner holds. Leaving it is the least
unsafe option and it is not inert — it holds stream interest and it can accumulate pending
messages until the new owner's connection consumes them or the group's last acquisition is
released, at which point the group record retires the incarnation and the orphan sweep or
the leaver deletes it; a later joiner mounts a FRESH incarnation and never attaches to it.

**A refused resume is answered, but never with a DISCONNECT.** The displacement
DISCONNECT is gated on the CONNACK having been written, which is false for every
refusal inside the CONNECT, so no `0x8E` or `0x89` DISCONNECT is ever sent for one.

What the client gets instead is a v5 **failure CONNACK** carrying a legal reason code
and a Reason String — **within the post-accept-save, pre-success-CONNACK window**,
which is the scope of this claim and no more. In that window the sites are the
register recovery, the restore path, the shared-membership ownership write, the plain
QoS 1/2 reconciliation verdicts and the lifetime grant, and the only one still silent
is the **failed success-CONNACK write**, whose channel is the thing that failed.

**Exits EARLIER in the CONNECT stay silent, and that is a stated residual rather than an
oversight.** A CONNECT refused before the accept save — an unresolved record state, or a
post-clear failure that disposes the old client — returns without a CONNACK. One earlier
exit is answered: a CONNECT whose client-ID gate stays held past its ownership deadline
gets v5 CONNACK 0x89
([issue #155](https://github.com/nberlee/mqtt-nats-broker/issues/155)). Those exits
precede the point at which this connection is bound and its session accepted, which is
the boundary the signal is scoped to
([issue #54](https://github.com/nberlee/mqtt-nats-broker/issues/54)).

A **3.1.1** client still gets a bare close wherever it is refused: its CONNACK has no
reason code above 5.

Three residuals attach to that signal.

- **It deliberately UNDER-claims.** A disposing refusal says "session ownership could not
  be confirmed" even where a child-shaped body was observed. Only a body claiming our
  parent gets the more specific "ownership could not be established; try again". **The
  DISCONNECT and log paths do not over-claim in the other direction**: no route that
  cannot hold the successor asserts a takeover
  ([issue #86](https://github.com/nberlee/mqtt-nats-broker/issues/86)).
- **The Reason String can be dropped for a client with a tight Maximum Packet Size.**
  `mqttMakeConnAckV5Frame` drops it **wholesale** rather than truncating when the frame would
  exceed the client's limit, and suppresses the frame entirely if it still does not fit. Such
  a client learns the reason code and nothing more, or nothing at all; the refusal proceeds
  either way.
- **The failure CONNACK's write does not defer this frame indefinitely, but the frame is
  not bounded.** `writeActionlessFrameBy` reaches `writeSocket`, which installs
  `mqttWriteDeadline`
  ([issue #39](https://github.com/nberlee/mqtt-nats-broker/issues/39)), so a non-reading
  client cannot stall that write for the life of the connection. The signal precedes the
  disposal by design, so such a client still delays this frame while it holds the session
  gate, the open record transaction and, for the reconciliation and lifetime sites, the
  session's residency and its binding — and a local same-client-ID CONNECT waits behind
  it. **No figure is claimed for that delay.** The deadline starts only once `wmu` has
  been acquired, so it bounds neither the preceding mutex waits nor anything else in the
  frame, and nothing bounds how many bounded writes one critical section may contain. A
  non-reading socket is not an unbounded source of the delay; that is the whole of the
  bound. Remote durable ownership is unaffected either way: it is arbitrated by the record
  CAS, not by the gate.

**A delivery admitted before the operation gate was armed can still escape it.** A live
SUBSCRIBE arms its gate before it installs anything, but a delivery callback that has
already completed its final gate check and is then descheduled before its irreversible
send cannot observe a gate armed in between — there is no further wake, and shared QoS 0
does not wait at all. Worked: a QoS 1/2 callback reads both gates open and is descheduled;
the readLoop begins a shared SUBSCRIBE and arms generation N; the callback resumes and
transmits. **The direction is what bounds it**: because arming precedes every install,
that callback was admitted by interest which *predates* the packet — authorised by
whatever operation installed it, the CONNECT that
[issue #79](https://github.com/nberlee/mqtt-nats-broker/issues/79) arbitrates or an
earlier SUBSCRIBE that this one does — and never by the un-arbitrated interest the packet
is about to install. It therefore belongs to the point-in-time-ownership convergence
window above, not to [issue #80](https://github.com/nberlee/mqtt-nats-broker/issues/80)'s
new-interest guarantee. Closing it entirely needs a real callback-admission boundary.

**The operation gate's collateral cost.** While a shared SUBSCRIBE is unresolved, the
connection's *other* QoS 1/2, PUBREL and affine deliveries wait too, and its shared QoS 0
deliveries are dropped rather than waited on — the gate is packet-scoped, not
subscription-scoped, because a shared QoS 2 SUBSCRIBE installs delivery interest before any
subscription exists to hang a flag on. Plain QoS 0 is ungated throughout. A mixed packet
therefore gates plain QoS 1/2 traffic on a shared filter's arbitration.

**A foreign verdict leaves a brief window before the session is detached.** Between the
verdict and `sess.c` being cleared, the session's other shared subscriptions are still live.

**A quiet packet opens its gate even when it left an ancillary record write ambiguous.** A
live shared SUBSCRIBE whose filters all fail may leave such a write behind without installing
or reviving any shared membership — a shared QoS 2 filter provisions the session-affine
delivery path before the group consumer is created, so a provisioning save whose outcome is
never learnt fails the *filter* and continues. Its operation gate opens, because the packet
created no shared interest for the arbitration to be about. The read loop attempts uncertainty
resolution synchronously before enqueueing the failure SUBACK, but **that attempt can itself
return unresolved**, in which case the session stays uncertain and existing delivery interest
may go on serving until ordinary settlement or an ownership observation converges. That
interest predates the packet and belongs to the point-in-time-ownership convergence window
above; [issue #80](https://github.com/nberlee/mqtt-nats-broker/issues/80) makes
no stronger guarantee for it, and withholding it here would give one packet
type a guarantee this broker provides for no other ambiguous record write — while converting
an ambiguous affine provisioning failure into a connection-level refusal, which is a contract
the affine items own.

**What the verification establishes, and what it does not.** It is evidence about the
durable's *configuration*. Ownership is the ownership write's to establish.

**An unsupported record shape is refused rather than repaired.** A session record carrying
a shared group consumer configuration in `Cons` is a format this broker never writes —
shared membership is held in `SharedSubs` alone — and every path that reads one refuses it
and leaves the record untouched: the CONNECT restore, both expiry paths, the
orphan-consumer sweep, and the shared record validator. The same refusal meets a record
whose `shared_subs` values are the pre-transfer numeric QoS rather than a membership
carrying acquisition references. The one path that decides by **absence of a reference**
across the whole record set refuses in the way that withholds its destructive act, because
it may not act on a partial view: the orphan-consumer sweep **aborts its whole pass**. The
recovery is the compatibility boundary's: stop the account's brokers and reset the
broker-owned `$MQTT_*` streams — all seven, which are one recreation unit. This is not a
rolling upgrade.


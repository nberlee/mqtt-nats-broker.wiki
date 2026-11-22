### An in-flight register that names another identifier is refused, never rewritten

`$MQTT.inflight.` addresses a register by the packet identifier its subject names, and
recovery treats a record whose BODY names a different one as unreadable: the identifier is
reserved and the record is kept. Since
[issue #38](https://github.com/nberlee/mqtt-nats-broker/issues/38), every path
that reads a register and then
destroys it — by delete OR by overwrite — is at least as strict. That closes a route by
which a record the reader deliberately preserves could be replaced with a valid tombstone
for the subject's own identifier, which a later resume would read as free.

No broker in this tree writes a register of that shape, which is exactly why meeting one
is treated as uninterpretable state rather than repaired. What an operator would see:

- **A QoS 2 retirement cannot be recorded**, so the exchange's PUBREL is kept rather than
  acknowledged away. The exchange stays recoverable and a restart re-reads it as past
  PUBREC — the outcome a lost retirement is already designed for.
- **A cancellation tombstone cannot be written**, so the fact that the delivery was never
  transmitted is recorded on the session record's nonce verdict instead. That rung is
  sufficient: a later resume still knows not to treat the identifier as an owed delivery,
  while the allocation's unsent marker stands and no output token is outstanding on the
  register ([issue #90](https://github.com/nberlee/mqtt-nats-broker/issues/90):
  otherwise the register is possibly attempted, and its restoration
  retires the verdict as superseded). If neither rung lands, the identifier stays
  reserved for the life of the session, which is the pre-existing cost of an unproven
  cancellation. The same holds for a record that is present but UNREADABLE, and for the
  same reason — a read that failed licenses no conclusion that the register is gone.
- **A resume reserves the identifier rather than claiming or closing it.** The reservation
  is per identifier, not a session-wide withholding: allocation continues around it. What
  is also withheld is the SOURCE — an unclaimed member poisons its whole source group, so
  no member is installed and the source gets no pending mapping, because resolving a
  duplicate by installing its sibling is exactly the guess the grouping refuses to make.
  A later resume that reads the register cleanly settles it.

Each of these is a liveness cost on one identifier or one session, accepted for the same
reason as the teardown refusal above: releasing an identifier on the strength of a record
that could not be read is a silent loss, and a refusal an operator can see is not.


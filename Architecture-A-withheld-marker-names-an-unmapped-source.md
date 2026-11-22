## A withheld marker names an unmapped source

`sess.deferred[(durable, sequence)]` records that an offer reached its delivery callback and
was not transmitted: withheld at the in-flight cap, by the restore or reconciliation gate,
by a refused or stopped delivery lease, or left by a cancelled or abandoned registration.
A freed slot NAKs the marked sequences in stream order (`deferredNaksLocked`, at most the
capacity freed), and a resume NAKs them after its replay (`resendPendingRedelivery`), so
the delivery is re-offered at once instead of after AckWait. It is in memory only, and it
says nothing about DUP, which is the exchange's transmitted bit
([issue #76](https://github.com/nberlee/mqtt-nats-broker/issues/76)).

**The rule: a marker never names a sequence `cpending` maps**
([issue #162](https://github.com/nberlee/mqtt-nats-broker/issues/162)). A mapped sequence
already has an exchange, and that exchange owns its re-offer: every re-offer reaching
`trackPublish` refreshes the entry's own ack subject, and a resume replays the entry from
there. A marker beside it was NAK'd as withheld work, taking a freed slot's NAK from a
delivery genuinely waiting for it and re-offering the exchange early (on MQTT 3.1.1 a
same-connection resend; on 5.0 refused by the resend rule), and a resume budgeted it once
as a replay and again as new work. JetStream honours a NAK on any delivery attempt of a
still-pending sequence, not only the latest, so a superseded attempt's subject still
re-offers.

The rule is enforced where the two maps change, not at the readers:

- **One writer**, `recordWithheldAttemptLocked`, refuses a mapped sequence. Every recorder
  goes through it; a cancellation unmaps its sequence before recording.
- **One mapper**, `mapSourceLocked`, is the only `cpending.put` and consumes the sequence's
  marker. A marker recorded while recovery had not yet mapped the sequence is consumed when
  it does. `trackPublish`'s new allocation also consumes it ahead of the allocator, because
  a successful allocation retires the custody demand only when nothing is left deferred.

So the readers (the freed-slot NAK, the resume's deferred NAKs and its allowance,
`stageDrain`'s I5 drop and the conversion's re-install, and the custody demand latch) see
only unmapped sources. The resume reads its deferred set twice, because its stream lookups
release the lock: it selects what to NAK from the markers still standing under its final
budget lock, so a sequence a delivery callback allocated in that gap is not NAK'd from the
deferred allowance. As for its replay NAKs, the accounting is coherent at that lock, not
through the sends that follow it. Unmapped is not "never transmitted": a terminal-held, disposal-held
or past-PUBREC source is unmapped too, and its marker's NAK re-offers it to its owner, which
keeps the fresh reply or declines it. A re-offer of a mapped exchange that a gate withholds
is replayed by the resume when its entry carries an ack subject; an entry rebuilt from its
register after a restart or a failover has none, and its re-offer waits for AckWait.


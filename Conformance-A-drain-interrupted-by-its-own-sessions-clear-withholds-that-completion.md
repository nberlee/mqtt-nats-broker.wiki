### A drain interrupted by its own session's clear withholds that completion

The drain's finalizer captures its drain and sequence, then does JetStream work to release
the delivery's in-flight register. A `clear()` landing in that window — a discard, an expiry,
a takeover — retires the incarnation the captured state belongs to, and the finalizer refuses
rather than carrying a retired delivery's decisions forward.

Two refusals, and they are visibly different to an operator:

- **Before the release**, the finalize simply reports the delivery as not its own,
  exactly as it does for a drain it never had. Nothing is logged, because nothing was
  attempted.
- **After the release but before the save**, it logs *"withholding the completion of
  drained sequence N ... the session was cleared while its in-flight register was being
  released"* and leaves the source unacknowledged. The register release already happened
  and is not undone; what is withheld is the claim removal and the acknowledgement.

**The cost** is that the source message stays pending and is redelivered. The retired
incarnation's own claim state is left untouched, so nothing about the fresh session is
disturbed. That is strictly better than the alternative the second refusal exists to prevent:
saving a retired delivery's decisions into a fresh incarnation's record.

**What neither refusal covers** is a genuinely live owner of the same register on another
broker — naming cannot separate that actor from this one, and it stays
[issue #40](https://github.com/nberlee/mqtt-nats-broker/issues/40)'s predicate.


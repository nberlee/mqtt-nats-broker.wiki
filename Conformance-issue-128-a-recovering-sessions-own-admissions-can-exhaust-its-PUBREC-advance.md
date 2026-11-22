### issue #128: a recovering session's own admissions can exhaust its PUBREC advance

**Accepted, nonblocking; not fixed.** A successful PUBREC is recorded by one authority
transition (`intendPubRelSlot`), which re-attempts in line up to eight times, spaced
10-25 ms, and on exhaustion rolls the PUBREC back and closes the connection with
DISCONNECT 0x80 (unspecified error). The attempts lose CAS conflicts, and the writers that
win them are the same session's foreground operations: while a resuming session's
redeliveries are admitted and acquired, each rewrites the authority and its registers. The
foreground-priority protocol (`announceForegroundAuthority`) makes the retained background
writers yield to the PUBREC advance; it does not make these yield, so they can defeat all
eight attempts.

What the client sees is the connection close. The exchange keeps its durable phase and its
identifier, and no message loss was observed. Whether the next reconnect then recovers was
**not measured**, so nothing here promises that it does.

The path is an ordinary one: a QoS 2 subscriber reconnecting with redeliveries and
PUBRELs owed. In the JetStream path benchmark's session-recovery load (a subscriber
offline with 8 QoS 1 and 2 QoS 2 messages and 2 owed PUBRELs, reconnecting; 5 warm and 5
cold rounds a trial; pinned standalone), the budget was exhausted on the code before
that item in 4 of 30 trials, and in 6 of 30 on an intermediate version of the item's
changes (one that still carried two optimizations the item then dropped), in randomized
interleaved blocks. The occurrence on the earlier code is confirmed; whether the item's
changes alter its frequency is unresolved, and the proportions are this workload's, not
a production failure rate. Evidence of message loss, corruption or a persistent
inability to recover would reopen the classification. Dossier:
[issue #139](https://github.com/nberlee/mqtt-nats-broker/issues/139), "[issue #128](https://github.com/nberlee/mqtt-nats-broker/issues/128)".


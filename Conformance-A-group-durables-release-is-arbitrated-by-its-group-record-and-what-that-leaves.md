### A group durable's release is arbitrated by its group record, and what that leaves

A group consumer's release is arbitrated by a group record per logical group (physical
incarnation, holder count, retiring incarnations), a per-generation acquisition ledger
the teardown seals, and release verdicts in the session record executed against those
two — `docs/ARCHITECTURE.md`, "A group durable is held by arbitration, not counted by a
scan". No record's readability spares another group's durable; a release removes exactly
the acquisition its verdict names rather than deciding about other sessions; and a
delete is issued only for an incarnation the record has moved into `retiring`, while a
join names the incarnation it CASes the record against, so a late delete can never reach
a successor. [issue #84](https://github.com/nberlee/mqtt-nats-broker/issues/84)'s
separation of the local release from the consumer's fate stands (a refusal never strands
this session's own state), and
[issue #85](https://github.com/nberlee/mqtt-nats-broker/issues/85)'s
surviving-membership property still decides the LOCAL half; neither decides an
acquisition, which is released unconditionally.

**What the mechanism leaves, stated.**

1. **A delayed `CONSUMER.CREATE` for a retired incarnation** — a create issued before the
   incarnation retired and delivered after — exists until the orphan sweep's grace window,
   when the sweep derives its retirement from the group record and deletes it. No member
   attaches to it: a later joiner mounts a fresh incarnation with its own name.
2. **A `retiring` entry whose consumer delete was ambiguous waits for the sweep.** The
   leaver stops at the ambiguity and leaves the entry standing; the sweep's retirement pass
   repeats the delete (a consumer already gone classifies as gone) and clears the entry.
3. **A release verdict left by a crash between its record write and its execution is
   executed by the next resume of that session, or by the orphan sweep's verdict pass once
   the same verdicts have been observed on two consecutive passes** —
   independent of the consumer's age and of the record's connection status, since a hard
   crash leaves `DisconnectedAt == 0` on a record nothing else revisits when the session
   never expires. During that window the consumer stays alive and holds interest; this is
   the same order of window as the orphaned-consumer residual.
4. **ONE client-visible refusal.** A join that must MOUNT a new incarnation while its
   group's `retiring` list is full (sixteen entries) first finishes the entries it can
   inline and otherwise fails that filter with a retryable reason. It is reachable only
   after sixteen consecutive ambiguous retirements of one group's incarnations, each left
   by a leaver whose delete was ambiguous and not yet finished by the sweep.
5. **A group durable is withheld where no readable, valid lifecycle authority licenses its
   deletion.** The orphan sweep deletes a group consumer only under its group record
   (`sweepSharedConsumers`, `shared_lifecycle_sweep.go`): it finishes the retirement of an
   incarnation the record reads `retiring`, and deletes one the record derives retired (a
   delayed create that landed after retirement). Everything else is retained: the live
   incarnation, an ordinal the record never issued, a group record that is absent or will
   not read or validate, and the pre-transfer name with no incarnation (an unsupported
   persisted shape, refused and reported). Such a durable and the interest it retains stay
   until its record licenses a deletion or an operator removes it.

**Storage accepted, stated.** One group record per logical group ever created in the
recovery epoch, never deleted within it: no expiry could tell a dead group from a live
one without rebuilding the inference from absence the mechanism removes. One acquisition
ledger per session generation that acquired, purged when that generation retires
([issue #133](https://github.com/nberlee/mqtt-nats-broker/issues/133)); a generation that
never acquired has none. And one `$MQTT.shared.` installation on the critical path of an
accepted CONNECT whose generation's ledger stands.


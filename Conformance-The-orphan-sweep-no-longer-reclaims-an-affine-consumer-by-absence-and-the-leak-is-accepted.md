### The orphan sweep no longer reclaims an affine consumer by absence, and the leak is accepted

**[issue #40](https://github.com/nberlee/mqtt-nats-broker/issues/40) course E.**
`deleteOrphanQ2AffConsumers` was removed outright, so the sweep's
candidate-reclamation route no longer deletes a `$MQTT_Q2AFF_*` consumer. What replaced
it is nothing: the route is gone rather than guarded.

**Scope of that statement, precisely.** It is about the reclamation route, not about
reachability from the sweep. Teardown-marker adoption still runs `deleteTeardownTargets`,
which deletes `t.q2AffDur`, so a sweep pass can still cause an affine consumer delete. That
route is pre-existing and unchanged, and it is **not** claimed to be race-free: a won
`claimTeardown` authorizes proceeding with lifecycle teardown relative to the claimed record,
but it does not fence a stale same-affine-generation peer's `beginQ2AffOp` and create-only
claim CAS, so `discardQ2AffClaimsFor`'s scan can be outrun. That window belongs
to **[issue #40](https://github.com/nberlee/mqtt-nats-broker/issues/40)**,
with the proof-to-ack residual below behind its second half.

**Why there is no guarded version.** `$MQTT_out` is interest-retained, so deleting an
affine consumer destroys the acknowledged QoS 2 payloads it holds, and no positive
authorization for that delete is available. A retirement proof is structurally unavailable
— a generation's standing is about the **session** generation while the consumer is keyed
by an **affine** generation that outlives incarnations. Consumer metadata has the same
mismatch. `NumPending == 0` is an instantaneous observation, not a fence.
`discardQ2AffClaimsFor` installs no fence against future claim creation, so a stale owner
can create a fresh nonterminal claim after its verification scan. A record re-read cannot
distinguish "no session" from "a live session whose record is absent", and the
`ConsumerInfo.Created` instance fingerprint cannot see an **adoption**, since provisioning
is a create-or-update that leaves it unchanged.

**What leaks is an unbounded CORRELATED population**, not a consumer alone:

1. the `$MQTT_Q2AFF_*` consumer;
2. its interest-retained copies on `$MQTT_out`;
3. the claims on `$MQTT_qos2assign` whose copies remain present. `reapable` requires
   **both** `SourceAcked` and the copy to be authoritatively absent — "a copy that still
   exists keeps its claim, whatever else is proven" — and the old delete is what used to
   make those copies absent. The surviving `discardAbsentWinnerClaim` keeps **creating**
   this population, so it is not merely a pre-change shape.

There is **no automatic consumer backstop**: the affine consumer's `InactiveThreshold` is
deliberately zero and `$MQTT_out` refuses any `ConsumerLimits.InactiveThreshold`, so
nothing ages it out.

**It is not categorical, and the qualifiers are load-bearing.** Successful teardown
(`deleteTeardownTargets` still deletes `t.q2AffDur`), rollback and a successful unwind
remain authorized deletion routes; a consumer reaching one is still collected, and its
claims become reapable **once `SourceAcked` is also proven** — a consumer delete removes
only the copy-side blocker. **Adoption is not a deletion route**, but it is not inert
either: a completed delivery after it (`mqttFinishQ2AffineDelivery`) records completion,
confirms the copy acknowledgement and reaps the claim, and
`settleRetiredAffineRegister` can do the same on its own retired-register evidence. The
claim sweep also revisits such a claim every pass, though it cannot itself remove a
present copy.

**One class has no backstop at all, and it is stated as a class rather than a list**:
every authorized cleanup route that **fails** after dropping the durable or in-memory
reference, with no retry anchor. Its known members are the unused-path unwind's `dispose`
failure arm, `finishQ2AffineUnwind`'s failed consumer delete, and provisioning rollback's
failed minted-consumer delete. Each logs that the consumer is retained and must be removed
by hand.

**Why this is accepted.** The alternative is an unclosed destruction path for acknowledged
messages, which also manufactured
[issue #68](https://github.com/nberlee/mqtt-nats-broker/issues/68)'s claim-without-copy
precondition. A leak is preferred to a loss, and
[issue #40](https://github.com/nberlee/mqtt-nats-broker/issues/40) takes the same trade
for the general session classes — see "Orphan reconciliation retains session-generation
state without retirement proof" above.


## Only a held successor licenses a takeover claim

`0x8E` "session taken over by a new connection" is the one DISCONNECT reason that tells a
client to **stop reconnecting under this session**. A record-derived "not ours" verdict
never licenses it: for a record that could not be read, was absent, did not decode, sat at
or below our base, or moved to a body that is merely valid-shaped,
`classifyRecordLineage`'s negative verdict says that *nothing is established*.

**The rule.** `mqttDisposalTakenOver` and the takeover's Will settlement
(`mqttSettleWillOnTakeover`, which destroys only an armed Will) are licensed only by
an in-process, causal, same-client-ID replacement in which this broker holds **both** the
connecting client and a **non-nil** displaced client, under the client-ID ownership gate.
That is `discardTakenOverClient`, whose two callers are the ordinary `mqttProcessConnect`
takeover and the re-drive's T1b. No persisted record shape is positive successor evidence.

The rule is structural rather than asserted: `mqttDisposalTakenOver` has one reader,
`mqttNotifyTakenOver`, which has one caller.

**Why no predicate over the record works.** The obvious candidate is a usable record above
our base whose digest differs, whose `WID` is non-empty and differs from `ackWID`, and
whose `PWID` names `ackWID`. That identifies a **child-shaped body**, not proven ownership:
`createOrRestoreSessionWithin` adopts `WID`/`PWID` without validating provenance, valid-shaped
bodies arrive through unconditional publication, and `storeFramedSessionMsg` replays
acknowledged bytes verbatim. So the claim is not narrowed by a better classifier; it is
withdrawn from every route that cannot hold the successor.

**The fourth vocabulary.** `mqttDisposalOwnershipUnsettled` carries `0x89` and
`mqttReasonStrOwnershipUnsettled`, and says what those routes actually know: this broker
may no longer write the record, and nothing established who may. It is a separate value
from `mqttDisposalForked` on the `mqttDisposalTeardownIncomplete` precedent — same code and
text, different name, because the name is read at the call site as the claim being made —
and it **mints nothing**, because a fork grant is a repair anchored to a record proven to
claim our parent.

Both `0x89` vocabularies therefore share a reason code, which makes two things load-bearing.
The fork bit travels **explicitly** from the classification to the mint rather than being
recovered from `voc.reason`; recovering it would mint a grant for every unsettled record.
And a test that asserts only the reason code can no longer tell them apart, so the claim
assertions read the Reason String too.

**The Will follows the licence, not the vocabulary.** A displacement that cannot prove a
successor may not suppress a Will either — the same rule the shared-membership Forked and
Local arms state ("neither demonstrates another owner, so neither disposes and neither
discards the Will: suppressing it here would be silent loss").

Every disposal that goes through the prepared disposition chooses exactly one typed
`mqttWillAction` and executes it in a second phase. Two rows of the table below are
reached WITHOUT one and are marked as such: the licensed takeover discards through
`discardTakenOverClient`, and the pre-CONNACK refusal discards in
`mqttAbortAcceptedConnect`. A third route, the remote-persist eviction, takes the
record-derived row's actions from its own tail rather than from a disposition. What the
table states is the ACTION each class owes, not the mechanism it reaches it by:

| Disposal class | Live bound Will | Parked deferred action | Reached through |
|---|---|---|---|
| Licensed takeover | discard, keeping the already-owed-now exception | dropped — the takeover owns it | `discardTakenOverClient`, not a disposition |
| Record-derived: unsettled or forked | consume normally | discharge against its ORIGINAL deadline | the prepared disposition, or the eviction tail |
| Teardown-incomplete | consume normally | discharge | the prepared disposition |
| Pre-CONNACK refusal of the ARRIVING connection | discard — no session was granted | n/a | `mqttAbortAcceptedConnect`, not a disposition |

**Phase 1 / phase 2, and why.** `disposeForeignStateLocked` runs the identity check first,
then extracts the stale client and any parked action and chooses the action — all inside
one `sess.mu` critical section, so a competing disposal cannot observe a half-prepared
object and claim the same Will. Nothing irreversible happens there. Phase 2 executes the
action **outside** `sess.mu`, with the caller's record transaction already closed and the
ownership gate still held: the consume does JetStream work, and the discharge would
self-deadlock on a fence its caller holds. A disposition whose identity check refused
carries `mqttWillActionNone` and discharges nothing.

The ordering at every caller **that holds an ownership gate** is `phase 1 → end record
transaction → Will action → release the ownership gate → notify and close`. Inside
`mqttProcessConnect` that is two defers rather than one tail: the notify/close tail is
registered before the gate-release defer and the Will phase after it but before
`defer endAcceptTx()`, so LIFO produces exactly that sequence.

The remote-persist eviction is the one record-derived route where that ordering does not
apply, and its contract is the **inverse**. It decides under `as.mu`, detaches inside that
section, and runs its Will action from a tail that executes once the record token and every
lock are released — so no ownership gate is held there at all, and asserting one would
assert something false. What it shares with the gated callers is the fence: the record
transaction is CLOSED before the action, because both the discharge and the consume do
JetStream work. Two oracles pin the two contracts, and each would fail if given the other's
route.

`mqttAbortAcceptedConnect` discards the **arriving** connection's Will, because no session
was granted to it. That is why the rule above is scoped to the *displaced* session's Will:
on a pre-CONNACK disposing arm both are in play and they take opposite actions.

`dischargeDeferredWill` is extracted from `applyDeferredDisconnect`'s lower half and is
Will-only: no clear, no save, no purge, no re-park, and no record fence.
`applyDeferredDisconnect` calls it too, so the discharge exists once. Re-park is
deliberately absent — phase 1 has already deresidented the session, so putting the action
back would strand it where no pass can reach it.

**What this costs, and it is a real cost.** A genuine remote takeover — another broker
really did take the session, and this broker sees its record — is now reported `0x89` and
its old connection's Will is **published** rather than suppressed. The client is invited to
reconnect against permanently unclassifiable state. That is accepted deliberately: this
broker cannot tell that case apart from a forged, replayed, unrelated or malformed record,
and telling a live client to stop reconnecting on evidence that establishes nothing is
worse. Stated in `docs/CONFORMANCE.md`.


## The 3.1.1 forced leave is a convergence obligation, not a CONNECT exit

Force-leaving a resuming 3.1.1 client's shared memberships is **broker-side hygiene the client
neither asked for nor can observe**. Its failure therefore owes the client nothing, and the
connection is refused only where refusing is the right answer — never merely because a write
did not succeed.

**The definite bucket cannot contain a transient store failure**, and that fact is what shapes
the whole mechanism. `persistRecord` arms *uncertainty* for every non-CAS-rejection store
error, so an ordinary "JetStream was briefly unavailable" classifies as **ambiguous**, not
definite. What is left definite is exactly: 10071, 10164, and refusals that never reached
JetStream at all.

| Outcome | Disposition |
|---|---|
| landed | commit the leave |
| **ambiguous** | register the landed continuation **first**, then resolve **in line under the CONNECT's own transaction**; continue only on *ours* |
| **10164** (contention) | the bounded re-read/retry classifies it; continue only on *landed*. An unclassifiable outcome parks the continuation **before** returning |
| **10071** (the subject moved) | classify the lineage, dispose with the fork or the ownership-unsettled vocabulary (takeover-or-fork before [issue #86](https://github.com/nberlee/mqtt-nats-broker/issues/86)), refuse |
| any other definite | roll the removal back inside the still-open transaction, and refuse |

Two properties hold the design together. **Continue only on proof**: no arm proceeds
with an
ownership question outstanding, which is why the restore gate can wait for the settlement
rather than needing a second admission barrier. And **one property, not an
enumeration**: the
commit's own register cleanup performs record writes, so rather than threading classified
results back through three helpers, the caller asks the *session* whether anything it did
leaves the connection unable to serve — `recordStateBlocksServing`, one lock-safe
accessor over
"unresolved write **or** armed rejection". That covers writes this code never named, including
ones a later change adds; it does not cover a pre-store refusal, and does not need to, because
none of those is evidence about ownership.

The CONNECT may resolve inside its own transaction where a SUBSCRIBE or UNSUBSCRIBE
defers to
the readLoop, and the difference is structural: `mqttResolveAfterPacket` runs *after*
`mqttProcessConnect` returns, but the resume work inside it needs a resolved session
first. The
CONNECT already resolves once for that reason before its accept transaction is opened; this
ambiguity arises *inside* that transaction, so the in-transaction resolver body is the form
that fits.

Every refusing arm owes the restore verdict its terminal, and owes it as
`abandonRestoreGate` **alone**: post-CONNACK there is no licence to discard the Will or clear
acceptance. Waking the withheld deliveries is the point — parked, they wait out their bound,
find the session detached, and can no longer record themselves as never transmitted, so their
redelivery reaches the client marked DUP.

### The pre-CONNACK refusal signal

A v5 client is told **why** its resume was refused, at every refusal in the
**post-accept-save, pre-success-CONNACK window** — which is the scope of this claim, and
exits earlier in the CONNECT are a stated residual in `docs/CONFORMANCE.md`. In that window
the sites are: register recovery, the shared-ownership disposing, unresolved
and
local arms, the **plain QoS 1/2 reconciliation verdicts**, the **lifetime grant**, and the
restore path. Without it a permanently unrestorable session is an endless
silent close, and a clean start — the recovery — is a choice the client can only make if it
knows there is something to recover from.

Two limits are structural rather than chosen. It is **v5 only**: a 3.1.1 CONNACK has no reason
code above 5, so that connection gets a bare close. And the code must be one a CONNACK may
legally carry — `0x89` "Server busy" is permitted and keeps "reconnect and resolve this"
exactly, but `0x8E` "Session taken over" is DISCONNECT-only, so nothing here can tell a client
"stop reconnecting".

**What the client is told is NOT the disposal vocabulary, and that separation is the
mechanism.** The vocabulary's bundled contract — reason code, Reason String, log line, close
state — governs the **DISCONNECT**. The CONNACK is a separate projection, and it has its own
two-value vocabulary (`mqttPreConnackRefusal`):

| Outcome | CONNACK | Reason String |
|---|---|---|
| a body claiming our parent | `0x89` | "session ownership could not be established; try again" |
| any other disposing verdict | `0x83` | "session ownership could not be confirmed" |
| local, unresolved | `0x83` | the step's own diagnostic |

The reason the projection exists rather than forwarding `mqttDisposalTakenOver.reasonStr`
is
that most arms reaching a disposing verdict never established a takeover: the rejection is
also reached when the record could not be read, was absent, did not decode, was released,
or
sat at or below our own base. Sending that text would make this mechanism's whole purpose
false. `preConnackRefusalFor` is exhaustive with no `default`, because a default is exactly
how a new outcome would inherit an ownership claim it has no evidence for; an unlisted
outcome reaches a loud log and a bare close instead.

**One exit stays silent, deliberately**: the **failed success-CONNACK write** has no channel
left to explain itself on — the channel is what failed.

`reconcileResumedConsumers` and `applyRequestedLifetime` each **report** an outcome and a
vocabulary rather than disposing the session internally: a disposal before returning would
schedule a `closeConnection` that wins the race with a CONNACK the caller enqueues, and
a single verdict for a takeover and a fork would leave the caller unable to project the
right code. One caller-side sequence — `refuseDisposing` — runs **abort, then signal,
then dispose**, in that order, for all three
disposing pre-CONNACK sites (the shared-membership ownership write included). The order is
load-bearing at every step: the abort discards this connection's Will before the close it
schedules can publish it, the signal precedes any scheduled close, and the disposal is last.

The CONNACK deliberately **under-claims** — it says ownership could not be confirmed even
where a child-shaped body was observed — and the DISCONNECT and log paths do not
over-claim in the other direction: see "Only a held successor licenses a takeover claim"
([issue #86](https://github.com/nberlee/mqtt-nats-broker/issues/86)).

The classification behind those two sites is one function, `classifyGatedRecordSave`,
shared by
the reconciliation phase and the lifetime grant: both split 10071 from 10164 identically,
and
written twice a new CAS kind would have to be found twice.
`proveSharedMembershipOwnership` deliberately keeps its own copy — unifying that third
consumer is what let an unclassifiable rejection reach
[issue #80](https://github.com/nberlee/mqtt-nats-broker/issues/80)'s
live-SUBSCRIBE Foreign arm
and
change **Will disposition**, which is a different question and [issue #86](https://github.com/nberlee/mqtt-nats-broker/issues/86)'s.


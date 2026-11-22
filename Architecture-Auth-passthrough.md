## Auth passthrough

On CONNECT, the MQTT username/password are used to dial a per-client `*nats.Conn`, and the
broker then asks that connection **who it is**: `$SYS.REQ.USER.INFO` answers with the
bound NATS account and the identity's publish and subscribe permissions. That one request
is what makes the rest of this section possible.

The request is made twice: once on the service connection at startup, **before
the MQTT listener opens**, to learn the account the broker's own streams live
in; and once per CONNECT on the client's connection, inside
`authorizeClient`, before the CONNECT is accepted.

### The identity snapshot

What the answer yields is a **snapshot**, taken once and never refreshed:

- **the bound account**, compared for exact equality with the service account. A mismatch
  refuses the CONNECT. This is the v1 same-account constraint below.
- **the publish permissions**, which gate every MQTT-originated publication.
- **the subscribe permissions**, whose DENY side is evaluated per message on the
  service-owned delivery routes. The ALLOW side is not re-evaluated: NATS
  already applied it when it accepted the subscription.

**Every unknown refuses the CONNECT**, and the list is exhaustive rather than
illustrative: a request that times out or errors, an undecodable body, an API
error, an empty user, an empty or mismatched account, a permissions object
present but missing a direction, a permission entry that is not a valid subject
filter, or a reported expiry already elapsed. A malformed deny that merely
"matches nothing" would be a fail-open, so it is refused rather than compiled.

A permissions object that is **absent entirely** is the shape a server with no
ACLs configured emits, and it means unrestricted. That is the default
deployment, so reading it the other way would refuse every publish everywhere.

### A refused CONNECT is told which refusal it was

MQTT 3.1.1 [3.1.4] says a Server whose authentication or authorization check fails
SHOULD send a CONNACK with a non-zero return code before it MUST close; 5.0 [3.1.4]
says it MAY send one with a reason code of 0x80 or greater. The broker sends it at both
versions ([issue #65](https://github.com/nberlee/mqtt-nats-broker/issues/65);
the 5.0 non-normative suggestion to stay silent was weighed and not
taken, consistent with every other refusal CONNACK this broker writes). Each refusal
branch of `authorizeClient` returns its own `mqttConnectRefusal`, carrying both codes,
because the versions do not map one to one: a credential the server does not accept is
0x86 in 5.0, while 3.1.1's 0x04 is defined as MALFORMED credentials, so a well-formed
wrong password is 0x05 there.

| Refusal | 3.1.1 | 5.0 |
|---|---|---|
| the dial was refused with `nats.ErrAuthorization`, `ErrAuthExpired` or `ErrAuthRevoked`, and the client sent a user name | 0x05 | 0x86 |
| the same with no user name: the credential refused is the deployment's default, not the client's | 0x05 | 0x87 |
| the identity answer is one the broker refuses: another account, no identity, user or account, a malformed permissions object or filter, an elapsed lifetime, an error reply, an undecodable body | 0x05 | 0x87 |
| admission could not be completed: the service account is not established, the per-client connection is down before or during discovery, the identity request went unanswered (`errMQTTIdentityUnavailable`), or the dial failed for any other reason | 0x03 | 0x88 |

The Reason Strings are fixed and generic; the identity's user and account go to the log,
never to a peer that has not authenticated. The CONNACK goes through the CONNECT's own
`sendConnAck`, whose verdict and trace both require the write to have succeeded, and the
connection is then closed. A CONNECT that lost to the CONNECT deadline is refused before
`authorizeClient` and stays silent: it never authenticated.

**The refused connection's handlers are disarmed before it is closed.** The handlers
below exist to tear the MQTT connection down when an ADOPTED per-client connection goes
away. A refusal never adopts its connection, and closing it with them armed fired the
closed handler, which closed the MQTT socket asynchronously under the refusal CONNACK.
nats.go reads both handlers under the connection's lock when it closes, so clearing them
first means the close dispatches neither. A handler that had already fired (the
connection dropped during discovery) can still close the socket first; the CONNACK
write then fails and is reported as not written.

### The snapshot's validity is the connection's validity

A per-client connection reconnects indefinitely and re-authenticates each time,
potentially under changed permissions, so a snapshot outliving its connection
would authorize service-owned stores on behalf of an identity that no longer
holds. The broker therefore installs a disconnect and a closed handler on the
connection it dialled (removed again before closing a connection it refuses, above),
and either firing **closes that MQTT connection's socket** - `c.rawConn.Close()` only,
leaving the ordered teardown to `readLoop`, exactly as the CONNECT deadline does.

The cost is that an MQTT connection does not survive a transient NATS outage. That is the
fail-closed direction: the client's QoS 0 traffic would stop silently for the duration
anyway.

The service connection carries an epoch too, and it holds two things: the
**account** it is bound to, and whether that is currently known. A disconnect
marks it unknown; the reconnect handler re-asks and restores it only for the same
account. Every snapshot records the account it was discovered against, and every
publication gate, every delivery guard and every Will discharge requires that
account to still be the current one, so an identity established for one account is
not knowingly used to authorize a write into another, and a reconnect into a
*different* account invalidates and closes every auth-passthrough client.

That check is not, however, atomic with the write it guards, and this document must not
claim it is. Between the check and the socket, a write can be held by the service
connection's reconnect buffer, by the JSA send queue, or by a per-client reconnect buffer,
and flushed after the connection has come back on a different account. Closing that
absolutely needs the authorized account carried through the transport and validated at
emission, which the broker does not do. It is a stated residual - `docs/CONFORMANCE.md`,
residual 7 - and it requires an operator to repoint the service credentials while the
broker runs; the remotely-reachable failures this section otherwise describes are closed.

The binding is the ACCOUNT and deliberately not a per-reconnect incarnation. A
per-reconnect generation would advance on an ordinary same-account reconnect, refusing
every live client's publications and withholding its deliveries permanently, with no event
that would ever restore them. What the rule names is the account, so that is what is
compared, and a reconnect into the same account is a non-event.

Invalidating on the disconnect rather than on the reconnect is what makes this
work at all: nats.go resends subscriptions and flushes its reconnect buffer
**before** it queues the reconnect callback, so a callback that discovers an
account change discovers it after the buffered effects have already landed in the
new account.

`UserInfo.Expires` is a remaining duration truncated to seconds. A **negative**
value is an identity the server already considers expired and refuses the
CONNECT. **Zero** is refused by nothing, because it means both "no expiry" and
"under a second remains" and cannot be told apart; a positive value additionally
arms a timer that invalidates the snapshot, and for zero the connection lifecycle
above is what carries the guarantee - an identity that really expires loses its
connection.

### What a deployment must allow

Auth passthrough imposes four requirements on every MQTT identity. They are stated as
lists in "The permission contract"; this section is why.

**It must be able to publish `$SYS.REQ.USER.INFO`.** It does not need to subscribe
to anything: the reply is collected on the SERVICE connection, under a
`$MQTT.uinfo.` inbox, because the server decides whose identity to report from who
*published* the request. That placement is not incidental - an MQTT `#`
subscription maps to the NATS wildcard `>`, which matches `_INBOX.>`, so a default
request/reply inbox would deliver one client's identity and permission lists to
another as an ordinary MQTT message.

**It must be DENIED publish on `$MQTT.>`. This is a security prerequisite, and the
broker cannot check it.** The reply is an unsigned message on an ordinary account
subject, and a request to `$SYS.REQ.USER.INFO` is observable to an account
subscriber - measured, not assumed. So a principal able to publish into the
reserved namespace can race the server and answer for any client, and a
fabrication claiming "no permissions configured" reads as unrestricted.

**No test applied to the reply can detect this**, because every such test is one the
forger also controls. Accepting a reply only if the identity it describes could not have
published it is not sound: a reply claiming `allow: [">"]` with
`deny: ["<that exact inbox>"]` satisfies it while granting everything else. A test an
attacker can satisfy is worse than none, so the broker applies none.

What makes this safe is the deployment. The deny is required for a strictly stronger
reason than identity spoofing: **a principal who can publish to `$MQTT.>` can already
forge session records and JSA traffic directly**, so spoofing an identity gains it nothing
it did not already have. An account whose MQTT users are unrestricted has no isolation to
protect, with or without this mechanism.

**It must also be DENIED the JetStream API: publish and subscribe on `$JS.>`, and on
`$KV.>` and `$O.>`.** An MQTT topic maps onto a NATS subject, and a client's publishes
ride its own per-client connection, so an anonymous client publishing to
`$JS/API/STREAM/DELETE/$MQTT_sess` sends a stream DELETE as the default user. In the
service's account that deletes the broker's session stream, which is worse than any
forgery: it was witnessed against an ACL that denied only `$MQTT.>`, and
`cmd/mqtt-nats-broker/deployment_acl_test.go` checks that the shipped ACLs defeat it.
`$JS.>` covers the domain-qualified API (`$JS.<domain>.API.>`) and acknowledgement
subjects; `$KV.>` and `$O.>` are the key-value and object-store data subjects, denied
as default isolation. These prefixes cover the
server's own names; an operator who exposes an administrative service or the JetStream API
under other names (account imports, subject mappings) must deny those names too. The
broker does not refuse such topics itself: the deployment ACL is the boundary, and a
prefix list in the broker would be a second, always incomplete statement of it.

**It must have no response permissions (`allow_responses`).** nats-server consults an
identity's response permissions after its explicit publish deny, so an identity allowed
responses that is sent a request carrying a `$MQTT.` reply can publish into the
namespace the deny above closes. That is the forgery the `$MQTT.>` deny exists to stop.

**The NATS URLs carry no credentials, and the broker refuses any that do
([issue #129](https://github.com/nberlee/mqtt-nats-broker/issues/129)).**
nats.go presents a URL's userinfo (user and password, or a token) in place of the
credentials passed as options (`connectProto`), and every per-client connection dials
the configured URLs (`Backend.DialClient`). So a credential in `-nats` would
authenticate every MQTT client as that identity, a wrong password included, and the
CONNECT-time permission snapshot would describe it. Witnessed against a real server
(`TestURLCredentialsOverridePassthroughCredentials`). `internal/config` refuses userinfo
in every entry at startup, judged the way nats.go reads it (comma-split, trimmed, a
scheme assumed when `://` is absent), and names a refused entry by position and host,
never by content. The service identity is given with `-nats-user`/`-nats-pass` or
`-nats-creds`. This is the only check: no configured URL carries userinfo, so the
servers a cluster advertises have none to inherit (nats.go copies the current URL's
userinfo into an advertised URL that lacks it). An advertised URL with its own userinfo
is outside it: that is the NATS deployment speaking, and a server already decides every
identity's permissions.

**Nothing printed before validation repeats a configured secret.** The usage text (`-h`,
or any flag-parse error) shows each flag's built-in default, never the value the
environment supplied, so neither a URL credential nor
`MQTTNB_NATS_PASS`/`MQTTNB_DEFAULT_PASS` appears there. A flag-parse error is restated
without the argument it rejects (the flag package's own diagnostic, which quotes it, is
discarded): the kind of failure, and the flag's name only when the broker defines it.

The service connection is exempt: it is the thing that writes that namespace (its
grant is the permission contract's service row), and its own identity is established at
`Start`, before the listener opens, so no MQTT client of this broker exists to race it.

No system account needs configuring - nats-server supplies a default `$SYS`, and
the recommended ACL in `test/conformance/nats.conf`
(`allow: [">"], deny: ["$MQTT.>", "$JS.>", "$KV.>", "$O.>"]`, both directions)
satisfies all four requirements; the embedded image's baked configuration denies the
same four subjects. With `-auth-passthrough=false` none of this protects anything: every client
acts as the service identity.

A blanket `deny: ["$SYS.>"]` on publish prevents the bootstrap and **cannot be
carved back with an allow**, because NATS evaluates deny before allow. Such a
deployment refuses every CONNECT, with the violation named in the log.

With `-auth-passthrough=false` there is no per-client identity at all: every
client rides the service connection and acts as the service identity, so no
per-client enforcement is possible and none is attempted. That mode assumes the
service credential is trusted and suitably privileged.

### Identities from another account, and operator (JWT) mode

**An identity from another account is refused before the comparison is reached.** The
server answers `$SYS.REQ.USER.INFO` in the requester's account, and the broker collects
the reply on the service connection, in the service account, so for such a client the
reply never arrives: the request times out (`mqttUserInfoTimeout`, 2 s) and the CONNECT
is refused with that timeout in the log. The account comparison above is the backstop
for a reply that does arrive; only `TestIdentityShapesThatMustRefuseConnect` reaches it,
and end-to-end fixtures pass with it deleted.

**Operator mode changes nothing in the broker.** The service connection authenticates
with `-nats-creds`. An MQTT client's user name and password mean nothing to a server
that trusts JWTs, so a per-client identity exists only through an **account auth
callout**: the server's `default_sentinel` (a bearer user of the callout account) is
presented for a connection that carries no JWT, which sends it to the callout, and the
callout issues a user JWT into the service's account. The broker then reads that
identity like any other; USER.INFO names the account by public key, and that is what is
compared. `docs/AUTHENTICATION.md` documents the deployment and
`TestOperatorModeAuthCallout` builds it.

### The security principal is account plus client ID

A session is resumable by any credentials in the same account presenting the
same client ID. MQTT 5 [4.3.3] / [5.4.2] recommends authorizing access to the
Client Identifier, since it grants access to session state; binding a session to
a stable NATS principal would require persisting that identity, which the
compatibility boundary rules out. The boundary is therefore stated rather than
enforced: **account + client ID** is the principal.

### Publishing: authorize every effective subject before the first effect

The rule is a property, not a list of call sites:

> Before the first live or durable effect, the snapshot must authorize **every
> effective application subject** the publication will create.

The set is not always a singleton. A Sparkplug birth publication also derives,
publishes and retains a `$sparkplug/certificates/...` subject on the service
JSA, and a Will whose topic is a birth topic does both - so an allowed Will with
a denied certificate subject is one publication with two effective subjects.

Where the gate sits:

- **QoS 0 and QoS 1** - in `mqttProcessPub`, before the QoS switch, so it
  precedes the live fan-out, the retained store and the `$MQTT_msgs` store.
- **QoS 2** - inside `mqttStoreQoS2MsgOnce`, immediately before the create-only
  CAS, on the branch that has established this is a new hold.
- **Wills** - decided ONCE, at CONNECT, and only read afterwards.

The Will is the one publication whose authorizing identity is expected to be gone
by the time it happens, so it cannot be gated where it is discharged: every
discharge site runs inside `mqttHandleClosedClient`, after the snapshot has been
invalidated, and asking there would suppress an authorized Will on any NATS blip.
The decision is therefore computed while the connection still exists - over the
Will's full effective-subject set - and recorded on the connection; the delayed,
takeover, uncertainty-parked and immediate paths all READ it. A denied Will is
consequently never enqueued and never published, and a `$MQTT_willq` record
exists only because the decision passed.

Two things follow. A record on that stream carries the **account** the decision
was made for, and replay refuses - retryably - if the service connection is bound
elsewhere. And under auth passthrough an immediate Will, which writes no record at
all, **always** takes that same client-free route, carrying the same captured
account.

There is deliberately no "publish it from the originating connection if it still
looks alive" branch, because that branch cannot be made safe: any check of the
snapshot must release the lock before publishing, and a per-client connection
reconnects without limit, so a revocation in that interval could send the Will
through a REAUTHENTICATED connection or lose a QoS 0 one outright. Only
`-auth-passthrough=false`, which has no account to cross and no snapshot to
revoke, keeps the originating route.

An internally replayed publication carries **no** snapshot and is not refused for
lacking one: its authority is the decision already taken. The gate distinguishes
an internal client positively rather than treating a missing snapshot as
permission.

### A held QoS 2 exchange carries its own authorization

MQTT transfers ownership of the message to the receiver at PUBREC, and both
3.1.1 and 5.0 require a later same-identifier PUBLISH before PUBREL to be
answered with PUBREC and no second onward delivery. A valid existing hold is
therefore the durable record of a decision already taken:

- a new hold is authorized before its first durable write;
- a duplicate PUBLISH on an occupied identifier is **not** re-authorized, and
  its subject has no effect - the hold subject is keyed on the packet
  identifier, not the message subject;
- PUBREL takes no fresh check, including when a peer broker serves it. A fresh
  check there would strand an exchange the broker already owns whenever an ACL
  changed mid-exchange.

### What the publisher is told

MQTT 3.1.1 [3.3.5.2] permits either a positive acknowledgement or closing the
network connection for an unauthorized PUBLISH; MQTT 5 has reason code 0x87.

| | MQTT 5.0 | MQTT 3.1.1 |
|---|---|---|
| QoS 0 | discarded, no acknowledgement exists | connection closed |
| QoS 1 | discarded, PUBACK 0x87 | connection closed |
| QoS 2 | no hold, no Receive Maximum slot, PUBREC 0x87 | connection closed |

This deliberately **diverges** from the reserved-`$MQTT.>` refusal in the same
function, which answers a 3.1.1 client with a success-shaped acknowledgement.
Both are legal. Matching it here would preserve exactly the misleading outcome
[issue #81](https://github.com/nberlee/mqtt-nats-broker/issues/81) was about -
the publisher told its denied message was accepted.

### A retained update the store did not confirm (issue #64)

Tracked in [issue #64](https://github.com/nberlee/mqtt-nats-broker/issues/64).

A PUBLISH with RETAIN set asks for a retained replacement, or with an empty
payload a deletion [MQTT-3.3.1-5], [MQTT-3.3.1-10]. The store can fail to confirm
it in three ways that look alike to the broker: the store refused it (the old
value is still served, or a deletion did not happen), the write landed and its
reply was lost, or a fence refused to write it. The rule:

> An accepted, non-expired publication whose retained update is required is
> never given final success - PUBACK, PUBCOMP, or a nil return to a Will worker -
> while that update is unconfirmed.

| Path | The retained update is not confirmed |
|---|---|
| QoS 0 | error returned; the connection is closed, with a best-effort DISCONNECT 0x80 under v5 |
| QoS 1 | `$MQTT_msgs` is still stored (behind its own fence); no PUBACK; the connection is closed (DISCONNECT 0x80 under v5). Pipelined, the failure is recorded at the publication's position: earlier responses are written, then the DISCONNECT and the close |
| QoS 2 | the same, inside the PUBREL release: `$MQTT_msgs` is stored with its Nats-Msg-Id, PUBCOMP is withheld, the hold and claim stay |
| Immediate Will | logged; not retried, because the fan-out already happened |
| Delayed Will | the record stays `publishing`, and lease expiry re-fires the whole publication |

`mqttHandlePubRetain` returns `errMQTTRetainedStoreUnconfirmed` (wrapping the
store's error) or, for either fence, `errMQTTServiceEpochMoved`.
`mqttInitiateMsgDeliveryJSA` calls it after the live fan-out and before the subs
barrier, and joins its error with the `$MQTT_msgs` store's (`errors.Join`), so an
onward success never erases a retained failure. The hook lives there rather than in
`processInboundClientMsg` so that it runs whether or not the live send succeeded:
a failed core-NATS send says nothing about the retained stream, and the PUBACK
that follows a successful `$MQTT_msgs` store must not cover a retained update that
was never attempted. A QoS 0 publication whose live send failed still returns
`errMQTTWillFanOutFailed` before the hook, since nothing at all happened.

Why these choices, each against the obvious alternative:

- **The broker does not re-attempt the retained store.** `$MQTT_rmsgs` keeps one
  record per topic ordered by stream sequence
  ([issue #63](https://github.com/nberlee/mqtt-nats-broker/issues/63)), so a
  retry lands at a newer
  sequence and can overwrite another publisher's newer value. A retained topic is
  shared by every publisher, unlike a session record. The re-attempt is the
  client's: a DUP re-send, or a re-sent PUBREL, is a new arrival under MQTT's own
  ordering.
- **No read-back.** A read that finds the value cannot tell "ours landed" from an
  identical later publication, and one that finds another value says nothing about
  ours.
- **Closing, not a v5 failure reason code.** MQTT 5 [4.4] treats a PUBACK carrying
  a failure reason as an acknowledgement: the identifier is freed and the client
  does not re-send, so the update would stay unconfirmed with no recovery route,
  while the live fan-out and the durable copy already happened. Closing leaves the
  exchange to a surviving session, and matches what a failed `$MQTT_msgs` store
  already does.
- **`$MQTT_msgs` is not skipped.** The live fan-out cannot be retracted, so
  skipping the durable store would only take the stream-backed subscribers' copy
  away from a publisher whose session does not survive to re-send.
- **The delayed-Will lease retry is a broker-side re-attempt**, the one exception
  to the first point. It is the outbox's existing at-least-once policy extended to
  the retained half, and it can overwrite a newer retained value; it is stated as
  a residual rather than avoided.

Out of scope by existing policy: QoS 2's PUBREC precedes the retained update
(ownership transfers there; the update happens at release); an expired QoS 2
release completes without retention; RETAIN on a non-certificate Sparkplug birth
deliberately no-ops; the reserved-`$MQTT.>` refusal above; admission refusals; and
the QoS 2 release outcomes that bypass delivery. What the contract leaves open is
stated in `docs/CONFORMANCE.md`, "A retained update the store did not confirm closes
the publisher's connection".

### The inbound acknowledgement pipeline

An inbound PUBLISH or PUBREL is answered only after its durable effect returned: the
`$MQTT_msgs` store (QoS 1), the hold's create CAS (QoS 2 PUBLISH), or the onward store and
the terminal CAS (PUBREL). Run serially on the readLoop, that caps one connection at one
exchange per store round trip whatever window the client keeps
([issue #132](https://github.com/nberlee/mqtt-nats-broker/issues/132)).
`internal/mqtt/inbound_pipeline.go` lets a connection that already has work outstanding
overlap those round trips, while keeping every request the serial path makes and every
order it promised.

**One implementation, two drivers.** An exchange's work is a job with steps that are the
former serial code, split, not copied: the hold step (`mqttStoreQoS2MsgOnce`), a release's
fences (branches L..W), the ORDERED issuance (`mqttIssuePublication`: Message Expiry aged,
the live fan-out, the retained update, the subs barrier, the epoch re-check, the store
SUBMITTED), and the completion (the store's answer; a release's terminal CAS). Every check
that decides whether and how a PUBLISH is answered still runs on the readLoop before the
job exists (reserved topic, Receive Maximum, No Local stamp, max_payload, Payload Format,
authorization). A job run inline borrows the parser's publication, exactly as the serial
path did, because the readLoop finishes it before parsing the next packet; a job that is
queued takes a deep copy before any pipeline goroutine can see it, because the parser's
`c.mqtt.pp` and `c.pa` are overwritten by the next packet. The direct path therefore
allocates for the job record and nothing else the serial path did not (the issued store
and the ledger entry are held by value). Nothing after receipt reads `c.pa`: the fan-out
takes its message as arguments (`mqttFanOut`) and the retained update its origin.

**The switch.** A PUBLISH or PUBREL is DIRECT when the connection's pipe is empty (no job
queued, no response being written) and no further byte is buffered behind it: the readLoop
runs the steps inline under its packet lease and writes the response itself, two checks
more than the serial path. Otherwise the job is queued, and every later PUBLISH or PUBREL
joins the pipe until it is empty again. A direct packet cannot overtake queued work (the
pipe is empty) and cannot be overtaken (the readLoop reads nothing while it runs). The
buffer test is a heuristic: a client that publishes and waits for each answer is always
direct, but one whose PUBLISH shares a read with another packet is pipelined for it, which
is correct and only slower. There is no switch: the decision is per packet.

**One FIFO, issued in order, written from the head.** A queued job's append IS the
reservation of its response position, across PUBACK, PUBREC and PUBCOMP; a refusal decided
on the readLoop takes a position too. One issuer takes jobs strictly at its cursor (never
skipping an unready one) and submits each store without awaiting it; `sendq` has a single
drainer, so submission order is wire order, and the fan-out precedes the store in the same
step, so fan-out order is receipt order ([MQTT-4.6.0-5]). A response is written only from
the head, by whichever goroutine made the head ready, and the head leaves the FIFO after
its write returned. QoS 0 publications are jobs too, so their fan-out keeps its place.

**The same-identifier chain.** A QoS 2 PUBLISH or a PUBREL does not start while an earlier
QoS 2 job on its identifier is unfinished. Without it a duplicate PUBLISH's reconcile
could interleave with the following release's terminal CAS, reap the fresh tombstone as a
leftover and create a new hold. This is local order only; cross-broker arbitration stays
with the create-only hold CAS, the generation-qualified proof and the terminal CAS.

**Leases in FIFO order.** A direct job runs under the packet lease. A queued job takes its
own lease at its first session-observing step (the issuance for QoS 0/1, the hold or the
fences for QoS 2 and PUBREL), and only when every earlier job has taken one or finished,
so the leased jobs are always a prefix of the FIFO and every wait a leased job has is on
an earlier job. A job parked on a closing tracker holds nothing and nothing leased waits
on it, so a takeover's retirement drain is never held by queued work; it waits only for
started jobs, each bounded by its request waits. A queued job derives subject names from
the session and emits a protocol result, so it is local execution the lease owns ("The
incarnation completion lease"). The readLoop never waits on the pipe while holding a
packet lease.

**Drains.** Before any packet that is not a PUBLISH or PUBREL, and before that packet's
lease, the readLoop waits until the pipe is empty. SUBSCRIBE and UNSUBSCRIBE therefore see
every earlier publication stored and retained, PINGRESP stays an ordering fence, a client
DISCONNECT is processed after every earlier publication (a failure found there makes the
close ungraceful, Will owed, as the serial path's error would have), and the client's own
PUBACK/PUBREC/PUBCOMP cannot hold the session record transaction against a queued
release's classifier (an outbound PUBREC's `recordPubRelIntent` takes it). The rejection
gate decides from its own sample to drain first when it has work, releasing the packet
lease for the drain. Cost: a client that interleaves acknowledgements of outbound messages
with its publications drains at each of them, so its depth gain is limited to the
publications between two.

**Releases of one connection take turns classifying.**
`classifyQoS2ReleaseAgainstRetirement` refuses a held record transaction, so overlapping
releases of one connection are serialized around it by the pipe; each still takes the
transaction and reads the authority fresh. `beginQoS2ReleaseOp` is a counter, so
overlapping releases are admitted and a discard waits for all of them; the claim and the
proof are per hold subject.

**Receive Maximum.** The server's inbound Receive Maximum counts distinct packet
identifiers that are UNANSWERED (a QoS 1 or QoS 2 PUBLISH whose PUBACK or PUBREC is not
written) or HELD (a success PUBREC written, no PUBCOMP yet), per identifier with a count,
so a reuse does not free an identifier still owed. An identifier already outstanding does
not count again; a new one at the limit is DISCONNECT 0x93 [MQTT-3.3.4-7]. The ledger
releases an identifier before its answer is written, under the lock the check takes, so a
compliant client's own outstanding set always contains the server's and no compliant
client is refused. Both drivers share the ledger.

**Message Expiry through the queue.** QoS 0/1 is aged once at issuance from receipt time.
A new QoS 2 hold carries its interval aged by the time it waited before its hold step;
fully elapsed is carried as 0, which the release's expiry branch already treats as expired
(released nonterminally, PUBCOMP success, nothing delivered; [MQTT-4.3.3-13]). A release
is aged from the hold's store time, once more at its issuance.

**Abort, failure, close, takeover, shutdown.** Every close of an accepted client's socket
goes through `closeTransport`, which also fires the connection's ABORT LATCH; the latch
belongs to the connection, made before anything can close it, so a pipe created after a
close starts aborted. The latch also fires WITHOUT a close, at the failure position's
handoff and at the readLoop's exit, so "the latch fired" means "stop work", never "the
socket is gone": every consumer (the pipeline waits, the issuer, the subs barrier, a
queued job's lease acquisition) only stops. Every pipeline wait selects on it, the subs
barrier included (which then reports the abort and the store is not submitted). A job
failure (a store failure, a retained failure joined with it, an unconfirmed release, an
epoch move, a refused lease) is recorded at its position; earlier responses are still
written; at the failure position the emitter logs and sends the v5 DISCONNECT the
readLoop's error exit would have sent, sealing the output gate behind it; when that
write COMPLETED it hands the close to the readLoop (the owed drain and its bound, see "An
error DISCONNECT lingers before the close") and fires the latch, which wakes the readLoop
from any pipeline wait; otherwise (3.1.1, a prevented or failed write, the claim already
spent) it closes the transport. The readLoop interprets no packet that starts after the
pipe failed, and on its exit joins the pipe, drains if the close was handed over, and runs
the ordinary teardown. When the readLoop ITSELF ends the connection on a packet (a
protocol violation, a Receive Maximum overrun, a packet over the Maximum Packet Size, a
refusal that closes a 3.1.1 client), the packets before that one were accepted and the
serial path had already completed and answered them, so the readLoop first drains the
pipe, without its packet lease, and only then sends its DISCONNECT and closes; no such
path closes the transport before that drain. If that drain finds the pipe failed or
aborted, the packet sends nothing and closes nothing: the failure position precedes it in
receipt order and owns the connection's ending.
On every readLoop exit the latch then fires: unstarted jobs are dropped (only possible
when the transport went away underneath them), a release the issuer has not yet claimed
stops before its onward store (`endQoS2ReleaseOp`, claim left: the state an indeterminate
release leaves), while one the issuer has claimed (its onward store may already be
submitted) keeps its lease and release op and completes, every SUBMITTED store is awaited
and completed (which releases its reply registration through `await`), and the readLoop
joins the pipe's goroutines before `mqttHandleClosedClient`. Nothing is written after the
abort, and nothing after a server DISCONNECT: responses are written through the
`UnlessDisconnected` enqueue. A takeover cannot produce a DISCONNECT ahead of a started
job's response, because its retirement drains that job's lease first. Shutdown ownership
is a chain: pipe goroutines are joined by their readLoop, readLoops by `clientWG`, and
`clientWG` is waited in Phase 1, before Phase 4 closes `quitCh`; Phase 1's socket closes
fire every latch, so no wait in the chain depends on the readLoop's progress.

**Wills stay synchronous.** A Will is issued and completed at once
(`mqttInitiateMsgDeliveryJSA`) and never enters a pipe; delayed-Will terminalization still
depends on its store returning.

**Compatibility.** Process memory only: no persisted shape changes (an aged QoS 2 hold
writes a value of the property it already carries).

### Delivery: three guards, placed where the queue is known

QoS 1/2 delivery and retained replay ride the service connection, so a wildcard
subscription overlapping a narrower subscribe deny is not filtered by NATS.
Three guards evaluate the snapshot's deny side per message:

| route | where | queue |
|---|---|---|
| retained replay | before packet-identifier allocation | the subscription's |
| QoS 1/2 and shared | before the shared QoS 2 move | the subscription's |
| affine shared QoS 2 | after the claim is validated, before `trackPublish` | derived from `claim.GroupDurable` |

The affine route needs its own guard **and its own queue source**: its
subscription is created with a nil queue, so by delivery time the subscription
no longer names the shared group it came from. The queue is recovered from the
claim's group durable instead - the durable is `$MQTT_SHARED_<qkey>_<inc>`, and
`mqttSharedQueueFromGroupDurable` parses the `<qkey>_<inc>` tail and derives the
LOGICAL queue `$mqttshare.<qkey>` from `<qkey>` alone, since every incarnation of a
group serves one queue. If it cannot be derived, the delivery is refused **without**
acknowledging: an unknown is not a denial, and consuming the copy would destroy it.

Plain QoS 0 on a user topic keeps no broker-side guard. It rides the client's
own connection, NATS filters it, and leaving it unguarded is what keeps it a
control that can tell the two mechanisms apart.

**Queue provenance is proven end to end on the two routes where it can matter,
and moot on the third.** `$SYS.REQ.USER.INFO` serialises a queue-scoped deny as
`"<subject> <queue>"`, so a guard that passes an empty queue downgrades it to a
subject-only check - which matches nothing and therefore *admits* the message.
The affine route's queue comes from the claim's group durable and is pinned by
its own fixture; ordinary shared QoS 1/2 delivery is pinned by
`TestQueueScopedDenyOnOrdinarySharedDelivery`, and passing `_EMPTY_` there
delivers a denied message. The retained-replay guard reads a queue too, but a
shared subscription never receives retained messages at all (Spec5 [4.8.2],
pinned by `TestMQTTv5SharedSubscriptionRetainedSuppressed`), so that guard only
ever runs for a plain subscription whose queue is empty: passing `sub.queue`
there is behaviourally equivalent to passing nothing, and no fixture for it could
have a live control. It is written as `sub.queue` regardless, because that is the
true expression of the subscription's queue and hardcoding the emptiness would
become a bypass the day retained replay reached a shared subscription.

**A proven deny disposes of the message differently on each of the three routes, and the
predicate is not "shared" - it is whether the copy is still the group's to offer.** On a
plain subscription the deny is a permanent fact about the *only* consumer that will ever
be offered the message, so it is acknowledged; handing it back would redeliver against
`MaxDeliver` of -1 for the life of the session. On the ordinary shared group consumer the
selection was made **without consulting the member's ACL**, so the deny is a fact about
one member and not about the message: acknowledging it would consume the group's message
on behalf of the members who *are* allowed it. It is handed back instead, **paced by the
same `mqttPacedRefusalNak` backoff the affine refusals use**. That sharing is
load-bearing: permanence is the case the cap is *for*. With the denied member the ONLY one
there is nobody to hand it to and no event that resolves it, so a fixed delay would not be
a retry but an unbounded loop against `MaxDeliver` of -1. The delay comes from JetStream's
own delivery count, so no per-message state is kept. Upstream NATS reaches the same
outcome by filtering denied queue members before selection; this broker cannot, because
the selection happens on the service connection. So the backoff is NOT a fast retry when
an allowed member is present: each re-offer goes to a member nats-server picks at random,
a denied one refuses it again at the next, longer delay, and the offers until an allowed
member is picked are geometric in number with no finite deadline while a denied member
stays in the group - the 30s cap bounds each gap, not the wait. Nothing is lost; the cost
is stated as residual 11 in `docs/CONFORMANCE.md`.

The affine shared QoS 2 route is shared too and is nevertheless **terminal**, which
is why the rule cannot be stated as "shared hands back". By the time that copy
exists the group has already chosen: the assignment moved the exchange to one
session, the copy carries that session's claim, and no other member can take it.
Handing it back would redeliver it to the same denied session forever. So a proven
deny there records `AffineDone` and acks the copy, exactly as a completed delivery
does - the exchange is discharged, not transferred. Only an **indeterminate**
affine verdict is returned, and that one keeps the exponential backoff, because
what it is waiting out really is transient.

An **indeterminate** verdict - no usable snapshot - is disposed of as neither. It
is a fact about us, not about the message, so the copy is withheld without being
acknowledged and `AckWait` keeps it for the client's next connection.

**A terminal deny also releases the packet identifier a previous transmission
left behind**, through `releaseTransmittedIdentifier`, and this is a second fact
about placement rather than a detail of it. Both guards sit before
`trackPublish` so that a refusal costs no *new* identifier and no new register -
that much the placement does buy. It buys nothing about an identifier the
delivery did not allocate: a message transmitted before a disconnect leaves a
durable in-flight register, and the resume restores it into `pendingPublish` and
`cpending` before any guard runs. A guard that disposed of the message and left
that entry standing would keep it counted against Receive Maximum for the life
of the session, so with a Receive Maximum of 1 the whole quota is gone and every
later *allowed* delivery is withheld - silently, with nothing on the wire saying
so, and indistinguishable from the denied message's own non-delivery. The release
is therefore part of what "terminal" means on both routes, and it happens before
the ack, in the same order as the expiry and Maximum-Packet-Size disposals. The
**indeterminate** arms deliberately do not do it: they decide nothing, and freeing
an identifier is a decision. For an ORDINARY restored delivery the release is now a
durable abandonment ("A restored delivery denied on resume is abandoned"): the charge
is released and the identifier held, and the source is acknowledged only once the
abandonment is durable.

**An unavailable destination DEFERS a Will; it never destroys one.** Three Will routes
build a synthetic outbox record and publish it immediately rather than enqueueing it - the
immediate path, the owed-Will path a teardown that lost the session gate takes, and the
deferred-close discharge. None writes to `$MQTT_willq`, so none leaves anything a later
attempt could find, and under auth passthrough all three publish through the internal
account client whose `deliverWillRecord` refuses while the service connection's identity
is unavailable. Without a retry, that combination would let an ordinary NATS blip destroy
an authorized Will.

`will_blip_retry.go` closes it. A Will refused by the account fence is retained in
memory with the account it was authorized against, and re-attempted when the
service reconnect handler has rediscovered and revalidated that *same* account.
Four things about it are load-bearing:

- **Only the fence's refusal is retried**, through the `errMQTTWillDestinationUnavailable`
  sentinel. That refusal happens before any fan-out and before any store, so
  nothing is partially applied and a later attempt duplicates nothing. Any other
  delivery error may follow a partial effect and is reported as a loss instead.
- **`deliverWillRecord`'s fence stays the authority.** The queue does not decide
  that a Will may be published; it only asks again, per record. A record whose
  account is not the current one stays parked, so a broker that came back in a
  *different* account publishes none of them and discards none of them either -
  and a pass does not give up on the first refusal, because the refusals are
  per-account.
- **One pass at a time, holding the pass lock across the publishes.** Each record stays in
  the queue, charged, until it is resolved, so the accounting is exact by construction: no
  capacity is handed out against records still in flight, and no discharge request is
  dropped because another pass holds the record. A second caller *waits* rather than
  returns, which makes a lost wake-up impossible: the waiter runs a full pass, which by
  definition sees everything the pass before it left.
- **Neither caller blocks.** Parking runs on a teardown path and the reconnect
  discharge runs inside a nats.go connection callback, so both go through
  `kickOwedImmediateWills`, which spawns the pass. At most one pass runs and one
  waits, and the coalescing flag is cleared as soon as the waiting pass takes the
  lock - before it looks - so a request arriving mid-pass schedules a fresh waiter
  instead of being folded into a pass that has already been past those records.
- **It is bounded and in memory, and claims nothing more.** The only durable park
  is `$MQTT_willq`, which is what is unreachable during the outage. Restart,
  shutdown and the capacity bound remain loss cases, stated in
  `docs/CONFORMANCE.md` residual 8 rather than implied to be handled.

The deferred-close route additionally captures its account at defer time rather
than reading the live one at discharge. Reading it later answers a different
question - where the broker is pointing *now* - so a Will authorized against one
account could be published into another, which is exactly what the fence exists to
stop.

**The affine indeterminate arm needs a test seam, and the seam is load-bearing.**
`mqttTestAffineGateV` runs immediately before that guard reads its verdict and
lets a test make the verdict indeterminate for the delivering client. Nothing
external can: a client resuming an owed copy holds a snapshot established
moments earlier, and every way of revoking it from outside also closes the
connection the copy would have arrived on. Without the seam, replacing the
paced refusal with the deny arm's terminal disposal passes the whole suite -
and that mutation records `AffineDone` and acks a session-owned QoS 2 exchange
on a transient identity blip, losing a message an entitled resume should have
received. The seam is nil in production.


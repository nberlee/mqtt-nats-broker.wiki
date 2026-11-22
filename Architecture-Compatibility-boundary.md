## Compatibility boundary

The broker is **pre-release** and is being designed for its first public
release. Its internal persisted MQTT state and `$MQTT_*` JetStream stream
schemas do not have a backward-compatibility contract yet. During this phase,
schema changes may require development streams to be recreated; designs should
not carry migration, legacy-format, or mixed-version rolling-upgrade machinery
unless a concrete released contract is identified first.

**Release phases.** The rule above holds until the first release. **Alpha** still
guarantees no version compatibility: each breaking change is decided case by case,
weighing what compatibility would cost to build against how destructive the break is for
an operator (a refusal with recreate guidance, a purge, a migration). What makes later
compatibility possible is in place by the first release, though: versions on the
persisted format (in place: see "The persisted format" below) and the broker-to-broker
records (in place, the same version: see "The broker-to-broker protocol" below),
a checked NATS floor, and frozen
configuration (in place: see "The configuration surface" below),
permissions (in place: see "The permission contract" below), and the
operational interface (in place: see "The operational interface" below). **Beta** keeps
those contracts: compatibility is guaranteed
within them from then on, and this section is rewritten as that contract when beta is
cut.

The backend support target is the **latest JetStream** represented by the
current `nats-server/v2` dependency in `go.mod` and exercised in CI. The broker
does not maintain alternate code paths for older JetStream APIs or semantics.
When the dependency advances, plans may adopt the new current behavior directly.

The floor is **nats-server 2.15.2**. Older releases are unsupported outright: there
are no fallbacks. Every JetStream peer must meet the floor; a mixed-version cluster
is unsupported. v2.15.3 is above the floor but not adopted: it reports a committed consumer
not found while a member recovers it (CONSUMERINFO-NONODE-NOTFOUND,
`docs/known-upstream-issues.md`), a residual stated in `docs/CONFORMANCE.md`. An embedded
server (see "Embedded NATS") is the pinned module itself, so
it meets the floor by construction.

**The NATS dependency contract.** What every JetStream peer must provide, stated once:

- **Version:** nats-server at or above the floor, ordered by SemVer 2.0.0 precedence: a
  prerelease of the floor (`2.15.2-RC.1`) is below it, a prerelease of a later release
  (`2.15.3-RC.1`) above it, and a version that is not a semantic version is refused rather
  than ordered.
- **JetStream API level:** at or above the pinned server's `JSApiLevel`, which is **5** at
  2.15.2. One level spans a release line (2.15.0 to 2.15.2 all report 5), so the level
  cannot stand in for the version; it is checked because it reaches a peer the version
  check does not.
- **Server settings:** JetStream enabled for the service account; header support not
  disabled (`no_header_support` unset: the broker's atomic batches, `Nmqtt-*` envelopes and
  `Nats-TTL` all ride headers, and the startup probe itself is headerless); and
  `jetstream { limits { default_max_consumers: -1 } }`, or an explicit positive account
  `max_consumers` above the working set (see "A server-side default caps consumers per
  stream" below).

The floor is not a constant of its own: `internal/backend/server_floor.go` reads it from
the linked module (`server.VERSION`, `server.JSApiLevel`), which is the pin, so a pin bump
raises it with no second value to keep equal.

**What startup checks.** `backend.Connect` judges the server the service connection
dialed on its INFO before any JetStream request (its version, then its header support),
and the startup `$JS.API.INFO` probe's answer on its API level. In a cluster that answer
comes only from the meta leader (`jsAccountInfoRequest` returns without answering on any
other server), so the two checks reach the dialed server and the meta leader, at startup.
Each refusal names the reported value and the floor, ends startup (exit 1), and is never
waited on or retried, in either topology. What the checks do not reach stays an explicit
deployment prerequisite: every other peer (the broker cannot enumerate peers without the
system account, which the service identity does not hold), a later reconnect to another
server or a meta-leader change (a snapshot, like the stream prerequisites), and
`default_max_consumers`, which no client can read
([issue #97](https://github.com/nberlee/mqtt-nats-broker/issues/97)).

The floor makes the `default_max_consumers` prerequisite
([issue #97](https://github.com/nberlee/mqtt-nats-broker/issues/97)) unconditional. The
option exists only from v2.15.0-RC.1: it is absent from v2.15.0-preview.1, whose config
parser rejects the key outright, and absent from 2.14.5. At this floor there is no version
boundary to state, and the compatibility boundary forbids a residual conditioned on a
rollout.

The pin and the floor name the same release, so the tested contract and the supported
population stay one statement. Nothing in this broker is conditional on the version, and
nothing may be built against the assumption that a peer predates the floor.

At 2.15.2 the floor also names the release where an auth callout's issued user is held to
its `allowed_connection_types` (CALLOUT-CONN-TYPES, `docs/known-upstream-issues.md`), so a
deployment's callout restriction is enforced (`docs/AUTHENTICATION.md`). The broker relies
on neither behavior.

One server **option** is a deployment prerequisite for the same reason the version is:
a peer defaults to at most 1000 consumers per stream, and no stream or account setting
the broker can read will opt out of it. See "A server-side default caps consumers per
stream" under the JetStream behaviors below, and [issue #97](https://github.com/nberlee/mqtt-nats-broker/issues/97).

This boundary applies only to broker persistence and its JetStream backend. MQTT
3.1.1 and 5.0 wire-protocol compatibility remains a product requirement and is
covered by the conformance suites.

### The persisted format

Every broker-owned stream carries, in its stream metadata, the **persisted format** it was
written in: `mqtt_nats_broker_format`, beside the recovery epoch. This build writes and
reads format `1` and nothing else (`mqttStoreFormat`, `internal/mqtt/mqtt.go`). The value
is compared by string equality and never parsed or ordered: a broker cannot know whether a
format it does not implement is compatible with its own, and an ordering invites a "higher
is compatible" shortcut. The same value versions the broker-to-broker protocol (see "The
broker-to-broker protocol" below).

**Why a key of its own, not the epoch.** The epoch says which *incarnation* of the bundle
a stream belongs to and is compared for equality wherever a sequence is used as an
identity. The format says which *encoding* wrote it. A reset changes the incarnation and
keeps the format; a migration would change the format and keep the incarnation. Two facts,
two keys, on the same carrier: both are set on the create configuration, by the
`$MQTT_sess` literal and the other six's stamp from one constructor
(`mqttBundleMetadata`), and both are read from the authoritative re-read. Nothing ever
writes stream metadata after the create, so a stream without the stamp is refused, never
stamped.

**What the format is.** Format 1 is, as a whole:

- the seven stream names and the configurations the provisioning table creates (subjects,
  retention, flags, metadata keys);
- every subject layout written into them;
- **every record class written on those subjects**, the outbound authority's classes on
  `$MQTT.inflight.`, the lifecycle registry and the name ownerships included: its encoding
  (a JSON body, `Nmqtt-*` headers, a raw body), its required-member rules (several
  decoders refuse unknown members), its enum values, and the identities it derives and
  references;
- consumer naming and consumer metadata: durable-name derivations and the
  `mqtt_nats_broker_*` keys.

The definition is categorical on purpose. The persisted-identity census
(`persisted_identity_census_test.go`) is a cross-stream identity audit, not a record
inventory, and its roots omit classes this definition covers; it is not the format's
enumeration.

**Where the refusal sits.** One predicate, `mqttRefuseForeignStoreFormat`, at the two
places that see a member before the broker uses it:

- the bundle preflight, on every present member before the count rule judges the vector,
  so a partial bundle another format wrote is named as that at once rather than waited on
  and then refused as partial, and every such member is named;
- `ensureBrokerStream`, on the authoritative re-read and **before the shape validator**,
  so a stream a create-race winner made after the scan is covered too.

Before the shape, because a later format may change a stream's shape, and a shape
validator's error carries the reset guidance. For a store another format wrote, that
guidance would destroy state the broker that wrote it can still read. So the format
verdict comes first, with its own guidance in two arms: a stream with **no stamp**
(written before the format was versioned, or not by this broker — nats-server's own MQTT
listener's streams are refused this way) is refused with the bundle reset, which is the
compatibility boundary's answer to an unsupported shape; a stream stamped with **another
value** is refused naming that value, telling the operator to run a release that reads it,
with the reset offered last and named as destructive. Like every startup check, both are a
snapshot: a stamp edited after a manager initialized is seen at the next initialization.

**The change rules** take effect at the first release:

- An **additive** change needs no bump, and is narrow: a field or record class is additive
  only if a broker of the earlier format decodes it, ignores it with unchanged decisions,
  and preserves it on every read-modify-write it performs. A decoder that refuses unknown
  members makes a new field there a breaking change, and so does a compare-and-set rewrite
  that drops it.
- **Adding a required bundle member is breaking.** The preflight looks up only its own
  table's names, so an earlier broker finding its seven members beside an eighth would
  admit; the format bump on the existing members is what makes it refuse. A later broker
  meeting the earlier seven refuses through the count rule anyway.
- A **breaking** change bumps the format and ships, per the release phases above, either a
  migration or a refusal with guidance — never "retain and ignore", reading a store whose
  meaning changed and skipping what the reader does not understand.
- **Before the first release** format 1 is not frozen: a change may rewrite it in place,
  and its golden fixture is regenerated with it. At the first release format 1 freezes,
  and its fixture with it.

**The golden fixtures.** `internal/mqtt/testdata/storeformat/<format>/` holds a
nats-server store directory that a broker of that format's build wrote while running a
fixed scenario, and an `outcome` file naming what every later build must do with it:
`read` or `refuse` (during alpha a read, a migration or an explicit refusal, decided per
break; from beta a read). `TestStoreFormatFixtures` starts a broker on a copy of each and
holds it to the outcome. A `read` is read back through the broker, not by decoding the
store: a persistent session's queued QoS 1 message, a retained message, an inbound QoS 2
exchange held between PUBREC and PUBREL, an outbound QoS 2 exchange resuming at PUBREL, a
shared-group member's restored subscription, and a discarded session's closed authority.
`$MQTT_willq` and `$MQTT_qos2assign` are empty in the scenario (a delayed Will needs a
session-expiry clock; the assignment stream is affine-only), so the fixture tests their
configuration and stamps only. The fixture is a store directory rather than a logical dump
because sequences are identities in this design and a replay would renumber them; that a
later nats-server opens the floor version's store is nats-server's own contract (see
"Trusting the backend"), and the reader reports a store nats-server cannot open apart from
a format verdict. `make store-format-fixture` regenerates the current format's fixture,
and its `README` records the commit, the nats-server module version, the scenario and
every file's digest.

### The broker-to-broker protocol

The brokers of one deployment never address each other: there is no presence record, no
broker identity a peer looks up, and no request one broker answers for another. They meet
on the account, and everything one broker writes, publishes or names that a peer reads or
acts on is the **broker-to-broker protocol**:

- **the store**, exactly as "The persisted format" defines it: every coordination record
  on the seven streams (session records, the Will outbox, the QoS 2 move and release
  claims, assignment claims, in-flight registers and unsent markers, the shared group
  records and acquisition ledgers, the outbound authority's records with the lifecycle
  registry), consumer names and metadata, and the deliver subjects
  the consumers publish to;
- **the decision rules** each broker applies to records a peer wrote: which record
  arbitrates what, who owns an obligation, what licenses a destructive act, the timing
  relations (the Will outbox's publish lease, `owner`/`until`, is a cross-broker
  wall-clock lease; the incarnation completion lease in `sess_lease.go` is in-process and
  not part of the protocol), and how recovery reads what a crashed peer left;
- **the live publication**: each issuance of an accepted MQTT PUBLISH is published on its
  user subject over core NATS (`mqttFanOut`, from `mqttIssuePublication`), and every peer
  whose client subscribed to it reads the `Nmqtt-*` envelope (`mqttDeliverMsgCbQoS0`, and
  the shared raw QoS 0 queue subscription). An issuance can repeat — a QoS 2 PUBREL
  retried after its terminal commit failed issues the publication again — so the live
  fan-out is at-least-once there (`docs/CONFORMANCE.md`, "Inbound QoS 2 PUBREL is
  at-least-once across the unresolved move interval"). A non-retained QoS 0 publication
  has no other copy: this channel is broker-to-broker and nothing stores it. One live
  publication takes another route: a retained Sparkplug NBIRTH or DBIRTH's derived
  certificate publication (`$sparkplug/certificates/...`, `mqttHandlePubRetain`) is sent
  through the JSA queue (`jsa.sendMsg`) as a bare payload with no `Nmqtt-*` envelope,
  and a peer reads it as it reads any publication without one;
- **the names** peers must derive identically: delivery subjects, the shared queue group
  (`$mqttshare.`), consumer durables, and the MQTT-topic-to-subject mapping.

Outside it, because they are exchanges with the backend rather than with a peer: the JSA
transport (`processInboundClientMsg`) — JetStream API requests and their
`$MQTT.JSA.<run id>.*` replies, consumer acknowledgements and confirmed acknowledgements,
and store publications — as transport mechanics, while the payloads, names and decision
rules it carries are protocol, and so is the derived Sparkplug publication it also
carries; the startup JetStream probe (`internal/backend`,
`$MQTT.inbox.>`); and the identity query on `$SYS.REQ.USER.INFO` (`authz_identity.go`).
Those are governed by the NATS floor and the permission contract.

The `Nmqtt-*` headers, each with where it is carried (a header written into the live
envelope is stored with it on `$MQTT_msgs`):

| Header | Carried on | Meaning |
|---|---|---|
| `Nmqtt-Pub` | live publication, `$MQTT_msgs`, the QoS 2 HOLD on `$MQTT_qos2in`, the affine copy on `$MQTT_out` | the message came from MQTT; its value is the QoS |
| `Nmqtt-NoLocal` | live publication, `$MQTT_msgs`, HOLD | the No Local stamp taken at ownership; verifiable only by the run that wrote it |
| `Nmqtt-Ret` | live publication, `$MQTT_msgs`, HOLD, affine copy | published with RETAIN, for Retain As Published |
| `Nmqtt-Props` | live publication, `$MQTT_msgs`, HOLD, affine copy | the MQTT 5.0 PUBLISH properties, base64 |
| `Nmqtt-Subject` | HOLD, affine copy | the original subject |
| `Nmqtt-Mapped` | HOLD | the subject mapping applied at PUBLISH |
| `Nmqtt-Q2Gen` | HOLD, the terminal tombstone on `$MQTT_qos2in` | the inbound exchange's immutable generation |
| `Nmqtt-Q2Done` | terminal tombstone | the exchange ended; exactly `1` |
| `Nmqtt-PubRel` | stored PUBREL on `$MQTT_out` | the packet identifier the PUBREL completes |
| `Nmqtt-Q2SrcDur` | stored PUBREL | the source delivery's durable |
| `Nmqtt-Q2SrcSeq` | stored PUBREL | the source delivery's stream sequence |
| `Nmqtt-Q2Owner` | stored PUBREL | the outbound exchange nonce; mandatory |
| `Nmqtt-Q2AffClaim` | stored PUBREL | the affine assignment claim answered |
| `Nmqtt-Q2AffCopy` | stored PUBREL | the affine copy subject delivered |
| `Nmqtt-Q2Claim` | affine copy | the claim that authorizes the copy |
| `Nmqtt-Q2Aff` | affine copy | the winning session generation |
| `Nmqtt-SubId` | affine copy | the MQTT 5.0 Subscription Identifier decided at move time |
| `Nmqtt-RTopic` | retained record on `$MQTT_rmsgs` | the MQTT topic |
| `Nmqtt-ROrigin` | retained record | the JSA identity of the broker that stored it |
| `Nmqtt-RFlags` | retained record | the PUBLISH flags |
| `Nmqtt-RSource` | retained record | the publisher's user name |
| `Nmqtt-RSession` | retained record | the publisher session's No Local origin marker |
| `Nmqtt-RProps` | retained record | the MQTT 5.0 properties, base64 |
| `Nmqtt-RExp` | retained record | the absolute expiry, Unix nanoseconds |

**One version.** The persisted format's key, `mqtt_nats_broker_format`, is the protocol's
version too. A second key would state a second fact that has to change with the first: a
coordination rule is part of what a record means, and a live header is decoded by the same
broker that decodes the stored copy beside it. Two keys invite the half-bump; one key on
the carrier every broker already checks does not.

**The predecessor rule**, effective from the first release: two releases carrying the same
version **coexist in both directions** — concurrent writes, cleanup and decisions over each
other's records, and each other's live publications. The additive rule in "The persisted
format" extends to the decision rules and to the live envelope: a change an earlier broker
of the same version would decide differently on, or a live header it would misread, is
breaking and bumps the version, even when no record's encoding changes. A broker meeting a
store stamped with another version refuses at initialization, whichever of the two
releases is newer.

**Across a bump, an offline transition.** Stop every broker on the account; convert the
bundle (when that break ships a migration) or reset it; then start only brokers of the new
version (`docs/OPERATIONS.md`, "Upgrades and rollbacks"). No rolling upgrade crosses a
version change. Alpha decides, per break, between a migration and a refusal with guidance;
beta keeps its commitments (see "Release phases").

**When the pre-release rule expires.** "A mixed fleet does not exist" holds until the first
release. From the first release a mixed fleet exists **within one version**, and every
change that keeps the version owes coexistence with its predecessor.

**What enforces it, and what does not.** The initialization refusal enforces the version
on the store. `broker_protocol_channels_test.go` holds the protocol's channels and
vocabulary to this section: every nats.go function or method the default production build
uses is classified, and every use that sends, subscribes or requests is a counted site
with its channel; every live publication writer is censused — the two publish wrappers'
callers, every direct reference to a member of the JSA queue's type outside
`shim_small.go`, and every caller of its no-API send entry points with what it sends;
the `Nmqtt-*` names in the code are exactly the table's; and the names above are pinned to
literal values. It does not prove
that two releases' decision rules agree, that a row's carrier or meaning is right, that a
change inside `shim_small.go` or to the data flowing through an existing site is safe, or
anything about a call routed through a broker-defined interface or reflection. What a
running broker does not detect is stated in `docs/CONFORMANCE.md`, "Cross-version
coexistence is excluded by procedure, not detected".

### The configuration surface

The configuration surface is every setting an operator gives the broker, and the chart's
values. It has one definition and two pins:

- **The settings.** `internal/config`'s `settings` table is the only definition of each
  setting: its flag, its `MQTTNB_` variable and the `Config` field both write. The flags,
  the environment pass, `config.Surface()` and every check of the surface read that table,
  so a flag without a variable, or a variable without a flag, cannot be written. Each
  setting's kind (string, integer, boolean, duration) is its field's type and its built-in
  default is `config.Default()`'s.
- **How they are read.** The environment first, in full, then the command line over it: a
  flag overrides its variable. Every variable is read strictly: one that does not parse as
  its kind, the empty string included for the non-string kinds, stops startup with
  `invalid MQTTNB_<NAME>: ...`, even when its flag is also given, because the environment
  is read before any flag. A string variable takes any value.
- **The embedded configurations' variables.** `embedded/nats.conf` and
  `embedded/nats-cluster.conf` reference `$MQTTNB_` variables that nats-server, not the
  broker, reads from the environment. They are part of the surface too.
- **The pin.** `internal/config/testdata/surface.txt` lists every setting's flag, variable,
  kind and built-in default, and the embedded configurations' variables.
  `TestConfigurationSurfaceIsPinned` renders it and compares bytes, and
  `TestConfigurationDocumentNamesEverySetting` requires `docs/CONFIGURATION.md`'s flag table
  to name exactly those settings, one per row, in the table's order. `make
  config-surface-fixture` regenerates the file; no test writes it.
- **The chart's values.** `charts/mqtt-nats-broker/values.schema.json` is their shape, and
  Helm checks every install, upgrade, template and lint against it. Every chart-owned
  object is closed, so an unknown or misspelled key is refused; the free-form parts are
  every `merge` and `patch`, `broker.env`, the maps keyed by Kubernetes names
  (`podTemplate.topologySpreadConstraints`, `container.resources`), `extraResources` and
  the official NATS chart's own `nats` values. The schema owns shape and type only. A rule
  across values stays in the templates, and so does every check that must see a value Helm
  changes around the schema: a key set to `null` is removed before validation, and
  `$tplYaml` is expanded after it. `TestHelmChartStatic` requires the schema and
  `values.yaml` to name the same keys.

Not in the surface: the `MQTTNB_` variables the repository's tests and Makefile targets
use (`MQTTNB_HELM`, `MQTTNB_TEST_RUN_BROKER`, ...), the usage text's wording, the fixed
bounds in `docs/CONFIGURATION.md`, and `GOMEMLIMIT`/`AUTOMEMLIMIT`, which are the Go
runtime's and automemlimit's.

**How it changes, until the first release.** By editing it: a rename, a removal or a
changed default edits the table or the chart, regenerates the fixture or the schema, and
updates the docs, in one change. There is no deprecation period, no alias, no warning and
no refusal that names a former setting. A removed flag meets the flag package's generic
refusal of an undefined flag, a removed variable is simply not read, and a removed chart
value meets the schema's refusal of an unknown key. What applies from the first release is
decided then, under "Release phases" above.

### The permission contract

The permission contract is the NATS permissions a deployment grants the broker's service
identity and denies its MQTT identities. A hardened deployment writes its ACLs against it,
so it is what an upgrade must not outgrow. It has one definition,
`internal/mqtt/permission_contract.go`, and the broker checks none of it: a deployment's
grants are the server's to enforce.

**The reserved namespace is `$MQTT.>`, granted or denied whole.** Everything the broker owns
on the wire is under it (see "Reserved `$MQTT.>` namespace" for its families, which are the
persisted format's and the broker-to-broker protocol's and change with the format version).

**Every MQTT identity** (the `-default-user` identity and every identity a client
authenticates as under auth passthrough):

| Rule | Subjects | Status |
|---|---|---|
| Denied, publish and subscribe | `$MQTT.>`, `$JS.>` | required |
| Denied, publish and subscribe | `$KV.>`, `$O.>` | recommended; every shipped configuration denies them |
| Publishable | `$SYS.REQ.USER.INFO` | required under auth passthrough |
| No response permissions | `allow_responses` unset | required |
| Queue groups | a subscribe permission that names queue groups admits `$mqttshare.*` | required for shared subscriptions |

`$JS.>` covers the domain-qualified API and the acknowledgement subjects. Response
permissions are excluded because nats-server consults them **after** an explicit publish
deny (`pubAllowedFullCheck`): an identity allowed responses that is sent a request with a
`$MQTT.` reply can publish that reply despite denying `$MQTT.>`
(`TestResponsePermissionsBypassTheReservedDeny` witnesses both arms). A plain subscribe
allow admits every queue group; a queue-scoped allow on the same subject replaces that
verdict for queue subscriptions (`canSubscribeInternal`), which is why the queue rule is
stated, and `TestSharedSubscriptionsNeedTheirQueueGroupAdmitted` witnesses it (admitted,
another group named, and a plain allow overridden). The reasons for each deny are under
"What a deployment must allow".

**The service identity:**

| Direction | Grant |
|---|---|
| Publish | `$MQTT.>`; `$JS.API.>` and, with `-js-domain`, also `$JS.<domain>.API.>`; `$JS.ACK.>`; `$SYS.REQ.USER.INFO` under auth passthrough; the deployment's application subjects |
| Subscribe | `$MQTT.>` under auth passthrough; without it, also the application subjects and queue groups clients subscribe to |

The application subjects are in the publish grant in both modes because Wills (immediate,
delayed and owed) and the derived Sparkplug certificate publication
(`$sparkplug.certificates.>`) are published on the service connection; without auth
passthrough every client publication is too. Both API prefixes are needed under a domain
because a server that runs the domain itself maps `$JS.<domain>.API.` onto `$JS.API.`
before it judges the publisher's permissions, and one that reaches the domain over a leaf
node judges the prefixed subject. `$JS.FC`, `$JS.EVENT`, `$KV`, `$O`, `_INBOX` and every
other `$SYS` subject are not used. The embedded image and the chart grant the service
identity everything, because they do not fix the passthrough mode;
`test/conformance/nats.conf` grants it the passthrough contract (publish `>`, subscribe
`$MQTT.>`), so the Paho job runs under it.

**What keeps it true, and how far.** `TestEveryDollarSpaceIsClassified` freezes the `$`
spaces production string literals name, and pins every literal under the narrowly granted
`$JS.` and `$SYS.`. `TestShippedACLsStateThePermissionContract` and the chart's render
checks hold every identity in every shipped and rendered configuration to the tables
above, the service identity to the grant pinned for that file.
`TestBrokerServesUnderThePermissionContract` runs a broker against a server whose service
identity holds exactly the grant, with auth passthrough on and off and with and without a
domain, and asserts each scenario's outcome; `TestEveryContractGrantIsExercised` removes
each grant entry in turn and requires the attributed denial on it (the domain-qualified
API entry is not exercised: the server here runs the domain itself). The witness
demonstrates the asserted scenario outcomes under the specified grants and observes an
attributed denial when each exercised entry is removed. It does not prove that every
attempted broker operation stays within those grants. The census detects unclassified
`$`-prefixed literal roots; the witness's trailing violation check detects additional
violations on a best-effort basis. Unobserved asynchronous operations can escape both,
including operations outside the grant under an already-classified root (the residual in
`docs/CONFORMANCE.md`, "The permission contract is witnessed, not enforced").

### The operational interface

The operational interface is what an operator's tooling reads from a running broker:
the probe endpoints' answers, the exit status and the JSON log records an alert can match.
It has one definition, `internal/operational`, which the producers read and from which
its pin and its documentation are rendered.

**The probes.** `/healthz` answers `200 ok` whenever the health server serves: it is bound
first, before the embedded server starts and NATS is dialed (see "Startup retries"), and
shut down last. `/readyz` is a function of three inputs, `operational.Readyz`: the stored
readiness (`Starting` from the bind, `Serving` once the MQTT listener is up and TLS
reloading has started), whether the signal context has ended, and whether the service
connection is connected, consulted only once the broker serves. A stop answers
`503 draining`; not yet served, `503 starting`; serving, `200 ready` or
`503 nats disconnected`. The stop is not stored: the probe reads the signal context
itself, so no write can order itself before or after the signal, and a context that ends
at the moment `Start` succeeds never answers `200 ready`. A failed start's unwinding,
which `Start` completes before returning, answers `starting`: the broker has not served.
`200 ready` claims connectivity, not identity: a service connection that reconnected and
could not be identified answers it while every auth-passthrough CONNECT is refused (the
residual in `docs/CONFORMANCE.md`, "Only the named records are an operational
interface").

**The exit status.** 0 for a stop the broker completed, 1 for a failure with
`fatal: <reason>` on stderr; the embedded server's own `Fatalf` exits 1 after an `ERROR`
record marked `component: nats-server`, with no stderr line. A startup error is a stop
only when it is a cancellation and the signal context has ended (`startupOutcome`):
`context.Canceled`, or the MQTT core's `mqtt.ErrStartupCancelled`, which carries the
context's cause rather than `context.Canceled` from its backoff and alone from its stream
preflight. A definite refusal never wraps either, so a refusal stays exit 1 even when a
signal arrives meanwhile; the embedded JetStream wait judges a request's answer before
the context for that reason. Two bounded startup steps do not observe the signal, the
NATS dial and `Start`'s first service-identity request: a failure of their own is exit 1.
Outside the contract: a signal before the handlers are registered, a signal after the
drain delay's handler is released (any second signal without a drain delay), a panic
(the Go runtime's 2) and SIGKILL. Exit 0 says the shutdown sequence returned, not that
every buffered publication reached NATS: the service connection's close is bounded.

**The records.** Every record carries `time`, `level` and `msg`, and the embedded
server's carry `component: nats-server`. The frozen records are `operational.Records`:
each a message, a level, typed fields and when it is written. A producer logs one through
`Record.Log` with one `Value` per field, and a `Value` comes only from the constructor of
a kind (`Str`, `Addr`, `Int`, `Uint`, `Flag`, `Dur`, `At`, `Reason`, `Err`), so a field's
JSON type is the definition's: an address is its text, a duration its nanoseconds. A
`text` field's wording (an error, a reason) is not part of the interface. The CONNECT
refusals, the service identity's failures, the account change and the initialization
retry are structured records for this reason: their facts used to be formatted into
`msg`. Every other record, the core's per-connection printf records with their `cid:N`
label included, is outside the interface.

**What keeps it true, and how far.** `internal/operational/testdata/interface.txt` is
rendered from the definition (every `/readyz` combination, the exit statuses, the
envelope, the kinds and each record) and byte-compared by
`TestOperationalInterfaceIsPinned`; `make operational-interface-fixture` regenerates it.
`TestOperationsDocumentStatesTheOperationalInterface` requires `docs/OPERATIONS.md` to carry
each rendered table verbatim. `TestEveryFrozenRecordHasItsNamedProducers` parses the
production source: each record is logged by exactly its named producer functions, with
the constructor of each field's kind, and no literal outside the definition starts with
a frozen message or with a text a frozen record replaced. `TestHealthEndpointsAnswerEachState`,
`TestReadinessFollowsTheLifecycle`, `TestStartupOutcomeClassifiesCancellation`, the exit
witnesses and the record witnesses assert literal expectations against the real handler,
`run` and processes. A producer's emission condition is witnessed for the records those
tests drive, not for every path that reaches it; the census pins producers by function,
not by the branch inside it.

**How it changes, until the first release.** By editing the definition: the pin is
regenerated and the docs follow, in one change, with no alias for a former message and no
dual emission. What applies from the first release is decided then, under "Release
phases" above.

### Shared-subscription QoS boundary

The first supported alpha caps **shared** subscriptions at granted QoS 1. A shared
filter requesting QoS 2 is accepted and persisted at QoS 1; ordinary non-shared QoS 2
is unaffected, and MQTT 5 still reports that shared subscriptions are available. The
production-default gate therefore prevents a new SUBSCRIBE from provisioning the
session-affine shared-QoS-2 resources described later in this document.

Those resources and their implementation remain in the repository as experimental work,
not as a supported persistence contract. The current gate is a programmatic test option
which the production command does not expose. If experimental shared-QoS-2 state exists,
turning that gate off is unsupported: operators must reset it rather than expect the broker
to reinterpret the membership as QoS 1 or unwind it through incomplete cleanup machinery.
Detection, migration, rollback, backup/restore and downgrade compatibility for experimental
state are not promised. An incompatible build requires an all-brokers-stopped reset of all
seven broker-owned streams, with the data loss described under "The seven streams are one
recreation unit".

The architecture sections about affine claims, copies, consumers and correlated PUBRELs
are retained as the design record and future starting point. Unless a section explicitly
says otherwise, they describe the experimental path and do not widen the acceptance
criteria of a supported-alpha change. A supported session/QoS fix may break that path; its
affine-only fallout is accumulated in ROADMAP chapter P instead of repaired or migrated as
part of the general change.

**Every sequence identity is scoped to one stream incarnation.** A `$MQTT_*` stream whose
sequence space restarts breaks every mechanism in this design that treats a stream
sequence as an identity: the per-subject CAS expectations, each exact-sequence claim
delete, `releaseQoS2Record`, the orphan sweep's confirmation re-read, and the fence a
`discarded` marker records
([issue #66](https://github.com/nberlee/mqtt-nats-broker/issues/66)). Recreation
is therefore an **all-brokers-stopped**
operation, which is the same conclusion the paragraph above reaches for a nonconforming
stream shape.

**And it is never a SINGLE stream.** The seven broker-owned streams are one recreation
unit: startup refuses an account holding a proper subset, and refuses a complete bundle
whose members carry different recovery epochs, so the supported operation is a reset of
all seven together
([issue #70](https://github.com/nberlee/mqtt-nats-broker/issues/70); see "The
seven streams are one recreation unit"). Recreating one
stream is not a smaller version of that procedure — it is the procedure the enforcement
exists to refuse, and an operator who worked around the refusal by copying the surviving
epoch onto a replacement would reinstate exactly the stale-identity hazard the epoch is
there to detect.

Stated here once so the mechanisms can rely on it uniformly: a design must not add a
per-site diagnostic that reads like a fence without being one, and must not describe a
mid-flight recreation as a residual it handles.

### Trusting the backend

This broker is built **on** NATS and JetStream. They are a dependency we trust, not
a system we audit into submission. The list below states the behaviours we rely on
so that a version bump has something concrete to re-check, and so a reader can see
which properties are load-bearing. It is not a claim that we have independently
proved any of them, and it is not a licence to rebuild them.

Some upstream guarantees cannot be proved from outside the server, and a few cannot
be proved at all without reimplementing the mechanism that provides them. That is a
normal property of depending on software, not a defect in our design. The correct
response is to name the contract we depend on and move on. Reaching instead for
"we cannot prove this, therefore we must implement it ourselves" is the wrong
conclusion: it duplicates a dependency, transfers a distributed-systems
problem from a mature project onto our own permanent maintenance surface, and buys
no assurance that the thing we wrote is more correct than the thing we replaced.
An unprovable upstream claim is a reason to write down what we assume. It is not a
reason to write a second consensus layer, a second dedup layer, or a second
arbitration layer beside the one we already get.

Two bounded exceptions, and neither reopens the general question. Where a contract
is cheaply checkable and a regression in it would otherwise be **silent**, a canary
keeps it executable across dependency bumps (`test/depproof/`, `make depproof`);
that is a small fixed cost proportional to the risk of not noticing, not a re-proof
of the dependency's fundamentals. And where a **startup-checkable, initialization-time
stream prerequisite** would withdraw a behaviour we depend on, we refuse it at
initialization rather than working around it (see "Stream prerequisites"). That
refusal is a snapshot, not a standing guarantee: a configuration mutated after a
manager initialized leaves that manager serving on its original decision, which is
the configuration-drift residual in `docs/CONFORMANCE.md`.

The distinction that actually matters when a race turns up is not whether NATS can
be trusted. It is **whose gap it is**:

- A gap in **our independent evidence** for a guarantee JetStream asserts is a
  dependency question. Name what we assume, and if a silent regression is plausible,
  add a canary row. This is not licence to record an assumption in place of a
  guarantee that does not exist: where JetStream genuinely does **not** guarantee a
  property we require, the design must constrain what it depends on, replace the
  mechanism, or stop depending on it.
- A gap in what *we asked* JetStream to enforce is ours, and it is ordinary local
  work. If an operation carries no condition, the server has nothing to enforce and
  cannot be faulted for not enforcing it. A subject purge that supplies only a
  filter is the worked example: it removes whatever occupies the subject when it
  applies, because that is precisely what we asked for.

Conflating the second case with the first is how a local protocol defect gets
mistaken for an unprovable upstream property and then documented as a residual
instead of being fixed. Trust the backend for what it guarantees; own what we
requested of it.

### JetStream behaviors this design depends on

Correctness rests on these specific semantics, each stated as the contract the
code assumes. This is the list a version bump has to re-verify — it is what makes
the "no fallbacks" stance reviewable rather than implicit.

The pinned dependency is **nats-server v2.15.2**, with `nats.go` 1.56.0. This is the
*pin*, the version CI builds and tests against, and it is a different statement from the
deployment floor above, which is **2.15.2** on every JetStream peer; the two name the same
release. The pin carries the fix to the upstream `CONSUMER.CREATE` versus `CONSUMER.LIST`
data race
([`nats-io/nats-server#8478`](https://github.com/nats-io/nats-server/pull/8478)):
`getPublicConsumers` reads an immutable `o.direct` instead of `o.cfg.Direct`, which
`updateConfig` writes under a different lock.

**Go orders `RC.1` BELOW `preview.1`.** Semver compares prerelease identifiers lexically
and `R` sorts before `p`, so minimal version selection treats the RC as the older module
and `go get -u` on anything that requires nats-server silently walks such a pin back to
the preview. For any prerelease pin, bump nats-server **last** and re-read `go.mod`
afterwards: the version ordering is not evidence about which tag is newer, the release
dates are. A release version sorts above every prerelease of the same number, so a GA pin
is ordered correctly.

The measured rows of this list are re-verified on every bump by `make depproof`, which is
what turns the paragraph above into a gate rather than an aspiration. Every mutation
`test/depproof/run.sh` applies must match its anchor at the expected occurrence count or
the run aborts, so a bump that moves an anchor re-points that mutation rather than scoring
a surviving mutant (see `test/depproof/README.md`). `batch := &batchApply{}` is still the
`monitorStream` goroutine local and `n.Processed(ce.Index, min(maxApplied, ce.Index))` is
verbatim (read unchanged at the GA and the v2.15.1 bump, and the files holding them are
byte-identical in v2.15.2), so the Raft-layer barrier the accept-batch fixture expresses
still describes the same state.

#### The v2.15.0 → v2.15.1 audit

Every function, type, constant and variable in the two trees' non-test server files was
compared, and every row of this list, the store functions the upstream defect records cite
(`docs/known-upstream-issues.md`), every `make depproof` anchor and every symbol
`internal/mqtt/shim_natsalias.go` aliases was read from its entry in both trees. This
records what the dependency changed; which of this broker's paths reach a change is not
this section's question.

- **Unchanged:** the per-subject CAS checks (`processJetStreamMsgWithBatch`,
  `processJetStreamMsg`, all of `server/jetstream_batching.go` including
  `checkMsgHeadersPreClusteredProposal`), `PurgeEx` in both stores and both purge API
  paths, `jsStreamInfoRequest`, `jsMsgGetRequest` and `stream.getMsg`, the atomic-batch
  apply path, per-subject limit enforcement (`enforceMsgPerSubjectLimit`,
  `removeMsgViaLimits`), `processClusteredInboundMsg`'s log-order check, consumer config
  validation and the `ActionCreate` comparison, dedup (`storeMsgId`, `checkMsgId`,
  `rebuildDedupe`), `processAckMsg`, `deleteNotActive` and `updateInactiveThreshold`,
  `getNextToRedeliver`, `JSDefaultMaxConsumersPerStream` (1000) and its substitution in
  `setBaselineOptions`, `JsDefaultMaxAckPending`, `Processed` and `isLeaderOverrun`. Every
  aliased type and constant is byte-identical; `ApiErrors` gained one entry
  (`JSSourceConsumerFlowControlStalledErr`). No new `_nats.*` metadata key.
- **The store-level sites
  [issue #110](https://github.com/nberlee/mqtt-nats-broker/issues/110),
  [issue #111](https://github.com/nberlee/mqtt-nats-broker/issues/111) and
  [issue #112](https://github.com/nberlee/mqtt-nats-broker/issues/112) cite, and
  the recovery, tombstone and
  limit paths behind MAXMSGSPER-REVIVAL, are byte-identical**: `LoadLastMsg`, `loadLast`,
  `loadLastLocked`, `firstMatching`, `firstMatchingMulti`, `cacheLookup`,
  `cacheLookupNoCopy`, `LoadMsg`, `LoadNextMsg`, the message-GET handler's mapping to
  `NewJSNoMessageFoundError`, `recoverMsgs`, `rebuildState`, `removeMsgFromBlock` and the
  tombstone writers. Only line numbers shifted, so the file-and-line citations elsewhere in
this document, which name RC.1 or 2.15.0 positions, remain correct for the bodies they
name. The real-server witnesses reproduce all
  four on 2.15.1 (`docs/known-upstream-issues.md`).
- **Raft, beside the readiness envelope.** `switchToCandidate`'s refusal became
  `n.observer || n.scaleUp || n.paused || n.processed < n.commit`, and the
  `EntryLeaderTransfer` arm of `processAppendEntry` became
  `!n.observer && !n.scaleUp && !n.paused`: a new, separate scale-up refusal beside the
  existing conditions. `switchToLeader` clears `n.observed` and adds itself to its peer
  set when absent; membership changes take effect when stored rather than committed, and a
  non-voting member neither commits nor applies. `aflr = pindex` in `switchToLeader` is
  intact.
- **Other changes inside the inventory.** `fileStore.NumPending` and `NumPendingMulti`
  were rewritten (direct counts from state, block-range bounds, deleted-span skipping via
  the new `SequenceSet.SpanEnd`); equivalence with the old bodies was not proven.
  `consumer.switchToEphemeral`, run when ephemeral consumers are recovered, now arms
  the inactivity timer for a pull consumer with a nonzero threshold on the leader.
  `stream.checkInterestState` clamps its `Compact` to `ss.LastSeq+1` (nats-io/nats-server#8710).
  `msgBlock.compactWithFloor` publishes the new last sequence only after the replacement
  file is installed (#8623), and `fileStore.compactLocked` replaces the block atomically
  (#8629). The TTL wheel drops an entry whose message was already removed.
  `consumer.setCreatedTime` also persists `Created` to the consumer store, and
  `processConsumerRemoval` only carries over the assignment's group node; its
  `Created`-time guards are unchanged.

#### The v2.15.1 → v2.15.2 audit

Every non-test server file of the two trees was compared. Fourteen changed (`const.go`
only in its version string), in five themes, and none of them is a JetStream file:
`jetstream*.go`, `stream.go`, `consumer.go`, `raft.go`, `memstore.go` and `mqtt.go` are
byte-identical, so every row of this list, every `make depproof` anchor and every symbol
`internal/mqtt/shim_natsalias.go` aliases is unchanged.

- **The store** (`filestore.go`): `readStreamState` gained bounds checks on the subject and
  block counts and on each subject length in the index state file, refusing a malformed
  file as `errCorruptState` (which rebuilds from the blocks) instead of overflowing. A
  well-formed state file reads exactly as before. Every other function of the file is
  byte-identical, including every store-level site
  [issue #110](https://github.com/nberlee/mqtt-nats-broker/issues/110),
  [issue #111](https://github.com/nberlee/mqtt-nats-broker/issues/111) and
  [issue #112](https://github.com/nberlee/mqtt-nats-broker/issues/112) cite and the
  recovery, tombstone and limit paths behind MAXMSGSPER-REVIVAL.
- **Auth callout** (`auth_callout.go`): the callout's issued user is checked against its
  `allowed_connection_types` (`connectionTypeAllowed`, after the scoped template is
  applied). That corrects CALLOUT-CONN-TYPES; its witness fails on v2.15.1 and passes on
  v2.15.2. The broker dials every client as a standard connection, so a callout that
  restricts an issued user to `MQTT` alone now refuses it (`docs/AUTHENTICATION.md`).
- **`$MQTT.` permissions** (`client.go`): the implicit allowance of `$MQTT.` subjects for
  non-client connections now excludes leafnode connections. Not reached: this broker uses
  no leafnodes (embedded mode refuses them, and the external mode documents none).
- **Queue-group selection** (`client.go`, `sublist.go`, `accounts.go`, `events.go`,
  `server.go`, `route.go`, `gateway.go`, `leafnode.go`, `util.go`): a remote queue
  subscription that represents several members is picked in proportion to their number.
  It changes only how a delivery is spread across remote queue members.
- **OCSP** (`ocsp.go`, `ocsp_peer.go`) and the build files: not reached.

#### The nats.go v1.55.0 → v1.56.0 audit

Every non-test file of the two module trees was compared; the client changed in
`nats.go`, `ws.go`, `js.go`, `object.go` and, under `jetstream/`, `publish.go`, `pull.go`
and a comment in `jetstream.go`. This records what the client changed.

- **Drain across a reconnect** (`resendSubscriptions`): a draining subscription is no
  longer re-sent on reconnect (nats-io/nats.go#2232), so a drain that spans a reconnect
  ends with no server interest. That corrects DRAIN-ACROSS-RECONNECT
  (`docs/known-upstream-issues.md`); `TestDrainedSubscriptionLeavesNoServerInterestAcrossReconnect`
  fails on v1.55.0 and passes on v1.56.0.
- **TLS selection** (nats-io/nats.go#2245): `TLSConfig`, `RootCAsCB` or `TLSCertCB` set on
  the options now ask for TLS as `Secure` does, `SetServerPool` with a `tls://` URL turns
  TLS on, and `ErrSecureConnWanted` is returned wrapped. When TLS follows a plaintext INFO,
  that INFO's `connect_urls` are not used: against a 2.12 or later server the client waits
  up to its connect `Timeout`, after the first PONG, for the INFO the server sends inside
  TLS (`readPostPongInfo`). A discovered server takes the credentials the client used for
  the server that reported it, never user info inside a `connect_urls` entry, and a bare IP
  discovered through an IP entry keeps that entry's TLS name.
- **Reconnect errors**: a reconnect attempt that fails in `processConnectInit` (a TLS
  verification failure among them) is reported to `ReconnectErrCB` (nats-io/nats.go#2229).
- **Headers**: an inline status after `NATS/1.0` must be preceded by a space or tab, or the
  message is `ErrBadHeaderMsg` (nats-io/nats.go#2237); `PublishMsg` encodes headers into a
  pooled buffer.
- **JetStream**: the pull consumer's `fetch` is rewritten around a callback subscription
  with no pending limits (nats-io/nats.go#2205); both reconnect watchers that reset pending
  publish acknowledgements take their status channel as an argument (#2216, #2218); an
  object-store link passes the caller's options on (#2220).
- **WebSocket client** (`ws.go`): malformed close frames and a compressed frame without
  negotiated compression are protocol errors (#2225, #2226).
- **Unchanged:** the in-process connect path INPROCESS-REFUSAL cites (`createConn`,
  `connect`, `timeoutWriter`, the `FlusherTimeout` install) is byte-identical;
  `processConnectInit` and `sendConnect` changed only on the TLS-after-INFO branches.

#### The v2.15.0-RC.1 → v2.15.0 GA audit

Four of the functions named in this list moved between the RC and the GA, and one
file-level delta sits beside them. All five were read function-for-function:
`fileStore.PurgeEx` takes `fs.mu` earlier, a lock-placement change with the same
observable purge semantics; `jsStreamInfoRequest` resolves `js.streamAssignment` first and
falls back to `streamAssignmentOrInflight` only when that is nil, and `jsMsgGetRequest`
uses `js.streamAssignment` with no fallback; `processJetStreamMsgWithBatch` gained a
trailing `deferResponse bool` that only the batch-member loop sets, so it is confined to
the atomic-batch commit path; and `server/jetstream_batching.go` differs only by
`SyncOnFlush: true` on the batch staging store's `FileStoreConfig`, with
`checkMsgHeadersPreClusteredProposal` byte-identical. Every other named row is
byte-identical across the two trees.

**The GA carries no change to the store-level error-classification sites that
[issue #110](https://github.com/nberlee/mqtt-nats-broker/issues/110), [issue #111](https://github.com/nberlee/mqtt-nats-broker/issues/111)
and [issue #112](https://github.com/nberlee/mqtt-nats-broker/issues/112) cite.**
`LoadLastMsg`, `loadLast`, `loadLastLocked`, `firstMatching`,
`cacheLookup`, `cacheLookupNoCopy`, `LoadMsg`, `LoadNextMsg` and
`checkMsgHeadersPreClusteredProposal` are byte-identical between RC.1 and GA.
[issue #110](https://github.com/nberlee/mqtt-nats-broker/issues/110), [issue #111](https://github.com/nberlee/mqtt-nats-broker/issues/111)
and [issue #112](https://github.com/nberlee/mqtt-nats-broker/issues/112) cite
RC.1 line numbers, which remain correct for the bodies they name; only the
line numbers shifted. This is a statement about the dependency and nothing more — what
those sites cost this broker is each finding's own question.

#### The v2.15.0-preview.1 → v2.15.0-RC.1 audit

The rows it settles describe the current pin, which carried them forward unchanged.
`server/jetstream_batching.go` was byte-identical across those two trees apart from its
copyright line, which settles `checkMsgHeadersPreClusteredProposal`, the per-subject
expectation's fallback to the leader's applied state, and the same-batch cross-subject CAS
refusal in one reading. Also unchanged across *those* two trees, function for function
(four of them moved later, at the GA, and the section above governs them): `PurgeEx` in
both stores and both purge API paths, `jsStreamInfoRequest`, `jsMsgGetRequest`,
`processJetStreamMsg`, `processAckMsg`, `deleteMsg`, `checkConsumerCfg`,
`checkNewConsumerConfig`, `enforceMsgPerSubjectLimit`, `recalculateClusteredSeq`,
`rejectBatchState`, `getPublicConsumers` and `checkAckFloor`; and `canConsistencyCheck :=
!isClustered`, the store-side `interestRetention` check, the `JSExpectedLastSubjSeq`
handling, `AllowMsgTTL`, `PubAck.Duplicate`, the `ActionCreate` config comparison and the
redelivery-before-`MaxAckPending` ordering all carry over at the same sites.

RC.1 is two weeks of upstream `main`, so most of what moved — stream migration, peer
remap, evacuate, sources and mirrors — is outside anything below. **Scoped to the rows
in this list, one delta is a live constraint on this broker and the rest are benign.**
The live one is a new server-wide default cap of 1000 consumers per stream, which the
broker cannot see and cannot opt out of from the client side; it has its own bullet
below, and it is [issue #97](https://github.com/nberlee/mqtt-nats-broker/issues/97).

The benign ones, recorded so a later bump does not rediscover them.
`processJetStreamMsgWithBatch` gained **early** maximum-message-size and header-size
(`len(hdr) > math.MaxUint16`) checks in addition to the existing late size check; all are
gated on the same `canConsistencyCheck`, so clustered apply still enforces no size limit
and the stream prerequisites' position on `MaxMsgSize` is unaffected.
`applyStreamEntries` gained a `RaftNode` parameter, used only to pass the node into
`resetClusteredState`; the batch buffering inside it is untouched.
`deleteNotActive` changed in three ways. Its timing now counts an **expiring** pull
request as activity for the inactive threshold and checks waiting interest before the
elapsed-time branch, which delays a reap and never advances one — the direction the
`InactiveThreshold` row depends on. Its **clustered deletion protocol was replaced**:
where a requesting server checked `ca.sameIdentity(nca)` locally and then shipped a
pre-encoded delete through an unfenced `meta.ForwardProposal`, it now sends a *request*
naming account, stream, consumer and the consumer's `Created` time, and the meta leader
re-resolves the assignment under `js.mu`, requires `ca.Created.Equal(del.Created)`, and
only then proposes, term-fenced through `cc.meta.Propose(cc.term, …)`. And
**`sameIdentity` dropped its `Group.Name` comparison**, so a consumer's identity there is
now name, stream and `Created` alone.

State what that does and no more. It adds a **pre-proposal** identity check; it does not
newly close the same-name recreation hazard, because the apply-time guards that already
covered it are unchanged between the trees — `processConsumerRemoval` still removes only
on a matching `Group.Name` and still guards the local cleanup with
`!o.createdTime().After(created)`. (The function around them did change: it gained a
stream-migration nudge. The guards did not.) The dropped group comparison is the delta
with a behavioral edge: after a peer remap the requester now still recognises its own
consumer and keeps asking, where before the changed group name ended the retry loop. Both
versions retry, so this is a change in when requesting *stops*, not a claim that the two
are equivalent.

Which of **this broker's** consumers carry an effective inactivity timer, and what a reap
would cost each family, is a broker-behavior question this dependency audit deliberately
does not answer. What the audit does establish is the input: a timer is effective from
either source, a threshold set on the consumer itself or the stream's
`ConsumerLimits.InactiveThreshold`, which **both** trees substitute when a consumer
requests zero. (Since [issue #107](https://github.com/nberlee/mqtt-nats-broker/issues/107)
this broker requests a threshold for none of the plain QoS 1/2 source or PUBREL consumers
and has no option that would: they are created with no threshold and admission refuses one
whose effective configuration carries one.) One consequence of that substitution, for the
affine owner's create path specifically, is
[issue #98](https://github.com/nberlee/mqtt-nats-broker/issues/98); the other consumer
families are not audited here either way. `decDeliveryCount` no longer creates a map entry
or underflows when decrementing an absent sequence, a fix to redelivery bookkeeping in the
direction of fewer spurious `rdc` keys. `rebuildDedupe` reads `lmsgId` from the last
stored message up front instead of inside its scan loop, which is recovery-path only and
does not touch the dedup map's independence from message removal. And two Raft changes sit
next to the readiness envelope without moving it: `isLeaderOverrun` gained an
estimated-byte threshold *in addition to* its entry-count one, so a node pauses at least
as readily as before, and `Processed` gained an R1-only fast election reset. Neither
touches `n.observer || n.paused || n.processed < n.commit`, the refusal the envelope is,
to which 2.15.1 added `n.scaleUp` (see the v2.15.0 → v2.15.1 audit above); `depproof`'s
`m-behind-campaign` mutates it.

- **Per-subject CAS** (`Nats-Expected-Last-Subject-Sequence`). A store carrying it is
  accepted only if the subject's last sequence matches, **except for an expectation of
  ZERO, where the pinned server accepts it after a store read it could not complete. That
  is [issue #112](https://github.com/nberlee/mqtt-nats-broker/issues/112)**, and this row
  is the contract it faults. `LoadLastMsg` (`server/filestore.go:9531`) normalizes a
  failed lookup, and any nil message, to `ErrStoreMsgNotFound`, and both admission checks
  then clear exactly that error when the expectation is zero: at `server/stream.go:6703`
  on the standalone path and at `server/jetstream_batching.go:801` on the clustered
  preproposal path. So in **both deployment modes** a **create-only** store is admitted
  over a record that exists and could not be read. A NONZERO expectation is not defeated
  by that conversion. Every claim below in this row concerns proposal ORDERING and is
  unaffected; [issue #112](https://github.com/nberlee/mqtt-nats-broker/issues/112) is an
  occupancy question, not an ordering one, and it is not closed by
  [issue #34](https://github.com/nberlee/mqtt-nats-broker/issues/34)'s route inventory.
  See `docs/known-upstream-issues.md`
  ([issue #112](https://github.com/nberlee/mqtt-nats-broker/issues/112)) for the summary;
  the full census of this broker's create-only writers and the
  demonstrated-versus-suspected analysis go to the upstream report, to be filed after
  alpha. The check is made
  before the proposal and is not repeated at clustered apply (`canConsistencyCheck :=
  !isClustered`, `server/stream.go`), yet two writes from one base across a leader
  transition cannot both reach a proposal
  ([issue #34](https://github.com/nberlee/mqtt-nats-broker/issues/34)): both routes by
  which such a write could reach a proposal are closed. An operation whose captured
  proposing term outlives that term is refused by Raft's comparison of the captured term
  against the current one (`nats-io/nats-server#8370`, 2.14.4); a current-term write,
  which that comparison cannot refuse, is refused by a readiness envelope under which a
  node behind on applies neither leads nor serves, and then by the per-subject expectation
  a serving leader reconstructs from its own APPLIED state. `test/depproof/` carries the
  route inventory, the fixtures, written refutations for seven other shapes, the scoped
  post-start mirror/source drift exclusion, and one discriminating mutation per live
  mechanism; `make depproof` runs them against isolated nats-server checkouts, and a
  version bump must. The harness does not carry the closure alone: the pinned source
  identifies the same boundaries, and a NATS maintainer explicitly confirmed that
  leader-local in-flight ownership plus applied-before-serving guarantee correct header
  enforcement across elections
  ([`nats-server#8469`](https://github.com/nats-io/nats-server/issues/8469#issuecomment-5304075553)).

  What this does NOT license is deleting the write-lineage machinery wholesale: those
  mechanisms also cover ambiguous acknowledgements, out-of-band deletion and stream
  recreation, which are not proposal-ordering questions, and each remaining per-stream
  finding owns its own consequence audit. Every write to `$MQTT_qos2in` carries its
  expectation ([issue #36](https://github.com/nberlee/mqtt-nats-broker/issues/36)), and
  every claim write to `$MQTT_qos2assign` is funnelled through one CAS helper that always
  emits its expectation
  ([issue #37](https://github.com/nberlee/mqtt-nats-broker/issues/37)), so neither needs
  lineage; `$MQTT.inflight.` reached the same verdict on lineage
  ([issue #38](https://github.com/nberlee/mqtt-nats-broker/issues/38)), and the reachable
  defect it found is remedied by identity conditioning plus bounded destruction rather
  than lineage. A rejection is reported structurally (`JSStreamWrongLastSequenceErrF`
  10071, or 10164 under clustered inflight contention). 10164 means *transient
  contention*, not "the subject moved", so every rejection is resolved by re-reading
  rather than classified directly.
- **A stream purge takes a subject filter and a sequence CUTOFF together**
  (`JSApiStreamPurgeRequest`). `Sequence` means "purge up to but **not including** this
  sequence" and combines with `Subject`, so one request can remove a subject's records at
  or below a chosen watermark and leave everything above it
  (`server/jetstream_api.go:495-502`, v2.14.5). Three properties this design relies on:
  `Sequence: 1` is an explicit no-op in both stores (`server/filestore.go:9933`,
  `server/memstore.go:1447`), which is why a zero cutoff is refused rather than sent — it
  would report success for a purge that removed nothing; the two stores agree on the
  cutoff's **semantics** while differing in mechanics (`fileStore.PurgeEx` clamps a block's
  upper bound only when the cutoff falls inside that block's filtered range,
  `filestore.go:10048`, where `memStore.PurgeEx` sets it unconditionally,
  `memstore.go:1481`); and the clustered path proposes the whole request through Raft
  (`jetstream_cluster.go:8816`) substituting a leader-stamped `LastSeq+1` **only when
  `Sequence == 0`** (`:4308-4317`), so a non-zero cutoff travels verbatim and upstream
  itself treats `Sequence: 0` as the shape needing care. The corollary that matters: an
  unconditioned purge on a clustered stream is bounded only at PROPOSAL time, which is
  after the caller's own enumeration, and on `R1` it is not bounded at all. This is what
  `purgeQoS2Hold` depends on
  ([issue #66](https://github.com/nberlee/mqtt-nats-broker/issues/66));
  `StreamState.LastSeq` arrives with the enumeration
  that supplies the cutoff, though see the next bullet for what it is not. The reclamation
  of a retired generation or lifecycle depends on it too
  ([issue #133](https://github.com/nberlee/mqtt-nats-broker/issues/133)): each purge
  sends one wildcard filter (`ob.*.<idHash>.<g>`, `ob.*.<idHash>.<g>.>`,
  `shl.<idHash>.<g>`, or the lifecycle's `ob.*.<idHash>`, `ob.*.<idHash>.>`,
  `shl.<idHash>.>`) with `Sequence` set to the recorded bound plus one, so it removes the
  filter's records at or below the bound, every one written before the retirement's
  fence, and nothing written after it. The bound is the stream's `LastSeq` read after the
  fence committed, so it is never zero.
- **`STREAM.INFO`'s `State` and `State.Subjects` are two separate store reads**, not one
  snapshot: the response's `State` is built by `mset.stateWithDetail` and `State.Subjects`
  is filled afterwards by `mset.store.SubjectsTotals` (`server/jetstream_api.go:2018-2045`,
  v2.14.5). So a subject can appear in the returned map while its record sits ABOVE the
  returned `LastSeq`, and a walk begun against an empty stream can be handed a non-empty
  map with `LastSeq == 0`. The map carries per-subject **counts**, not sequences, and is the
  later sample, so the pair licenses **no inference at all** about where the returned
  occupants sit: they may lie on either side of `LastSeq`. `LastSeq` is usable for exactly
  two things — as a destructive cutoff, and as the point a sequence walk resumes from to
  cover what the map may have missed (the next bullet) — and never as an inventory of what
  is at or below it.
  Both directions are handled where they are depended on
  ([issue #66](https://github.com/nberlee/mqtt-nats-broker/issues/66)): a record
  above the cutoff
  is spared, and an unusable watermark is re-sampled rather than acted on.
- **A wildcard `next_by_subj` read that starts past a match reads every block up to the
  next one, and a block whose subject index has expired is read whole.** In the pinned
  `fileStore.LoadNextMsg` only a read starting at or below the first sequence jumps through
  the stream's subject index; a later one walks the blocks from its start, and
  `firstMatching` loads a block entirely to rebuild its per-block subject state, which
  expires after two minutes without activity (`defaultFssExpiration`). The jump ahead
  (`checkSkipFirstBlock`) is off for a wildcard once the stream holds 64k subjects, and
  even below that it cannot pass the block of the earliest match. All of it runs under the
  store's read lock and the API handler's `isolateMu` read lock, so the stream's writers
  wait behind it. On `$MQTT_sess` the session records are a sparse class among the
  outbound and shared records, so a sequence walk of them from one long-lived early record
  read the whole stream once per sweep tick
  ([issue #179](https://github.com/nberlee/mqtt-nats-broker/issues/179)). The sweeps that
  need every session record therefore go through `walkSessionRecords`: one subject listing
  (`STREAM.INFO` with a subjects filter, answered from the subject index without reading a
  block), each listed subject loaded by `last_by_subj`, and a sequence walk from the
  listing's `LastSeq + 1`. Because `State` is built before the map, every record at or
  below `LastSeq` that still exists when the map is computed is listed, and everything
  written after it is above it. The tail never crosses the historical prefix; it keeps the
  exposure over the block holding `LastSeq` and whatever was written while the listed loads
  ran. A listing that does not fit one page is not a census (pages are separate
  computations, and a delete between them shifts the offsets past a record that never
  left), so past `JSMaxSubjectDetails` session records the walk runs by sequence from the
  start with the whole cost.
- **An atomic batch is indivisible at APPLY, not at Raft** (`AllowAtomicPublish`).
  Raft preserves nothing about a batch: `ProposeMulti` pushes the entries
  individually, `runAsLeader` pops whatever prefix exists, and each regrouped batch
  rechecks leadership on its own — so a committed FIFO prefix without its commit
  entry is a real outcome. It applies **nothing**. Batch identity is carried in the
  stream entry encoding instead (`encodeStreamMsgAllowCompressAndBatch` stamps every
  entry with its batch id and sequence and marks the last one a commit op), and
  `applyStreamEntries` enforces it: a committed non-commit member is counted and its
  entry buffered in memory, never stored, and only a gap-free commit op replays every
  buffered member into the store under a single `mset.mu` hold. An abandoned prefix is
  accounted for through `clfs` and stores nothing on any replica. That is what makes
  the accepted-CONNECT pair below indivisible, and it is **measured** rather than
  argued: `test/depproof/`'s R-batch row, its `m-batch-apply-eager` mutation, and a
  broker sentinel over a real R3 `$MQTT_sess`.

  Two limits belong with it. The guarantee is a **historical commitment at the moment
  of the write**, not an invariant over time — the session-record subject is a
  `MaxMsgsPer: 1` register, so a later legitimate save replaces what the batch
  committed. And a hard kill *between* two members' store writes **can** leave partial
  durable residue on a replica: each member goes separately to `StoreRawMsg`. Recovery
  skips the stored members and applies the remainder, so the post-recovery state is the
  whole batch — convergence, not the absence of residue.
- **`MaxMsgsPer: 1`** turns a subject into a single-slot register: a new record
  evicts the old one, so a stream sequence names a record, never a subject.
- **Every store receives a fresh sequence, assigned before the proposal and applied
  in log order.** The leader stamps the sequence into the replicated entry and every
  replica applies entries in that order (`server/stream.go`), so no two accepted
  writes to a stream ever share a sequence and store state is always a prefix of the
  log. That is what makes a sequence usable as an **advancing identity** where a body
  cannot be: identical bytes are exactly what a re-sent claim produces, so a body
  field can be replayed while a sequence cannot.
- **A named consumer create ADOPTS, unless it says `ActionCreate`.**
  `CreateConsumerRequest.Action` 0 is create-or-update, so re-issuing a create for a
  name that already exists returns the EXISTING consumer at its current position and
  replays nothing — measured against the pinned server, standalone and clustered. With
  `ActionCreate` the server compares the submitted config against the existing one,
  **including custom metadata**, adopting only a byte-identical config and refusing
  anything else with `consumer already exists` (10148). Two consequences the ephemeral
  consumers depend on: a fresh delivery position can only be obtained by DELETING the
  name first, never by inspecting the create response; and an independent per-run nonce
  in the metadata is what makes a colliding run's config unequal. Custom metadata is
  also **not sticky** — a create-or-update that omits it wipes every custom key,
  leaving only the server's own `_nats.*` — so every create sends the full map. See
  "Per-run ephemeral consumer identity".

- **A structured create error does not prove nothing was created.** Both the standalone
  and clustered paths validate and can fail BEFORE they look up an existing consumer,
  and clustered creation can establish the consumer assignment and then fail on
  `setLeader`. So no error code partitions "our create landed" from "someone else's
  consumer is at that name", which is why only a CONFIRMED create licenses a cleanup
  delete.

- **The message-get API is answered by the stream leader.** `loadLastMsgFor` and
  `loadMsg` are served by the leader alone (`server/jetstream_api.go`), so a read
  issued after a confirmed write observes that write; a lagging follower cannot
  answer with an older view. Several orderings here are load-bearing on that — a
  read taken after the record subject is observed empty is at least as new as the
  deletion that emptied it.
  A successful message GET is answered outside the API layer (`jsMsgGetRequest`: "Don't
  send response through API layer for this call"), so the account's JetStream API counter
  (`AccountInfo().API.Total`) never counts it; only a failed one is counted. The broker's
  dominant request class is therefore invisible to that counter, and the request census
  (below, "Measuring the request paths") is what counts it.
- **Interest retention.** A store with no matching consumer interest **succeeds and
  keeps nothing** — the server skips the message, still records its dedupe entry,
  and returns an *ordinary* success acknowledgment carrying a sequence that holds
  nothing. A publish response therefore never proves a record exists; only delivery
  or a presence check at the returned sequence does. Correspondingly, deleting a
  consumer deletes the messages it still held, so "absent" never proves
  "delivered".
- **Deduplication entries outlive their messages.** `deleteMsg` does not clear a
  `Nats-Msg-Id` entry, so re-storing under the same id inside the window can be
  accepted as a duplicate that stores nothing. Anything that must exist is verified
  by presence, and identities that need to be re-attempted carry an attempt
  counter.
- **`PubAck.Duplicate`** flags a deduplication hit. Useful diagnostically; it does
  not remove the need for the presence check, because a no-interest skip is an
  unflagged success.
- **Redeliveries are processed before the pending-cap check.** A consumer at
  `MaxAckPending` still delivers messages already eligible for redelivery, so a backlog of
  unacknowledged deliveries drains rather than wedging. This is what makes a withheld
  delivery's `AckWait` re-offer a DELAY rather than a deadlock; see "A duplicate plain
  filter that downgrades then upgrades keeps its consumer" in `docs/CONFORMANCE.md`.
- **Per-message TTL** and **JetStream double ack** (`AckPolicy` explicit with a
  confirmed acknowledgment), used where a cleanup must be known to have landed. The
  confirmation is an EMPTY reply with no header (`consumer.go` `sendAckReply`); a reply
  carrying a `Status` is no confirmation, per the next bullet.
- **A publish nobody receives is answered with a header-only status.** nats.go sets
  `headers` and `no_responders` in CONNECT whenever the server supports headers
  (`connectProto`), with no option to opt out. The server, after trying local and gateway
  delivery, answers a reply-bearing publish that reached nobody with `NATS/1.0 503` and a
  `Nats-Subject` header, empty body, sent only to a subscription of the PUBLISHING
  connection that matches the reply through the account sublist
  (`processInboundClientMsg`, `subForReply` in `server/client.go`). The JSA publishes on
  the service connection that also holds its `$MQTT.JSA.<run id>.>` reply subscription,
  which is an asynchronous callback subscription, so nats.go hands the status over as an
  ordinary message (it converts it to `ErrNoResponders` only for its request mux,
  JetStream helpers and synchronous subscriptions). `processJSAPIReplies` classifies it
  once, before any per-kind decode: a `Status` header in the reply's own header block
  (`msg[:pa.hdr]`, as `frameNATSMsg` framed it) makes the reply a status of any code,
  never an answer to decode and never a double-ack confirmation. The error is an
  `ApiError` carrying the status as `Code` and NO JetStream error code; every classifier
  in the broker matches by error code and none is zero, so a status lands where a timeout
  lands: ambiguous, never a definite refusal. Where this is reached in production: a
  consumer's ack subscriptions (`$JS.ACK.<stream>.<consumer>.>` and the v2 form below)
  exist only while it is leader and are removed on step-down and on delete (`consumer.go`
  `setLeader`, delete), and a clustered stream's subjects are subscribed on its leader, so
  a leader change CAN answer an ack or a store with a 503 (or, where the publisher's
  server still holds stale interest, with a timeout); `$JS.API` / `$JS.<domain>.API`
  answer 503 when the account's JetStream or the domain's leafnode link is gone. Witnessed
  on a real server by `internal/mqtt/jsa_no_responders_test.go`.
- **A push delivery carries its consumer delivery sequence, and an idle heartbeat
  summarises the deliveries before it.** Every push delivery's reply is
  `$JS.ACK.<stream>.<consumer>.<dc>.<sseq>.<dseq>.<ts>.<pending>` (`consumer.ackReply`),
  `AckNone` included, and `dseq` increases by one per delivery. A push consumer with
  `IdleHeartbeat` sends, whenever it is idle and has interest, `NATS/1.0 100 Idle
  Heartbeat` carrying `Nats-Last-Consumer` and `Nats-Last-Stream` (`sendIdleHeartbeat`)
  through the SAME outbound queue as its deliveries, after resetting the heartbeat timer
  on each delivery — so a heartbeat is ordered after every delivery it summarises
  (verified against the v2.15.1 source; it is what nats.go's ordered consumer and the
  server's own mirror rely on). The delivery itself carries its ORIGINAL stream subject;
  only a heartbeat carries the deliver subject. `DeliverByStartSequence` with
  `OptStartSeq` starts a consumer at a stream sequence. The retained observer's loss
  detection rests on all four (see "The retained index is ordered by stream sequence").
- **An acknowledgement reply has two layouts, and the broker reads both.** The layout
  above is v1. The v2 layout inserts the JetStream domain (`_` when none is configured)
  and the account-name hash before the stream:
  `$JS.ACK.<domain>.<acchash>.<stream>.<consumer>.<dc>.<sseq>.<dseq>.<ts>.<pending>`. The
  server option `js_ack_fc_v2` selects which one a consumer EMITS (`consumer.ackReply`);
  at the v2.15.2 pin it is off, and upstream's `main` states it becomes the default in
  2.16.0. Whatever it emits, the leader of an acknowledging consumer subscribes BOTH
  layouts (`consumer.go` `setLeader`), so either reply is accepted. The broker's
  obligation is only to read what arrives and to answer on it verbatim. It parses by
  token count in exactly two places, `ackReplyInfo` (the sequences, delivery count and
  timestamp) and `mqttParseSourceAckReply` (stream, consumer, sequence: the in-flight
  register's shape check and the shared-group source-ACK gate's scope); it never
  rebuilds a reply, and the only literal comparisons of reply strings compare two copies
  of ONE recorded `source_ack_reply` (record immutability, terminal-source ownership), so
  no comparison spans the two layouts. Flow control (`$JS.FC`), the flag's other half,
  never reaches the broker: no broker consumer sets `FlowControl`. Every node of the
  replicated test harness runs `js_ack_fc_v2`, and single-node tests run the pin's
  default, so CI reads both layouts. `TestMQTTAckReplyLayoutV2Replicated` is the witness
  under a named account, a configured domain and the recommended client ACL: it feeds
  every acknowledgement it observes on the wire to both parsers (and a shared source's to
  the gate's scope), and checks from the consumers' own
  accounting a QoS 1 acknowledgement, a takeover broker acknowledging on the v2 reply
  the previous broker recorded (across a consumer-leader change, with no redelivery), a
  PUBREL consumer's redelivered reply acknowledged at PUBCOMP, and a shared group's
  source held by a HandBack on its v2 reply (paced NAK, the gate refusing a positive
  acknowledgement) until another member takes it.
- **Consumer inactivity limits.** `InactiveThreshold` gives a durable a delete
  timer; a stream-level `ConsumerLimits.InactiveThreshold` imposes one that a
  consumer cannot opt out of. Where a durable must survive an offline session, the
  stream is checked and the feature is refused rather than silently reaped.
  [issue #107](https://github.com/nberlee/mqtt-nats-broker/issues/107)
  admission requires zero EFFECTIVE inactivity (a stream limit substituted for a zero
  request included) for every source and PUBREL consumer an obligation depends on: it
  reads the stream limit and the server-reported consumer configuration at admission
  and refuses, with no fallback. That is a snapshot, not a fence; the
  supported-configuration boundary is in `docs/CONFORMANCE.md`, "The source consumer's
  lifecycle".
  **Why the stream is read and not only the consumer** (verified in v2.15.1): a stream
  limit is substituted into a consumer requesting zero by `setConsumerConfigDefaults`
  (`server/consumer.go`), which a stream UPDATE does not apply to existing consumers (it only
  validates them, `stream.go` and the clustered `jetstream_cluster.go` update path) but every
  re-add does, recovery included (`jetstream.go` standalone recovery and the clustered
  consumer-assignment path both re-add through it). So a limit imposed after a consumer was
  created is absent from the consumer's reported configuration and arms its timer at a later
  re-add; only the stream's configuration shows it.
- **A server-side default caps consumers per stream, and asking for unlimited does not
  opt out.** From the v2.15.0 line the server carries a `default_max_consumers` option
  whose own default is `JSDefaultMaxConsumersPerStream` = **1000**
  (`server/opts.go`, `server/jetstream_api.go`). Both the standalone
  (`addConsumerWithAssignment`) and the clustered (`jsClusteredConsumerRequest`) create
  paths apply it whenever the stream's `MaxConsumers` **and** the account tier's
  `MaxConsumers` are both `<= 0`; upstream states in the code that `-1` counts as "not
  set", precisely so the default cannot be opted out of per stream or per account. That
  is the exact configuration four of this broker's own stream prerequisites **require**
  ([issue #97](https://github.com/nberlee/mqtt-nats-broker/issues/97)'s dossier
  holds the canonical inventory; `$MQTT_qos2assign` is not among them,
  since it has no consumers). Two of the four reach the cap on independent axes:
  `$MQTT_msgs` carries one durable per subscription, shared group and drain, so a
  deployment reaches 1000 there and SUBSCRIBE begins failing with
  `JSMaximumConsumersLimitErr` (10026); `$MQTT_out` carries per-session PUBREL and affine
  durables, which scale with concurrent sessions instead. The cap is charged on **new
  consumer admission only** — an adopt of an existing name is exempt — so what fails is a
  create of a consumer not yet present, not steady state. Nothing in either stream's shape
  explains the refusal.
  The option is server-side and is not reported by `STREAM.INFO` or by
  `$JS.API.INFO`, so **the broker cannot detect it from a client connection**: this is
  a deployment prerequisite alongside the version floor — every JetStream peer must be
  configured `jetstream { limits { default_max_consumers: -1 } }`, or the account tier must
  carry an explicit positive `max_consumers` above the broker's working set. This is
  unconditional, which is one of the reasons the floor was raised to 2.15.0: every
  supported peer carries the option, so there is no version boundary to state and none to
  get wrong. It is
  unenforced for an external server, and it is
  [issue #97](https://github.com/nberlee/mqtt-nats-broker/issues/97). An
  embedded server is the
  broker's own, so there it IS enforced: an unset (or 0) value is set to -1 and any
  other value is refused at startup (see "Embedded NATS").
- **`CONSUMER.LIST` pages cover positions, not returned entries, and the two handlers
  cover them differently.** The standalone `jsConsumerListRequest`
  (`server/jetstream_api.go`) examines the stream's consumers from the offset until it has
  RETURNED 256 infos: an offline consumer goes into `Missing` (and `Offline`) and does not
  count, and one closed under it (`info()` nil) is skipped silently, so a page can examine
  more than 256 positions. The clustered `jsClusteredConsumerListRequest`
  (`server/jetstream_cluster.go`) selects 256 ASSIGNMENTS first and reports each as an
  answered info, as a synthetic all-peers-offline entry that carries only the assignment's
  config and `Created` with no top-level name and is ALSO in `Missing`, or as timed out
  (4 s) and in `Missing` only; an exhausted offset is answered with an empty page and
  `Total` 0. Names are sorted for NAMED consumers only: the clustered handler selects by
  `Config.Name` and sorts the reply by `ConsumerInfo.Name`, and unnamed ephemeral
  assignments share the empty key. `consumerList` (`mqttWalkConsumerList`, `jsa.go`)
  therefore advances by the distinct names a page accounts for across its entries and
  `Missing` (exact clustered; an under-count standalone, which only re-reads an overlap the
  name dedup absorbs), never by `len(Consumers)`, does not stop on a page with no infos,
  and does not return a `Missing`-named entry. Its one production caller is the
  `$MQTT_msgs` orphan-durable sweep, which deletes only consumers it positively listed, so
  a walk that misses a consumer (pages are not a snapshot) costs coverage, never a delete.

### Stream prerequisites

Every broker-owned `$MQTT_*` stream is provisioned through one convergence shape
(`ensureBrokerStream`, `internal/mqtt/stream_prereqs.go`): create-or-lose, then an
**unconditional authoritative re-read**, then a per-stream validator over that
re-read — so a create-race loser (and equally the winner, whose create response is
not authoritative for what now exists) validates the stream that is actually
there, never the config it asked for. The seven streams are entries in one ordered
provisioning table iterated by a single loop, so none can be provisioned outside
the shape. A stream that fails its validator **fails account-manager
initialization** with recreate guidance; nothing is repaired or updated in place,
because a store another broker may still be serving must not be mutated under it
(see "Compatibility boundary"). Before any validator, the re-read must carry the
persisted format this build reads, or it is refused with the format's own guidance (see
"The persisted format").

Each validator's list is **derived from what that stream's owner actually does**
— the stores, CAS writes, deletes, purges, consumers and scans in its feature
file — never copied from another stream's list. A setting absent from a list is
an audited *non-prerequisite* with a written reason, not an oversight: rejecting
a setting no owner operation depends on would refuse legitimate deployments.
`TestStreamValidatorFieldCoverage` enforces the audit — every `StreamConfig`
field carries exactly one disposition (rejected, waived, or dominated — the last
meaning its only enabling configuration is already rejected by a named check) for
every validator.

A shared shape covers what is a prerequisite of *every* owner because it is a
prerequisite of storing and reading a record at a named subject at all: the exact
subject space, file storage, no mirror, the configured replica count, not sealed,
no subject transform, no republish, not a counter stream, acknowledgements on,
no rollup headers admitted (`AllowRollup` lets any writer with publish
permission purge up to the whole stream in one `Nats-Rollup` message — the same
evict-live-state hazard class as the global limits every owner rejects, but
attacker-triggered), and the default persistence mode. Everything else is
per-owner:

| Stream | Owner does | Prerequisites beyond the shared shape | Audited non-prerequisites (reason) |
|---|---|---|---|
| `$MQTT_sess` | THREE record families, each in its own subject space. **Session records**: per-subject record CAS, `loadLastMsgFor`, filtered scans, exact-sequence confirmed deletes (teardown release, expiry, and the restore's delete of an obsolete record); **one ephemeral `AckNone` session-record watch consumer per broker**, filtered to the session-record space, created under a name derived from the server run and DELETED by name when a failed attempt rolls back what it confirmably created (see "The session-record watch" and "Per-run ephemeral consumer identity"); an acceptance and a teardown claim commit the record in ONE atomic batch with the authority. Every record carries `WID`/`PWID`, the write's own identity and its parent's. **In-flight and outbound records** (`$MQTT.inflight.>`, once their own stream `$MQTT_inflight`): create-only register CAS, the register+**unsent-marker** PAIR in one atomic batch ([issue #76](https://github.com/nberlee/mqtt-nats-broker/issues/76)), exact-sequence deletes of both classes, bounded enumerate-load-classify reap per retiring incarnation (teardown, registers then markers under one watermark), bounded register walk and a separate `...<gen>.*.unsent` marker walk; and the [issue #107](https://github.com/nberlee/mqtt-nats-broker/issues/107) outbound authority (see "The records" under "The outbound obligation authority"): the per-client authority CAS, every authority transition as ONE atomic batch over the authority, its create-only outcome and its members (exchange, action, resource, ledger and duty, retained manifest, chunks and `rel`, closure and recovery root, the session record, the lifecycle registry shard), the name-ownership CAS keyed by physical consumer name (absent → LIVE → RETIRED, never reused), create-only completion, readiness and close certificates, exact-sequence deletes of `rel`, retained material, recovery roots, a discarded obligation's records, and the exchanges and duty entries of positions a live generation's inventory floor retired ([issue #114](https://github.com/nberlee/mqtt-nats-broker/issues/114)), and **bounded filter purges** of a retired generation's and a retired lifecycle's records ([issue #133](https://github.com/nberlee/mqtt-nats-broker/issues/133); see "Lifecycles and generations"). **Name ownerships, the lifecycle registry and the directory shards are never deleted within the recovery epoch; every other outbound record leaves by an exact delete or by its scope's purge**, so the stream is non-empty for an account from its first accepted CONNECT; no consumers. **Shared-group lifecycle records** (`$MQTT.shared.>`, once their own stream `$MQTT_shared`): group-record CAS (`$MQTT.shared.grp.<qkey>`) and acquisition-ledger CAS (`$MQTT.shared.shl.<hash>.<gen>`, created by a generation's first acquisition and purged with its generation), a join committing the pair in one atomic batch with the authority as read, and a group-record LISTING with point reads for the retiring-entry sweep; no message delete and no consumers, and a group record is never removed within the recovery epoch. Every CAS is per subject, so no write of one family waits behind another's expectation; what the families share is the one stream leader | **exactly three subjects** — `$MQTT.sess.<domainTk>>`, `$MQTT.inflight.>` and `$MQTT.shared.>` — compared as a SET (order-independent, duplicates refused); **`AllowAtomicPublish` required** (an acceptance, a teardown claim, the PUBLISH-phase register and its unsent marker ([issue #76](https://github.com/nberlee/mqtt-nats-broker/issues/76)), every [issue #107](https://github.com/nberlee/mqtt-nats-broker/issues/107) authority transition and a shared join carry `Nats-Batch-*` headers, which a stream without it rejects, failing every CONNECT — and the batch's apply-layer indivisibility is what makes the authority and the record one commit; see the atomic-batch contract above); `LimitsPolicy`; `DiscardOld`; `MaxMsgsPer: 1`; no global limits; no `MaxMsgSize` cap; **`DenyDelete` fatal** (the teardown delete is a record's only exit; nobody resumes a marked record, so a denied delete locks the client ID out permanently; and every terminal in-flight path deletes at an exact sequence); **`DenyPurge` fatal** (it blocks the reclamation of every retired generation and lifecycle, whose records then accumulate for the life of the account). The shared-group records' former **`DenyDelete` requirement is given up**: it made their own stream immune to the upstream `MaxMsgsPer` revival defect, and on this stream they are neighbours of records that are rewritten and deleted (`docs/known-upstream-issues.md`); no `Sources`; no `SubjectDeleteMarkerTTL`; a **well-formed account recovery epoch** in `Metadata` (validated on the same snapshot; unrelated keys accepted) — this stream MINTS it, so the requirement here is well-formedness rather than equality, and every other broker-owned stream must then carry that exact value; **`MaxConsumers` unlimited** (one watch consumer per live broker, so a finite cap eventually rejects a legitimate broker start — note a configured `0` normalizes to unlimited) | `ConsumerLimits.*` (a stream `InactiveThreshold` below the watch's requested 5 minutes, or any positive `MaxAckPending` against `AckNone`, already fails the consumer create at initialization, naming the consumer — as on `$MQTT_rmsgs`); `AllowMsgTTL` (no `Nats-TTL` header sent) |
| `$MQTT_willq` | create-only CAS enqueue per WillID, state-advance CAS, filtered scans, exact-sequence deletes (confirmed terminal, no-wait scan cleanup); no purge, no consumers | exactly ONE subject (`$MQTT.willq.<domainTk>>`); `LimitsPolicy`; `DiscardOld`; `MaxMsgsPer: 1` (each per-Will subject is a single-record CAS slot); no global limits; no `Sources`; no `MaxMsgSize` cap; **`DenyDelete` fatal** with the accumulation rationale: per-WillID subjects mean deletion is the only removal, so denying it grows the outbox monotonically and every scan re-walks every Will ever fired (`done` precedes the delete, so nothing re-fires); the **account recovery epoch** in `Metadata`, required to match this account's (unrelated keys accepted) — every broker-owned stream carries it, which is what makes the seven ONE recreation unit ([issue #70](https://github.com/nberlee/mqtt-nats-broker/issues/70)) | `DenyPurge`; `MaxConsumers`/`ConsumerLimits`; `AllowMsgTTL`; **`AllowAtomicPublish`** — audited and NOT required here: only the accepting session save emits batch headers, and it writes to `$MQTT_sess`. This row states its own prerequisites rather than deriving them from `$MQTT_sess`, which would import that stream's three-subject set and its atomic-publish requirement, neither of which applies |
| `$MQTT_msgs` | plain stores with per-message TTL; durable, drained and shared queue consumers, each with an explicit `MaxAckPending`; consumer deletes; `loadMsg` by sequence; **no message delete, no purge** | **`InterestPolicy`**; `MaxMsgsPer` unlimited; no global limits; no `MaxMsgSize` cap (a review round proposed a threshold at the broker's max payload, since the PUBLISH admission preflight bounds the complete stored form; disproven — QoS 1/2 Will stores bypass that preflight, so no positive cap is provably inert); **`AllowMsgTTL` required** (every broker accepts MQTT 5.0, so any stored PUBLISH may carry a `Nats-TTL` for Message Expiry); no `Sources`; no `SubjectDeleteMarkerTTL`; `MaxConsumers` unlimited (one durable per subscription/group/drain); `ConsumerLimits.MaxAckPending` fatal when non-zero and **below** the broker's effective cap; the **account recovery epoch** in `Metadata`, required to match this account's (unrelated keys accepted) — every broker-owned stream carries it, which is what makes the seven ONE recreation unit ([issue #70](https://github.com/nberlee/mqtt-nats-broker/issues/70)) | `DenyDelete`/`DenyPurge` (no delete or purge exists); `Discard` (inert with every limit unlimited); **`ConsumerLimits.InactiveThreshold`** (runtime refusal by the drain and shared/affine guards, and by [issue #107](https://github.com/nberlee/mqtt-nats-broker/issues/107) admission, which refuses a depended-on source consumer unless the stream limit reads verified-zero and the consumer's effective threshold is zero, a snapshot at admission and not a fence; waived at startup because a limit can be imposed later; see below); `Duplicates` (best-effort narrowing only) |
| `$MQTT_rmsgs` | per-topic store with TTL incl. empty-body tombstones (the durable deletion authority); batched `loadLastMsgForMulti` reads; **no explicit message-delete or purge API calls**; one ephemeral `AckNone` consumer per broker, with `IdleHeartbeat`, which this owner both CREATES and DELETES by name — the delete is what gives a retried initialization a fresh `DeliverAll` position, and a mid-run reset its `DeliverByStartSequence` resume at W+1 (see "Per-run ephemeral consumer identity" and "The retained index is ordered by stream sequence") | `LimitsPolicy`; `DiscardOld`; `MaxMsgsPer: 1`; no global limits; no `MaxMsgSize` cap; **`AllowMsgTTL` required** (as on `$MQTT_msgs`); no `SubjectDeleteMarkerTTL` (markers were evaluated and declined by [issue #63](https://github.com/nberlee/mqtt-nats-broker/issues/63): they require `AllowRollup`, which the shared shape refuses; a marker SOURCED in from an upstream is recognised and applied as a deletion); `MaxConsumers` unlimited (one ephemeral consumer per broker); the **account recovery epoch** in `Metadata`, required to match this account's (unrelated keys accepted) — every broker-owned stream carries it, which is what makes the seven ONE recreation unit ([issue #70](https://github.com/nberlee/mqtt-nats-broker/issues/70)) | **`DenyDelete`** (the owner issues no MESSAGE delete — the tombstone plus `MaxMsgsPer: 1` store-time replacement carry correctness, and both that eviction and TTL expiry are store-internal reaping `DenyDelete` does not gate — and the CONSUMER deletes it does issue are `CONSUMER.DELETE` requests, which `DenyDelete` does not gate either); `DenyPurge`; **`Sources`** (supported cross-account retained topology); `ConsumerLimits.*` (a hostile limit already fails the consumer create at initialization, naming the consumer) |
| `$MQTT_qos2in` | hold/claim CAS at `<idHash>.<gen>.<PI>` (+ `.rel` sibling), exact-sequence deletes, confirmed exact-subject hold purge (discard + orphan sweep), bounded walk | `LimitsPolicy`; `DiscardOld`; `MaxMsgsPer: 1`; no global limits; no `MaxMsgSize` cap; `DenyDelete` fatal; **`DenyPurge` fatal** (blocks the confirmed exact-subject hold purge); no `Sources`; no `SubjectDeleteMarkerTTL`; the **account recovery epoch** in `Metadata`, required to match this account's (unrelated keys accepted) — every broker-owned stream carries it, which is what makes the seven ONE recreation unit ([issue #70](https://github.com/nberlee/mqtt-nats-broker/issues/70)) | `MaxConsumers`/`ConsumerLimits` (no consumers); `AllowMsgTTL`; `Duplicates` |
| `$MQTT_qos2assign` | create-only claim CAS, transition CAS, exact-sequence reap; no purge, no consumers | as `$MQTT_qos2in` but `DenyPurge` waived; the **account recovery epoch** in `Metadata`, required to match this account's (unrelated keys accepted) — every broker-owned stream carries it, which is what makes the seven ONE recreation unit ([issue #70](https://github.com/nberlee/mqtt-nats-broker/issues/70)) | `DenyPurge` (nothing purges by subject); `MaxConsumers`/`ConsumerLimits`; `AllowMsgTTL` |
| `$MQTT_out` | append-only stores (one a create-only CAS), per-session PUBREL + affine durables, interest-based drop, and **delete of an exact sequence** (a materialization attempt withdrawing a copy no claim of its incarnation can authorize); **no purge** | **`InterestPolicy`**; `MaxMsgsPer` unlimited; no global limits; no `MaxMsgSize` cap; no `Sources`; no `SubjectDeleteMarkerTTL`; `MaxConsumers` unlimited (two durables per session); **`ConsumerLimits.InactiveThreshold` fatal** (it would reap a disconnected session's affine consumer, and the PUBREL consumer an admitted QoS 2 obligation depends on, whose interest-retained records are its completion evidence; admission and PUBREL re-materialisation re-check the stream limit at runtime, and admission the consumer's effective threshold too); `ConsumerLimits.MaxAckPending` fatal when non-zero and below the effective cap; the **account recovery epoch** in `Metadata`, required to match this account's (unrelated keys accepted) — every broker-owned stream carries it, which is what makes the seven ONE recreation unit ([issue #70](https://github.com/nberlee/mqtt-nats-broker/issues/70)) | **`DenyDelete` fatal** (a disowned copy could not be withdrawn and would NAK-loop behind the fail-closed delivery gate for the session's life); `DenyPurge` (nothing purges by subject); `Discard` (inert); `AllowMsgTTL`; `Duplicates` (best-effort narrowing only) |

Three asymmetries in that table are deliberate, and each is pinned by an
acceptance test so an over-strict "fix" fails:

- **`DenyDelete` is fatal on `$MQTT_sess`/`$MQTT_willq` and waived on `$MQTT_rmsgs`** —
  the former have deletion as a record's only exit; on the latter the owner issues no
  explicit MESSAGE delete. That is not the same as "nothing
  is deleted": on `$MQTT_rmsgs` the `MaxMsgsPer: 1` store-time eviction IS the replacement
  semantics, and TTL reaping drops expired records — both store-internal, neither gated by
  `DenyDelete`. Nor is it the same as "this owner issues no delete API request": it issues
  `CONSUMER.DELETE` for its own retained observer, and correctness DEPENDS on that one (it
  is what gives a retried initialization a fresh `DeliverAll` position, and a reset its
  resume from W+1). `DenyDelete` gates message deletion only, so no stream setting can
  refuse it.
- **`ConsumerLimits.InactiveThreshold` is fatal on `$MQTT_out` but waived on
  `$MQTT_msgs`** — a plain subscription's consumer is verified (or recreated) on
  every resume (see "Plain QoS 1/2 consumer reconciliation on resume"), admission
  refuses a source or PUBREL consumer whose stream or effective configuration carries a
  limit ([issue #107](https://github.com/nberlee/mqtt-nats-broker/issues/107)
  7c-lc; the waiver is a startup waiver only), and the paths that cannot
  tolerate a stream-forced limit (a drain, from either of its two entry points, and
  shared/affine consumers) refuse it at **runtime**, which also covers a limit
  imposed after startup — a startup check could not (see
  `docs/CONFORMANCE.md`). **That runtime cover is not complete on the affine side**:
  the refusals are the contender's on-behalf materialization and the storage-conflict
  recovery, while the affine *owner's* normal create validates identity names and never
  reads the threshold back. [issue #98](https://github.com/nberlee/mqtt-nats-broker/issues/98).
- **`Sources` is waived on `$MQTT_rmsgs` only** — sourcing is additive, so it is
  fatal exactly where a foreign record could occupy a protocol CAS slot, and
  cross-account retained sourcing is a supported topology.

**One stream, three record families: what the merge preserves and what it costs.**
`$MQTT_sess` carries the session records, the in-flight and outbound records and the
shared-group records since 2026-11-09
([issue #133](https://github.com/nberlee/mqtt-nats-broker/issues/133)). Every subject
filter on it sits under exactly one family's prefix, every write is a per-subject CAS, and
nothing uses a stream-level expectation. What the shared stream costs is the price of
reading it as a whole, stated rather than claimed away:

- **One stream leader.** All metadata writes of an account go through one Raft group, so an
  election stalls the three families together and their aggregate write rate is one
  stream's.
- **The session-record walk** (`walkSessionRecords`). Its tail spans every write from the
  listing's watermark through all point reads and visitors, which run JetStream operations
  of their own, to the tail's completion. It has no captured upper bound and its blocks are
  not guaranteed warm; the multi-page fallback walks the whole, denser history.
- **The orphan sweep's in-flight walk.** Its budget is charged per returned record, so one
  filtered read can traverse unrelated session and shared blocks before it returns.
- **The shared-group retirement sweep** no longer walks by sequence: it lists the group
  records by subject and loads each one, and an incomplete listing defers the pass.

**Measured on 2026-11-09**, one machine, embedded JetStream, against the tree before the
merge (numbers drift; the mechanisms above are the claim):

- `TestMQTTMergedStreamLoad` (opt-in, `MQTTNB_MERGED_LOAD=1`) runs QoS 1 traffic, fresh-ID
  CONNECT churn, delayed Wills coming due and the sweep tick at once. Across two interleaved
  runs per tree, CONNECT latency p50 rose from about 93 ms to 117 ms, a sweep pass p50 from
  about 1.1 s to 1.3 s, and a Will's lateness past its due time from about 108 ms to 131 ms
  (maximum 220 ms, far inside a claimant lease: no deferral was observed). The stream moved
  1 to 6 sequences during one session-record walk before the merge and 39 to 217 after it.
- `make bench-jspaths`: standalone rows within noise; on R3 the publish rows cost 17 to
  23 % more wall time per operation and startup 28 % more, with the request census
  unchanged.
  `make bench-outbound`: R3 QoS 1 burst throughput 21 % lower, standalone unchanged. One run
  per tree.

### The seven streams are one recreation unit

**Every broker-owned `$MQTT_*` stream is recreated, reset, backed up and restored
as ONE unit. There is no supported procedure that recreates a proper subset**, and
startup enforces that rather than merely advising it ([issue #70](https://github.com/nberlee/mqtt-nats-broker/issues/70)).

The hazard the rule removes is not an empty stream, it is a stale reference that
matches new unrelated state. Records on each of the seven persist identities the
others issue — sequences, consumer durable names, subjects — so recreating one
strands every surviving reference to it: an assignment claim naming a `$MQTT_msgs`
sequence a recreated `$MQTT_msgs` has since reissued to a different message, a
persisted drain naming a durable on a stream that no longer holds it. Per-subject
CAS cannot help, because the semantic identity is what fails.

Two mechanisms enforce it, and they are deliberately different in kind.

**A COUNT rule, in an account-wide preflight that creates nothing.**
`mqttPreflightBrokerStreamBundle` runs before the provisioning loop, over the same
spec table the loop iterates, and takes a lookup-only interface so it cannot create
what it is deciding about. It must be a preflight rather than a check inside
`ensureBrokerStream`: that helper sees one stream and CREATES it when the lookup
says absent, so by the time any validator ran, the missing member would already be
provisioned. Each lookup's `(info, error)` PAIR is dispositioned together — present
(positive evidence outranks a contradictory error), absent (not-found), or
**undecided**, which fails startup rather than being read as absence. Folding
undecided into absence is the fail-open that matters: a transient lookup outage
would turn a seven-present account into a zero-present one and the loop would
silently reprovision the missing stream. Then, judged on ONE scan's vector:
**zero present admits** (initial creation, or a completed reset), **seven present
admits**, and **one through six is not admitted**.

**A partial vector is rescanned before it is refused.** The commonest way to observe
one is a peer's provisioning in flight: brokers that start together (every pod of a
clustered embedded deployment leaves its JetStream wait at the same moment) create the
bundle concurrently, and a scan overlapping a peer's ordered creation sees part of it.
So the preflight rescans, read-only, every 250 ms for up to 30 s
(`mqttBundleSettleBudget`), and the wait arbitrates nothing: each rescan is a fresh
scan judged on its own vector, presence is never accumulated across scans (a vector
whose union is complete but which no single scan saw complete is refused), a lookup
error on a rescan is undecided exactly as on the first, nothing is created while it
waits, and a seven-present rescan goes through the same validation as any start. No
rescan starts once the budget is spent; the budget bounds waiting on a partial bundle,
not admission, so a scan that by itself observed all seven admits whenever its last lookup
returns. A partial vector that persists for the whole budget **REFUSES**, naming what is present
and what is absent, and so does a scan that sees zero after a partial one, at once:
presence only grows under creation, so streams that vanished were deleted while the
broker started. Stopping the server ends the wait.

**An EPOCH stamp, per stream, checked by every validator.** `$MQTT_sess` mints a recovery
epoch into its own stream metadata at creation (the linearization point, so whichever
replica wins the create sets the authoritative value), and every broker adopts it from
`ensureBrokerStream`'s authoritative re-read. The other six are stamped with the adopted
value before their own create, and every validator compares it through
`validateBundleEpochStamp`. A malformed or empty *expected* epoch is itself a refusal,
never a wildcard.

The two catch different things and neither subsumes the other, and it is worth
being exact about what each one can and cannot see.

- **The count rule catches a member that is ABSENT when a broker starts**: a deletion
  nobody has replaced, or a first provisioning that stopped part-way. What it buys is that
  the broker does not silently recreate it.
- **The epoch catches a member that is PRESENT but from another incarnation** —
  a partial restore, or a replacement created without the account's stamp.

Neither catches an operator who deletes a member, recreates it by hand, AND
copies the surviving epoch onto the replacement: the count sees seven and the
epoch sees agreement. That is the forgery case, outside what this enforcement
claims (see "What the enforcement does not buy"), and doing it reinstates exactly
the stale-identity hazard the epoch exists to detect.

Every member also carries the persisted-format stamp beside the epoch, set by the same
create routes and judged before the epoch and the shape. It is a separate fact, not a third
recreation-unit mechanism: it says which encoding wrote a member, not which incarnation it
belongs to (see "The persisted format").

**What the preflight does NOT promise, because it is seven independent lookups
rather than an atomic snapshot.** Under create-only concurrency — every other actor
a broker running this same ordered provisioning — an admission cannot wrongfully
succeed: an all-absent observation may race a peer's creation but then adopts that
peer's epoch through create-or-lose, and an all-present observation is truthful
because presence is monotone when nothing deletes. Concurrent DELETION breaks the
second arm, and `docs/CONFORMANCE.md` records the interleaving; it requires
violating the all-brokers-stopped precondition the recovery procedure states. The
rescans lengthen the window in which such a deletion can be observed from one scan to
up to the settle budget; they do not change what it takes to reach it.

**The recovery, for every nonconforming state and for a CONFIRMED partial one:** stop
ALL brokers for the account, delete all seven streams, and restart, which provisions a
fresh bundle under a fresh epoch. Recovery is therefore a complete account-level state
reset with **no partial recovery**. A partial refusal does not by itself confirm the
state: a peer slower than the budget refuses the same way, so its message puts that
first (check the other brokers, restart this one) and prescribes the reset only for a
bundle still incomplete with every broker stopped, stating that it discards every
session, retained message and in-flight QoS state. An operator
running a supported administrative variation — a `Sources` topology on
`$MQTT_rmsgs` — reapplies it as part of the reset; nothing here reconstructs it.

**The streams the bundle no longer defines are refused, not adopted.** `$MQTT_inflight`
and `$MQTT_shared` were streams of their own until 2026-11-09; their subject spaces are
on `$MQTT_sess`, which lets the reclamation of
[issue #133](https://github.com/nberlee/mqtt-nats-broker/issues/133) fence those records
in the same atomic batch. `$MQTT_teardown` held the per-client generation-retirement
fence that the authority's lifecycle section replaces (see "Lifecycles and
generations"). An account still holding any of the three is an unsupported persisted
shape, so a lookup-only preflight beside the retired-origin check
(`mqttRefuseRetiredMetadataStreams`) refuses startup before anything is created, naming
them, and the recovery is the same reset with them deleted too. Without it the old layout
would still be refused, but only by the session stream's subject-set validator or by the
server's subject-overlap check on create, neither of which names the stream to delete.

nats-server's own MQTT listener keeps its state in `$MQTT_sess`, `$MQTT_msgs`,
`$MQTT_rmsgs`, `$MQTT_qos2in` and `$MQTT_out`: five of the seven names, in the same
account. An account that listener has served therefore holds five members, none carrying
this broker's persisted-format stamp, and the preflight refuses them by that stamp before
the count rule judges the vector (see "The persisted format"); the migration procedure
deletes them before the broker starts (`docs/MIGRATION.md`, witnessed by
`TestEmbeddedListenerCutover`).

Four other streams, `$MQTT_origin`, `$MQTT_inflight`, `$MQTT_shared` and `$MQTT_teardown`,
are not members:
they are retired state, refused by lookup-only preflights with delete guidance, for the
same reason the bundle preflight is a preflight at all.

Resetting the bundle costs things that are not recoverable, and they are worth
stating separately because an operator may reach for the reset casually: every client's
authority, with its acceptance and its delayed-Will anchors, **lives on `$MQTT_sess`**, so
a reset discards every client's acceptance history, and the accepted messages, retained
messages and pending delayed Wills go with the streams that hold them.

**It does not, however, make a pending delayed Will FIRE**: the reset takes `$MQTT_willq`
as well, so the Will is discarded along with the anchor that would have suppressed it.
`$MQTT_sess` lost while `$MQTT_willq` survives (a partial operation, which is refused, and
which an administrative deletion or a partial restore can still produce) does not make one
fire either: with neither the authority nor the registry its anchor reads unreadable, and
every claim pass defers a Will not yet decided (one whose publish decision a claimant
already persisted is published by its recovery without reading the anchor again).

**What the enforcement does not buy.** The hazard becomes unreachable through a
SUPPORTED operation, not eliminated: every stale-identity path still exists in the
code. Startup validation and the preflight are both snapshots, so a live operator
deleting a stream behind initialized managers still reaches those paths, and the
all-brokers-stopped precondition stays load-bearing. Accepted-data loss when
resetting a bundle holding accepted data is unchanged. Completeness is demonstrable
at this HEAD and GUARDED rather than proven: the seven-entry provisioning table is
hand-maintained, and what guards it is that the preflight derives its names from
that table, that `TestBrokerStreamSpecTable` pins the table, and that
`TestStreamValidatorFieldCoverage` requires every validator to reject a foreign
stamp — a validator that forgot the check fails that bijection.

### Backing up and restoring the bundle

The operator procedures are in `docs/OPERATIONS.md` ("Backup and restore", "Upgrades and
rollbacks"); this is why they have the shape they do. No broker code takes part: a backup
is JetStream's own stream snapshot (natscli's `nats backup`, over
`$JS.API.STREAM.SNAPSHOT` and `$JS.API.STREAM.RESTORE`) or a copy of the servers' stores,
and what the broker contributes is the start-time refusal of a proper subset or a mixed
epoch above.

**What stopping every broker buys, and what it does not.** Only a broker writes a record
that names another stream's state, so with every broker stopped the seven are captured
without a cross-stream writer, and members snapshotted one after another hold the
broker-written records exactly as the last broker left them. The streams are not frozen:
nats-server keeps expiring messages, keeps its consumers' timers, and on a `$MQTT_rmsgs`
with `Sources` keeps ingesting. Each of those changes one stream on its own, so the set a
backup captures is the state an outage of every broker leaves, observed per member at
its own instant, which a start already recovers from: a delivery whose source expired
between two members' snapshots is the possibly transmitted PUBLISH over a gone source
whose identifier recovery keeps reserved until the client acknowledges it (see
"Outbound in-flight registers"), and nats-server drops at restore an archived
message whose TTL has elapsed meanwhile. A broker still running during the capture is
undetectable afterwards; that precondition is the operator's.

**Consumers are part of the backup.** `$MQTT_msgs` and `$MQTT_out` are InterestPolicy
streams whose durables carry retention and delivery state, and a delivery the broker
rebuilds on resume from its register is redelivered by its consumer, at most one AckWait
after the start, since a rebuilt entry has no acknowledgement subject to NAK (see
`resendPendingRedelivery`). A restored durable is adopted by name, keeping its persisted
`DeliverSubject` and configuration, the zero inactivity threshold a depended-on consumer
needs included. A restored per-run ephemeral (the retained index's observer, the
session-record watch) is what a crashed run leaves: a new run creates its own under new
names and never adopts it, and its inactivity threshold reaps it (see "Per-run ephemeral
consumer identity").

**A network snapshot on a clustered JetStream loses the acknowledgements above the
floor.** nats-server 2.15.2 snapshots a consumer on a clustered server from consumer
info, which has no sparse pending state, and writes one with acknowledgements pending at
its ACK FLOOR; the selector is the server being clustered, not the stream's replica count.
After a restore every stored delivery above the floor is offered again. An acknowledged
QoS 1 delivery there is sent again (permitted at QoS 1; `docs/CONFORMANCE.md` states it).
A completed QoS 2 delivery there is NOT: its slot stays `pubrel_terminal` while its source
may still be re-offered — stored and above the floor — because the PUBCOMP finalizer
retains the slot for a Live or Unknown source before any deletion (`pubrel_action.go`,
`mqttTerminalRetainedReoffer`), the only deletion of a `pubrel_terminal` slot is behind
that check, and recovery installs the matching retirement before source interest opens.
The re-offer is withheld by the retired-source check in the delivery path. A copy of the
stores keeps the consumer state as stored and offers neither again.

**A restore is complete only when all seven reported success.** nats-server creates the
stream before reading the archive and activates what it restored even when the restore
fails part-way, so a failed member can stand configured, epoch-stamped and
format-stamped with records missing, and the start-time checks admit it. The procedure
therefore restarts the whole restore on any failure, whatever is present.

**A network snapshot of a `$MQTT_rmsgs` with `Sources` is not a coherent capture of the
retained set.** The snapshot bounds itself by the last sequence when it starts and walks
the live store, so a sourced replacement arriving meanwhile can evict the old per-topic
record while the replacement lies past the bound; and the archive does not carry the
store's sourcing checkpoint, so after a restore nats-server reconstructs the sourcing
position from the restored messages. A copy of a stopped store carries both. Stated as a
residual, with no broker mechanism.

**Across a format version or an embedded nats-server version, offline.** A format change
is the refusal in "The persisted format", with the reset or a restore of a previous
release's backup as the way across and back; an embedded nats-server change moves every
pod together, because a mixed-version JetStream cluster is unsupported, and keeps the
store. Two releases of one format serving one account is the coexistence contract in
"The broker-to-broker protocol"; one build cannot test it.

### What a persisted record references that another stream issues

Which durable identities cross a stream boundary is enumerated in
[issue #134](https://github.com/nberlee/mqtt-nats-broker/issues/134). A new FIELD of a
persisted artifact fails by name, over a type universe derived by a recursive walk from
the persisted roots. The INTERPRETATION-SITE half is a drift guard rather than a closure
proof: its root set is hand-maintained and it keys a site by unqualified function name, so
a new branch inside an already-named function, a new wrapper around the transport
primitives, or a same-named method on another receiver can still pass. That is why the
census could not discharge
[issue #70](https://github.com/nberlee/mqtt-nats-broker/issues/70)'s completeness
deferral, and why [issue #70](https://github.com/nberlee/mqtt-nats-broker/issues/70) was
closed at stream granularity, where completeness is demonstrable, instead. Its read sites
are found by the names of the five `mqttJSA` message-GET methods, so that enumeration is
only as complete as those five are the whole of the route: `jsa_msgget_transport_test.go`
confines the `mqttJSAMsgLoad` request kind, the message-GET request type and its subject
template to them and to the one decode arm, refuses a second decoder of the reply type,
and refuses a direct-get route.

Two facts from that census belong here, because they bear directly on the table above.

**No validator asserts a single-stream recovery procedure.** Records on the
broker-owned streams persist identities other streams issue (sequences, consumer durable
names, subjects), so recreating one of them strands every surviving reference to it.
[issue #70](https://github.com/nberlee/mqtt-nats-broker/issues/70) closed that hazard by
**WITHDRAWING the single-stream procedure rather than by generalising the coupling**: all
seven broker-owned streams are one recreation unit, enforced as described above, and every
validator's recovery text names the bundle. The enumerable thing is the STREAMS, one
provisioning table with one loop over it, not the identities. The population is enumerated
rather than sampled.

**Scope over that population is anchored to the broker's INTERPRETATION SURFACE**, not to
a list of JetStream transitions. A transition is in scope if and only if it can change the
outcome of an enumerated interpretation site, each derived from the source.
Delivery, timer-driven redelivery, pause, expiry and snapshot restoration therefore enter
through the reads and callbacks that observe them, rather than as classes of their own,
and a new row is required only for a new site, observable, outcome partition or authority.
That is what makes the enumeration bounded at all: "every durable-state transition" is
not, because it enumerates the server's implementation. It is a better-founded scope rule,
**not a proof of closure** — see the three drift classes above.

Startup validation is a **snapshot**: a stream config mutated after
initialization is not re-checked until the next process start or manager
recreation. The runtime guards above and JetStream's own consumer-create
rejection (for `MaxAckPending`) are the only live enforcement; the residual is
recorded in `docs/CONFORMANCE.md`.


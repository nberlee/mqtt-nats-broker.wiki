### Broker-owned stream prerequisites: startup refusal, a snapshot, and dropped fallbacks

Every broker-owned `$MQTT_*` stream is validated at account-manager initialization
against the list its own protocol derives (see "Stream prerequisites" in
`docs/ARCHITECTURE.md`). The startup-refusal surface covers **all seven** — the
provisioning table's closed set, which its own test asserts. Separately, and not as an
eighth member, the retired `$MQTT_origin` is refused by a **lookup-only** preflight run
before the provisioning loop, because a table entry with an always-failing validator would
provision the very stream it refuses; `$MQTT_inflight` and `$MQTT_shared`, whose subject
spaces moved onto `$MQTT_sess` on 2026-11-09, and `$MQTT_teardown`, whose per-client fence
the authority's lifecycle section replaced
([issue #133](https://github.com/nberlee/mqtt-nats-broker/issues/133)), are refused by a
second one of the same kind, naming them. The consequences are the ones the `$MQTT_qos2in`
precedent established:

- **A nonconforming stream fails broker startup**, with an error naming the
  stream, the offending setting, and the recovery. Nothing is repaired or
  updated in place.
- **A stream mutated after initialization splits the account's brokers.**
  Nonconformance that is already present when a broker starts is refused by every
  initialization alike, so no broker serves the account. A config mutated *after* a
  manager initialized is the case that splits: that manager is returned to later
  connections on its original validation decision and keeps serving, while any
  initialization afterwards — another broker, or the same one restarted — refuses,
  surfacing as CONNECT failures on the refusing broker only. The recovery for both is
  **stop-all**: stop every broker for the account, delete **all seven** broker-owned
  streams, then restart, which provisions a fresh bundle. The errors offer no in-place
  fix and no partial procedure, because there is none: the seven are one recreation unit
  ([issue #70](https://github.com/nberlee/mqtt-nats-broker/issues/70)).

  **What the enforcement catches, and what it does not.** Two mechanisms, neither
  subsuming the other. A COUNT rule in a lookup-only preflight refuses an account holding
  one to six of the seven — a member ABSENT when a broker starts, which is what a
  deletion nobody replaced or an interrupted first start leaves — and its value is that
  the broker no longer silently recreates it. A per-stream EPOCH stamp, minted by
  `$MQTT_sess` and compared by every validator, refuses a complete bundle assembled from
  different incarnations — a partial restore, or a replacement created without the
  account's stamp. **Neither catches an operator who deletes a member, recreates it by
  hand and copies the surviving epoch onto the replacement**: the count sees seven and the
  epoch sees agreement. That is forgery, outside what this enforcement claims.

  Residuals of that enforcement, stated rather than implied:

  - **A reset discards every client's authority**, with its acceptance history and its
    Will anchors, since they live on `$MQTT_sess`. It does NOT make a pending delayed Will
    fire: the reset takes `$MQTT_willq` too, so the Wills those anchors would have
    suppressed are discarded along with the evidence. Losing `$MQTT_sess` while KEEPING
    `$MQTT_willq` (a partial operation the enforcement refuses, and which an administrative
    deletion or partial restore can still produce) does not make one fire either: with
    neither the authority nor the registry the anchor reads unreadable, and every claim
    pass defers a Will not yet decided (one whose publish decision was already persisted
    is published by its recovery).
  - **Restore skew within ONE incarnation is undetectable.** A common epoch proves the
    seven belong to the same bundle; it does not prove seven independently restored
    snapshots came from one coherent instant. Two backups taken minutes apart carry the
    same epoch and are admitted while being mutually inconsistent.
  - **The preflight is seven independent lookups, not an atomic snapshot.** Under
    create-only concurrency an admission cannot wrongfully succeed. **"Create-only
    concurrency" here means concurrent stream PROVISIONING with nothing deleting** —
    `mqttPreflightBrokerStreamBundle` reads `STREAM.INFO` and `ensureBrokerStream`
    create-or-loses on `STREAM.CREATE` — and it is NOT the per-subject message
    CAS. [issue #112](https://github.com/nberlee/mqtt-nats-broker/issues/112)
    faults the zero-expectation MESSAGE admission and does not reach either operation, so
    it leaves this claim standing. Concurrent DELETION
    can defeat it: an operator deleting streams behind the scan, leaving `$MQTT_sess`
    for last, can be observed as seven-present, after which the broker adopts the
    surviving epoch and recreates the other six EMPTY under it — a mixed old/new
    bundle, admitted. This requires violating the all-brokers-stopped precondition the
    procedure states, and it is why that precondition is load-bearing rather than
    advisory.
  - **A concurrent first start refuses only when a peer outlasts the settle budget.**
    A broker whose preflight overlaps a peer's provisioning observes a partial bundle and
    rescans, read-only, for up to 30 s; it admits on a later scan that by itself sees all
    seven. A peer slower than that budget still leaves it refusing, and `Server.Start`
    treats a failed initialization as fatal and offers no retry, so recovery is then a
    **restart** and depends on the supervisor. It applies after every whole-bundle reset,
    not only at first install. If the broker that admitted zero dies after creating one
    to six streams, every peer refuses after its budget and the documented reset is
    required. Concurrent DELETION during the rescans is observable over the whole budget
    instead of one scan; it still requires violating the all-brokers-stopped
    precondition.
  - **A concurrent first start against a replicated cluster can fail a stream lookup.**
    Observed once in four runs of three brokers starting together over TCP against a
    three-node R3 cluster: one broker failed startup with `lookup stream "$MQTT_sess":
    timeout after 5s`; five single-node runs were clean. Unresolved and pre-existing (it
    is not the partial-bundle refusal above and the rescans do not address it), recovery
    is a restart, and no upstream cause is established. The reproducer is a throwaway
    probe recorded with the embedded-NATS item's run record.
  - **The reset recreates streams with broker defaults.** A supported administrative
    variation such as a `Sources` topology on `$MQTT_rmsgs` is not reconstructed and is
    the operator's to reapply.

  `$MQTT_origin` is no longer defined by this broker: an account still holding it is
  REFUSED at startup with delete guidance rather than validated. This is not a rolling
  upgrade. A *conforming* deployment restarts exactly as before — default broker-created
  streams are conforming, and so are supported administrative variations such as a source
  on `$MQTT_rmsgs`.
- **Startup validation is a snapshot.** A stream config mutated *after* initialization is
  not re-checked until the next process start or manager recreation. Runtime guards exist
  exactly where the code already has them: the drain refusal (both entry points) and the
  shared-subscription guard for a stream-forced `ConsumerLimits.InactiveThreshold` on
  `$MQTT_msgs`, and JetStream's own consumer-create rejection for a `MaxAckPending` limit
  below the broker's cap. That list is where the guards are, not where they would all be
  needed: the affine owner's normal create on `$MQTT_out` has none, so a
  post-initialization stream limit is substituted into a durable that requested zero and
  the owner never reads it back. The equivalent refusal exists only in
  `recoverQ2AffineStorageConflict`, which is entered after a create has already failed.
  That is [issue #98](https://github.com/nberlee/mqtt-nats-broker/issues/98), and it is
  affine-only.
  The persisted-format stamp is judged the same way: a stamp edited after a manager
  initialized is seen at the next initialization, and only there (see "The persisted
  format" in `docs/ARCHITECTURE.md`).

- **A server-side consumer cap is invisible to this validation.** Four of the
  validators require their stream to leave `MaxConsumers` unlimited, because each of
  those streams accumulates consumers the broker cannot bound;
  [issue #97](https://github.com/nberlee/mqtt-nats-broker/issues/97)'s dossier holds
  the canonical stream-by-stream inventory. From the nats-server v2.15.0 line that is
  exactly the shape that arms a server-wide `default_max_consumers`, whose own default is
  **1000 per stream**: both create paths apply it whenever the stream's and the account
  tier's `MaxConsumers` are both `<= 0`, and upstream treats `-1` as "not set" so neither
  can opt out of it. The option is carried on neither `STREAM.INFO` nor `$JS.API.INFO`, so
  startup validation cannot see it and does not claim to. The cap is charged on **new
  consumer admission only** — an adopt of an existing name is exempt — so steady state and
  a resume whose durables are all intact are unaffected. What fails is a create of a
  consumer that is not there yet on a stream already at 1000: a SUBSCRIBE refused with
  `JSMaximumConsumersLimitErr` (10026) on `$MQTT_msgs`, and on `$MQTT_out` a new QoS 2
  SUBSCRIBE, a restoration that must create a missing durable for a saved filter, or an
  accepted-but-stalled recovery after CONNACK.
  [issue #97](https://github.com/nberlee/mqtt-nats-broker/issues/97)'s dossier
  holds the full symptom
  list; every case has every stream setting conforming and nothing in the stream shape to
  explain it. Every JetStream peer must be configured
  `jetstream { limits { default_max_consumers: -1 } }`, or the account tier must carry an
  explicit positive `max_consumers` above the deployment's working set — a deployment
  prerequisite beside the cluster-wide version floor, and unenforced. It is stated
  unconditionally because the floor (2.15.2) is above 2.15.0: every supported peer has the
  option.
  Tracked as [issue #97](https://github.com/nberlee/mqtt-nats-broker/issues/97),
  whose decision (2026-10-12) is to keep this a deployment
  prerequisite: the policy choice is closed, the limitation is not, and the broker still
  cannot validate the server setting through its own API access.

- **The NATS dependency floor is checked on two servers, once.** At startup the broker
  refuses a dialed server below the floor or with header support disabled, and a
  JetStream API level below the floor on the server that answers its `$JS.API.INFO`
  probe, which in a cluster is the meta leader (see "Compatibility boundary" in
  `docs/ARCHITECTURE.md`). Any other peer below the floor is not detected: the broker
  cannot enumerate peers without the system account. Neither is a later reconnect of the
  service connection to another server, a meta-leader change, or a peer downgraded while
  the broker runs; nor the server a client's auth-passthrough connection lands on. A
  2.15.0 or 2.15.1 meta leader passes, because it reports the same API level as 2.15.2.
  What such a peer does to the broker is whatever it lacks, surfacing as the request
  that needed it failing. The version on every peer stays a deployment prerequisite.

- **A v2.15.3 peer can report a committed consumer not found while it recovers it.** It
  is above the floor and passes every check, but while it holds a consumer's assignment
  before the consumer's Raft node exists it answers consumer info "not found" after
  500 ms, and that answer wins when the consumer's leader answers slower
  (CONSUMERINFO-NONODE-NOTFOUND, `docs/known-upstream-issues.md`). The broker takes it as
  absence and, on the client's next reconnect, replaces that client's durable, so the
  messages the old durable still owed are skipped. v2.15.2 does not do this; the pin and
  the floor stay there until a release carries
  [nats-server#8894](https://github.com/nats-io/nats-server/pull/8894). Run v2.15.2 on
  every peer meanwhile.

- **This project's own external conformance environments meet both prerequisites,
  and assert them.** All three launches — the two CI conformance jobs
  (`.github/workflows/ci.yml`) and `test/conformance/docker-compose.yml` — run
  `synadia/nats-server:2.15.2-scratch` *by digest*, at the floor, with
  `default_max_consumers: -1`. The digest rather than a tag is deliberate and stays: a
  floating tag moves the backing server with no repository change and no paired
  configuration edit, which is how two environments come to disagree about the server they
  ran.

  **The image is the upstream publisher's, not the Docker Official Image.**
  `synadia/nats-server` on Docker Hub is where nats-io/nats-docker publishes each release;
  its image configuration (entrypoint `/nats-server`, ports 4222/6222/8222) matches the
  official image's, and `run.sh` reads the version from `/varz`, never from the image tag.

  **The three do not share one configuration file.** The Paho job and the Compose
  environment mount `test/conformance/nats.conf` and read the limit from it. The Rust
  conformance job runs with its own `test/conformance/nats-plain.conf` — unauthenticated,
  because that job's broker runs without auth passthrough and the Paho environment's ACLs
  would break it.

  **An absent limit is indistinguishable from an armed cap, so the check is on the
  effective value, not on the version.** `test/conformance/run.sh` reads `/varz` before
  any suite runs and fails unless the server is at or above the floor **and** reports
  `default_max_consumers: -1`; an unreachable or unresponsive monitoring endpoint is also
  a failure, within a bounded window, because a skipped check reports green from a capped
  server and a hanging one never reports at all. Measured against the 2.15.0 GA binary
  and again against the 2.15.1 image: `-js` with no config file reports `1000`, a config
  with no `limits` block reports `1000`, and only the explicit `-1` reports `-1`. There is
  no opt-out.

  The check **decodes** `/varz` rather than pattern-matching it, and that is a correctness
  requirement rather than a style choice: a text match can accept `-1.5` as `-1`, a
  duplicate key whose second value is malformed, or a duplicate key written with a `\u`
  escape that does not match the literal text but decodes to the same name. Decoding
  rejects a truncated or ambiguous document outright and reads both fields at their exact
  paths. It costs a `python3` dependency, which is why the Rust conformance job sets
  Python up even though it runs no Python suite. The floor also requires a bare `X.Y.Z`:
  prereleases are refused, because `sort -V` orders `2.15.0-RC.1` *above* `2.15.0` and a
  range test alone would admit precisely the population a GA floor excludes.

Two pre-release fallbacks were **removed** rather than validated around, under
the compatibility boundary (no released contract exists for either):

- **The `AllowMsgTTL` degraded mode is gone.** Per-message TTL support on
  `$MQTT_msgs` and `$MQTT_rmsgs` is a startup prerequisite on every broker
  (MQTT 5.0 Message Expiry of stored and retained messages; every broker
  accepts MQTT 5.0); a stream that refuses it fails initialization instead of
  silently not reaping expired messages. Within this build no sequence of
  normal operation can pair a TTL-less stream with persisted expiring MQTT 5
  state (the broker creates its streams TTL-enabled and fails closed on a
  TTL-less one before it can accept a single CONNECT), but administrative
  stream recreation under live state or a post-start config/stream mutation
  can — a persisted expiring v5 Will then
  stalls with logged store rejections and lease retries (never silently lost)
  until the stream is fixed. Fixing it means the whole-bundle reset per the
  compatibility boundary — all seven broker-owned streams are one recreation unit, so
  recreating the offending stream alone is refused. The support floor is nats-server
  2.15.2, which always understands `AllowMsgTTL`, as did every release back to 2.14.5.
- **The two inherited upstream migrations are gone.** Pre-2.10 nats-server
  per-client `$MQTT_sess_<hash>` session streams and pre-2.10.10 single-subject
  retained messages are no longer transferred at startup — and they are no
  longer *detected* either: this broker never wrote those formats (only
  nats-server 2.9-era upstream MQTT did), so a store containing them starts
  with a fresh, empty `$MQTT_sess` as the authority, the legacy streams are
  ignored where they stand, and the orphan reconciliation sweeps — which
  reconcile against that authority — may remove consumers that referenced the
  ignored state. Pointing this build at such a store without recreating it
  first is unsupported; recreate the development store per the compatibility
  boundary. The retained-messages setup no longer rewrites `Subjects` or
  `MaxMsgsPer` in place either — `$MQTT_rmsgs` is create-then-validate like
  every other broker-owned stream.


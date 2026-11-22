## Embedded NATS

`-nats-embedded-config <file>` (`MQTTNB_NATS_EMBEDDED_CONFIG`) runs a nats-server inside
the broker process from a native nats-server configuration file, instead of connecting to
`-nats` URLs (an explicit `-nats` alongside it is refused). It serves the deployments
that should not run NATS separately: a single broker with its own JetStream, or broker
pods that each carry a peer of one JetStream cluster. The server is
`nats-server/v2` at the pinned version, already linked into the binary.

**Reached in-process.** The service connection and every auth-passthrough per-client
connection dial the server through `Server.InProcessConn` (nats.go's `InProcessServer`
option), a `net.Pipe`, never through its client listener. The listener is the
operator's (the default configuration binds it to loopback) and the broker does not
need it. The transport carries whatever credentials nats.go sends, and what the broker
sends is unchanged: `-nats-user/-nats-pass` or `-nats-creds` for the service connection,
the MQTT credentials (or `-default-user/-default-pass`) for per-client ones. An
in-process connection presents no TLS certificate and no source address, so an identity
that requires a client certificate, a source CIDR or a proxy cannot authenticate the
broker's own connections; the configuration's client `tls {}` covers external TCP
clients only.

**The configuration is the operator's, and the broker enforces what it needs on the
parsed options** (`enforceEmbeddedOptions`, `cmd/mqtt-nats-broker/embedded.go`), once,
before the server is created. It writes two values: `NoSigs`, always (nats-server's own
handler answers SIGTERM by shutting the server down and exiting the process, which would
skip the MQTT drain, and reloads the file on SIGHUP around this enforcement), and an
unset `default_max_consumers`, set to -1
([issue #97](https://github.com/nberlee/mqtt-nats-broker/issues/97); absence and
an explicit 0 parse to the
same value). It refuses, naming the setting and never a value: JetStream disabled; no
`store_dir` (the default is a temporary directory, unwritable under a read-only root
and lost with the pod); any other `default_max_consumers`; a `-js-domain` the server
does not serve (an unserved domain has no responder, which a client cannot tell from
JetStream not being up); nats-server's own MQTT or WebSocket listener, leaf nodes and
gateways, judged on effect (an empty block parses like an absent one and enables
nothing); `log_file`, `syslog`, `remote_syslog`, `pid_file` and `ports_file_dir` (the
server logs through the broker's JSON logger, component `nats-server`, and the root
filesystem may be read-only); a cluster route listener without route authentication
(cluster authorization, or a TLS-verified route map) or with an empty route password,
since anyone who reaches an unauthenticated route port joins the cluster and reads and
injects account traffic past every client ACL; and a password user with an empty
password (an environment reference set to `""`). There is no SIGHUP reload: a
configuration change takes a restart.

**Startup order.** The health endpoint is bound first, after configuration, TLS and MQTT
option validation, so `/healthz` answers while nats-server recovers its store (which it
does inside `Start`, before it accepts connections) and through every wait below; no
liveness or startup probe can restart a pod for recovering
([issue #177](https://github.com/nberlee/mqtt-nats-broker/issues/177)). A deployment
written by hand needs no startupProbe for recovery, and none should be relied on to bound
it. The server starts after the broker's own configuration is validated
and before anything dials it, and the broker waits for it to accept connections. Then
`backend.Connect` waits for JetStream, because in a clustered cold start each pod is
part of the quorum it waits for: failing on the first probe would turn every cold start
into a crash loop that tears down the local peer with it. Only "not answering yet" is
waited on: no responders (reported by nats.go as "not enabled", which in embedded mode
can mean nothing else once enforcement has refused a server without JetStream or with
another domain), API error 10008 (no meta leader), and a probe timeout unless the
connection recorded a permission violation (nats.go records a refused publish or reply
subscription there; it identifies this probe's violation because the probe runs on a
fresh, private connection). Everything else, including JetStream disabled for the
account, fails startup at once. The NATS dependency floor's refusals (see "Compatibility
boundary") are outside the wait too: the in-process server's version and header support
are judged before the first probe, and the API level on the first successful answer, after
the wait has returned. The wait logs every 10 s, has no overall timeout and no
probe bounds it, and ends on a signal. External mode keeps the single probe. The MQTT
initialization that follows retries the same way within its own run (see "Startup
retries"): an exit here would shut the local peer down and restart the recovery it waits
for.

**Shutdown order.** The MQTT drain runs first, unchanged; then `backend.Close` drains
and flushes the service connection ("NATS service connection closed"); only then is the
server shut down (`Shutdown`, which steps down any raft leaderships it holds and stops
the file store in order) and waited for. The defers in `run` are what order it, and a
startup error after the server started returns through the same path. A crash runs
none of it: what an R1 store had not yet synced is at risk (the file store syncs on a
configured cadence, 2 minutes by default, which is not a durability deadline under
stalled I/O), and R3 assets survive on the other peers.

**Clustered.** No broker code beyond the above: the operator's configuration carries
`server_name` (stable across restarts; the example takes it from
`$MQTTNB_EMBEDDED_SERVER_NAME`), a `cluster {}` block with authenticated routes, and the
store; the brokers run `-stream-replicas 3`. In the example the route credentials are
`$MQTTNB_EMBEDDED_ROUTE_USER/PASS` and the whole route list, credentials in each URL
(the outbound side presents only what its URL carries), is `$MQTTNB_EMBEDDED_ROUTES`;
on an untrusted network a cluster `tls {}` block with verify, and a NetworkPolicy
limiting 6222 to the broker pods, belong beside them. `embedded/nats-cluster.conf` is
the example the cluster smoke test runs. On Kubernetes this needs a StatefulSet with
`podManagementPolicy: Parallel`, a headless Service with
`publishNotReadyAddresses: true` (route names must resolve before any pod is ready),
a volume per pod (`fsGroup: 65532` for a PVC, storage-driver dependent), a
PodDisruptionBudget allowing one disruption (two peers lost at once lose quorum for R3
assets), and memory for recovery (see "The Helm chart" for what was observed). No probe
needs to cover the JetStream wait or recovery, since `/healthz` answers from the start.
Brokers that leave the wait together
create the stream bundle concurrently, which the bundle preflight's rescans absorb (see
"The seven streams are one recreation unit").

**The default configuration** (`embedded/nats.conf`, baked into the embedded image):
loopback client listener, JetStream in `/data`, one account with JetStream and two
users whose credentials are the broker's own variables: the service user
(`MQTTNB_NATS_USER/PASS`) and the default user anonymous MQTT clients connect as
(`MQTTNB_DEFAULT_USER/PASS`), denied publish and subscribe on `$MQTT.>`, `$JS.>`,
`$KV.>` and `$O.>` (see "What a deployment must allow"). An unset
variable fails the configuration parse, an empty password the enforcement. This is an
anonymous MQTT default with the broker's internals protected, not authenticated-only
MQTT; the service credentials must stay private (an MQTT client presenting them acts
with the service user's rights), and they come from the environment, so `-nats-user`
on the command line does not rewrite the baked users.

**Upstream residual.** A connect the server refuses over an in-process connection (a
wrong password, an account connection limit) is not refused promptly: nats.go's
handshake write deadline is replaced by its 1-minute `FlusherTimeout` and nats-server
writes its `-ERR` on the unbuffered pipe, so both sides block until nats-server's write
deadline (10 s by default) closes it, and the client reports `io: read/write on closed
pipe` instead of the server's error. So a wrong MQTT credential in embedded mode is
answered, about 10 s late, with the server-unavailable CONNACK (0x03 / 0x88) rather than
the bad-credential one: the broker reports what the dependency told it. Recorded in `docs/known-upstream-issues.md`
(INPROCESS-REFUSAL) and stated in `docs/CONFORMANCE.md`; the broker does not work around
it.


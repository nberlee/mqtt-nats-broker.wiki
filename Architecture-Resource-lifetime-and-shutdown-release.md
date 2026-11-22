## Resource lifetime and shutdown release

Every resource the broker creates has an owner and an exit on each path that ends it;
[issue #138](https://github.com/nberlee/mqtt-nats-broker/issues/138) is the
census, row by row, and the resource soak
(`make resource-soak`) is its dynamic check. The mechanisms below are the ones the census
added or corrected.

**The accept loop ends only at shutdown.** An `Accept` error while the server runs (file
descriptor exhaustion is the usual one: temporary, not a timeout) is logged and retried after
a backoff that doubles from 10 ms to 1 s and resets on the next accepted connection, as
upstream's `acceptError` does. Returning on it would leave the listener open with nobody
accepting: the kernel keeps completing handshakes into the backlog and the readiness probe
stays green. Shutdown closes the listener after marking the server not running, and the
backoff wait also selects on `quitCh`, so the loop ends promptly from either place.

**No subscription outlives its connection.** `closeConnection` sets `closed` and then, under
`c.mu`, sweeps `c.subs` once. `processSub` installs under the same `c.mu` and checks
`closed` there: a subscription created after the sweep is unsubscribed by the caller that
created it instead of being installed where nothing would ever remove it. That matters most
for the `$MQTT.` deliver subjects, which ride the shared service connection.

**A stopped server serves nothing.** Shutdown never removes a persistent session from the
account maps, so a session object stays resident after `quitCh` closes. `resident()` (and
`servesGeneration`, built on it) therefore reports false once `quitCh` is closed; the retained
background loops that end on residency end with the server instead of retrying a request
nothing will answer, in any process that outlives it. The abandonment arm of the retained
continuation worker, which consulted no predicate, ends when the server has stopped and on
nothing else: a clean disconnect or an expiry takes the object out of the maps and can put
the same object back (a drain timeout, a refused discard), so a residency exit there would
drop a live abandonment's retry with no generation or authority having changed.
`admitBackgroundAuthority` refuses on a closed `quitCh` whether or not foreground work is
announced. After Phase 4 every request fails anyway, so no durable outcome depends on these
loops; the next start's recovery owns what they held.

**A pending binding's bucket exists only while it holds an entry.** The reverse index
from a source delivery (durable, stream sequence) to its packet identifier is
`mqttConsumerPending` (`qos_consumer_pending.go`). Every consumer create mints a fresh durable
name, so an emptied bucket left in place is never reused; the type creates a bucket on its
first entry, drops it with its last, and hands out values or copies, never a bucket, so no
caller can hold one and empty it behind the type's back. Production code reaches `cpending`
only through these methods (an AST guard pins it), and the inflight census counts the type's
removals as `delete:cpending` sinks.

**Shutdown hands the service connection back (Phase 5).** The phases are: Phase 1 drains
clients while JetStream answers; Phase 2 closes Will dispatch; Phase 3 waits for publisher
workers; Phase 3b closes the PUBLISH send barrier, makes the last attempts at owed drains,
actions, intents, disposals, terminals and retained cleanups, and joins the closure-certificate
writes; Phase 4 closes `quitCh` and
waits for the background goroutines. Phase 5 then unsubscribes every subscription the account
managers' internal clients hold on the service connection (JSA replies, retained observer,
session-record watch) and restores the disconnect and reconnect handlers the service
identity replaced. The connection is the caller's and may outlive the server; left as they
were, both kept the stopped server reachable from it and kept interest alive on the per-run
ephemeral consumers. A `Start` that fails after arming the handlers (identity discovery, the
listener, the eager account-manager init) restores them on its way out too.

**The backend's close waits for its drain.** `backend.Close` drains the service connection
and waits for the closed callback, bounded at the drain timeout (10 s) plus the client
library's five-second flush and slack for the callback, which runs behind the connection's
other callbacks; past the bound it closes the connection. Asynchronous connection errors
on the service connection are logged.

**A displaced disposal ends once its tenure moved and its source is settled.** A disposal
waits on its pair (register and exchange) naming the abandonment it decides under its own
tenure. When a takeover displaced its session object before it decided, the broker that now
serves the session decides the same allocation's abandonment under ITS tenure, the pair the
displaced disposal waits for can never appear, and once the identifier ends the floor may
reclaim the exchange altogether. `endIfDisplacedAndSourceSettled` ends it on two
positive facts, read before the pair so that neither a mismatched nor a reclaimed pair
can block it:

- the tenure moved: a SERVING authority names another generation or tenure. A displaced
  tenure never writes again, an abandonment is admitted only while its evidence's generation
  and tenure serve, and the owner's own submitted attempts are settled first, so it can never
  decide. A preparing or missing authority, or a failed read, is not this fact;
- the source is settled: the consumer's ack floor has passed the delivery's sequence, or the
  consumer is authoritatively absent AND positively retired (for a shared group durable, the
  group record derives the incarnation retired; for an ordinary one, its name ownership
  resolves to this generation's source resource and that resource is cleaned up or carries
  its disposal decision). While the disposal is indexed, its source restriction keeps the
  object's own terminal cleanup from acknowledging the source; removed earlier, a queued
  terminal retry could acknowledge a shared group's message the deciding owner is handing
  back. Absence alone proves nothing.

It removes the obsolete denial owner and its source restriction only: the pending exchange,
the identifier reservation, a drain or a terminal owner stay with their own paths, and a
recovery-staged disposal is left to the synchronous resume that replaces it.

**The TLS watcher is joined, and superseded TLS material is collected.** The reload
watcher (`internal/tlsreload`, "TLS material reload") is one goroutine, started after the
listener is up and stopped after the server's shutdown has completed. Its `Stop` waits for
it. A replaced configuration and its client-CA pool are referenced only by the connections
admitted under them. The soak counts goroutines rooted in that package with the broker's,
and requires every superseded configuration and pool to be collected.

**Session state names a connection; it never keeps one.** A persistent session stays
resident after its client disconnects, so anything it holds that points at the connection
keeps the whole client reachable: its read buffer and, under auth passthrough, its NATS
connection ([issue #174](https://github.com/nberlee/mqtt-nats-broker/issues/174)). The
resume cutoff (`resumeReadBy`), a late tag (`mqttLateMarker`), a pending exchange's origin
(`mqttOfferOrigin`) and its allocation fence (`mqttAllocationFence`) only ever compare a
connection or a subscription with another, so each holds a `weak.Pointer`: two weak pointers
made from the same object compare equal before and after it is collected, and a new object
never equals an old one. The one fact a decision reads from an origin's subscription, its
drain state, is the subscription's drain cell (`mqttDetachDrain`), shared with the
origin and pointing back at nothing. An AST guard
(`TestSessionStateHoldsNoConnectionReference`) keeps `*client` and `*subscription` out
of those types, the session's bound connection `c` aside, and
`TestDisconnectedClientIsCollected` requires a disconnected client to be collected while
its session stays resident: after a drop or a DISCONNECT, with an unacknowledged QoS 1 or
QoS 2 delivery, after a retained replay, and after a takeover on the same or another broker.

**Finished work releases what it held.** A worker that acts on a connection keeps it while
the work is unresolved, and no longer. The retained driver lives as long as its session:
its replay worker forgets its connection in the section that ends it, a popped replay
object's slot is cleared before the queue is resliced, and a finished abandonment or owed
transmission is removed with `slices.Delete`, which clears the vacated slot, an emptied list
being dropped outright.

**A connection's read buffer follows its traffic.** `readLoop` starts with 512 bytes,
doubles the buffer after a read that fills it up to 32 KiB, and halves it after more than
two consecutive reads under half of it, never below 512, as nats-server's own read loop
does (`mqttNextReadBufSize`). An idle connection holds 512 bytes rather than the ceiling.
The parser copies a partial packet into its own buffer, so the read buffer may change
between reads.

**The per-session cost that stays.** One JetStream durable per QoS 1/2 subscription: it is
the subscription's single ordered carrier (`docs/CONFORMANCE.md`, "Per-(Topic, QoS) delivery
order"), with nats-server's per-consumer cost. One nats.go dispatch goroutine per delivery
subscription, which is the library's model for an asynchronous subscription. Under auth
passthrough, one NATS connection per client (`docs/CONFIGURATION.md`, "What auth passthrough
costs"). A broker started with `-pprof-addr` serves `net/http/pprof` on a loopback listener
of its own, so these are measured on a running broker rather than inferred.

**What the census leaves as stated residuals.** A session object removed from the maps
without its reset keeps working while its work is unresolved (see "Session incarnations and
teardown" and `docs/CONFORMANCE.md`); a subscription's client-library buffer is held to the
library's defaults, its scale set by the consumer's push window (`-max-ack-pending`,
[issue #175](https://github.com/nberlee/mqtt-nats-broker/issues/175)); per-CONNECT records
accumulate in JetStream. A soak measuring the
process heap sees the last of these as the embedded nats-server's file-store caches and
subject index, which is why it asserts the broker-allocated share.


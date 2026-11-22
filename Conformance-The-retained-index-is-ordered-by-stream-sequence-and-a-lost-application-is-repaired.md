### The retained index is ordered by stream sequence, and a lost application is repaired

Retained state is durably arbitrated by `$MQTT_rmsgs` (one record per topic, `MaxMsgsPer:
1`, an empty body is the deletion). What every broker SERVES from is a volatile index —
`as.retmsgs` plus the `rmsCache` copy — fed by the retained observer (a per-broker ephemeral
`AckNone` consumer), the publishing broker's local seed and SUBSCRIBE-time authoritative
loads. [issue #63](https://github.com/nberlee/mqtt-nats-broker/issues/63) orders
all of them by stream sequence
and repairs a lost observer application by resuming the observer from the last sequence it
committed; see "The retained index is ordered by stream sequence" in `docs/ARCHITECTURE.md`
for the mechanism. What that does and does not guarantee:

- **An absent entry is repaired, within a bound.** A subject missing from the index because
  an observer delivery was LOST (a slow-subscription drop in nats.go, a reconnect, a
  consumer reaped by `InactiveThreshold` or deleted out of band) is redelivered once the
  loss is detected: at the next delivery for a mid-stream loss, at the next idle heartbeat
  (5 s) for a lost last delivery, after three missed heartbeats plus one reset attempt when
  the consumer is gone, and on the next eligible heartbeat tick after a reset attempt that
  could not complete (an ambiguous delete or a failed create). Until then that broker does
  not replay the subject to a wildcard filter; a literal filter's authoritative load indexes
  it at once. A broker whose JetStream stays unreachable does not converge until it is
  reachable again.
- **Reordering no longer restores, removes or evicts.** A delayed older seed, observer
  application, load result or undecodable record is refused against what the index holds
  and against the observer's watermark; a deletion seen ahead of the observer leaves a
  placeholder that refuses older values until the observer passes it.
- **A superseded value can still be served from the cache, bounded by the cache TTL
  (`mqttRetainedCacheTTL`, 2 minutes), in three interleavings:**
  1. *Between a loss and its detection.* A lost replacement's predecessor stays cached and
     served until the bound above, after which the reset flushes the cache.
  2. *A load in flight across a reset.* A load that read a record before the reset can
     hydrate the cache with it after the flush. It was current when read; it is superseded
     only if a replacement landed, was lost and expired inside that read's round trip.
  3. *A load stalled across an expiry.* A load reads record r for a subject indexed at c,
     with r past c and W below c; a later replacement lands, is lost and TTL-expires; a
     subscription's no-message answer turns the entry at c into a placeholder; the stalled
     load then applies and caches r. No reset is involved.
  Each ends when the cache entry ages out and the next matching SUBSCRIBE reads the stream.
  Closing them would need a fence on cache writes for windows inside one read's round trip
  in already-rare cases, so they are accepted.
- **Index memory for an expired record is reclaimed lazily**, as before: the entry stays
  until a matching SUBSCRIBE's load finds no message, and serving refuses it past its
  expiry meanwhile. JetStream subject delete markers would reclaim it earlier and are
  declined (they require `AllowRollup`; see the architecture section). A placeholder is
  volatile memory bounded by deletions seen ahead of the observer, and is pruned once the
  observer passes it.
- **During a reset** the index keeps serving what it holds; nothing is cleared except the
  cache.
- **A sourced `$MQTT_rmsgs` topology is untested (accepted coverage gap, 2026-10-12).**
  `docs/ARCHITECTURE.md` supports a cross-account sourced retained stream, but no
  executing native test stands one up: the only test of it is in the unbuilt
  `mqtt_cluster_reference` reference file. A record arriving through a source with a
  subject transform, its TTL expiry, and delete-marker propagation through the source are
  therefore not exercised. Arbitration and resume use destination sequences and apply
  unchanged there, but neither can recover an update lost before ingestion into the
  destination and expired upstream. No convergence defect has been reproduced there; this
  states the gap.

Records the broker cannot decode fail closed everywhere — warned with the subject and the
error, and evicted rather than silently ignored; a record carrying a valid `Nmqtt-RFlags`
header from a sourced foreign account is still accepted, and malformed *optional* headers
(properties, expiry) are still ignored rather than rejected. Legacy development records (a
JSON body, or a `-1` marker tombstone) and mixed old/new development fleets deliberately
change behavior per the compatibility boundary and are not supported topologies.


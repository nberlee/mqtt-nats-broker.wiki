### A discarded generation's retirement (issue #107 7d) — residuals

- **Cleanup after a teardown is eventual, not prompt by promise.** The teardown kicks its
  generation's recovery root and a bounded worker visits it at once (32 charged visits per
  kick, a bounded set whose overflow is dropped; while the client has a foreground
  authority operation announced, every visit is refused, uncharged and retried behind a
  backoff); whatever it leaves is the periodic pass's, which
  promises eventual visitation and no latency bound. Until then a torn-down session's source
  and PUBREL consumers stand, retaining their streams' interest-retained traffic. Not
  client-visible: nothing delivers from them.
- **The root's retirement deletes consumers and the obligation's `rel` and register; the
  [issue #107](https://github.com/nberlee/mqtt-nats-broker/issues/107) records go with the
  generation's own retirement.** Exchanges, duties, resources and closures of a discarded
  generation stay in `$MQTT.inflight.` until its generation retirement purges them
  ([issue #133](https://github.com/nberlee/mqtt-nats-broker/issues/133)), which waits for
  the root to retire and the teardown release to land, and runs from the recovery visit
  or the next lifecycle sweep
  ([issue #114](https://github.com/nberlee/mqtt-nats-broker/issues/114)'s
  live-generation reclamation does not reach them).
- **A discarding generation's named consumer that no resource names is left standing and
  reported**, never deleted on the strength of a missing record. Production claims every
  name before its CREATE, so this is a shape it does not write.


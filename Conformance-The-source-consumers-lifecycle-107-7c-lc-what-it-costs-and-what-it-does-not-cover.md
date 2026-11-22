### The source consumer's lifecycle (#107 7c-lc): what it costs and what it does not cover

- **The supported-configuration boundary for consumer inactivity.** A depended-on source
  or PUBREL consumer must be deleted by NOBODY while an obligation needs it, JetStream
  included. The broker creates these consumers with no inactivity threshold and its
  admission refuses a consumer whose effective configuration carries one, or whose stream
  imposes one; but that check is a snapshot, not a fence. An administrator who imposes an
  inactivity limit on `$MQTT_msgs` or `$MQTT_out`, or updates one of these consumers to
  carry one, AFTER an obligation was admitted against it can still have JetStream reap it
  under that obligation. Running both streams and their consumers without inactivity
  limits for their whole lifetime — provisioning, readiness, admission and dependence — is
  a deployment requirement; this rests on the existing live configuration-drift residual
  and does not eliminate it. The same boundary covers deleting one of these broker-owned
  consumers by hand: the PUBREL consumer is recreated only by an enrolled re-materialisation
  continuation or the next resume
  ([issue #107](https://github.com/nberlee/mqtt-nats-broker/issues/107) 7f),
  never by detecting the deletion.
- **Offline retention cost.** Plain QoS 1/2 consumers no longer expire through JetStream
  inactivity while their session is offline: a consumer lives until a route disposes of it
  and nothing holds it, or until its session ends. A session that subscribes and goes away
  keeps its consumers (and the interest they retain on `$MQTT_msgs`) until its Session
  Expiry Interval ends it. This is the deliberate cost of never deleting a consumer an
  obligation may still need.
- **A cancelled transmitted obligation retains its source consumer.** A downgrade or a
  refused drain purges a started delivery's in-flight entry and cancels its register
  WITHOUT unsent evidence (it was transmitted), so its exchange stays at Publish until the
  generation is discarded —
  [issue #108](https://github.com/nberlee/mqtt-nats-broker/issues/108)'s
  accepted cost — and its hold now retains the source
  consumer for as long. The client-visible outcome is unchanged from before (the started
  delivery is not redelivered; a client that acknowledges the copy it holds ends it, and
  the consumer is then retired); the added cost is the retained consumer. Not
  client-visible.
- **In a generation that still serves, an unfinished retirement waits for the next accepted
  resume ([issue #107](https://github.com/nberlee/mqtt-nats-broker/issues/107)
  7f).** The retirement owner is the session's; it stops when the session
  object is no longer resident (a takeover, a restart, a refused CONNECT). A consumer of a
  still-serving generation whose decision stands but whose retirement did not finish, and
  one whose route crashed or lost its entitlement before its decision was recorded, are
  settled by the generation's next accepted tenure; if the client never resumes, the
  session's expiry discards the generation and the recovery executor finishes it (7d).
  Until then they stand — consumed storage, never a deletion under an obligation. A decided
  consumer already CLEANUP_COMPLETE whose duties are still open is left to the discard's
  census: the consumer is gone, and resolving them at every resume would cost a ledger walk
  per resource.
- **The settlement's cost is per resume and grows with the generation's subscription
  history.** Each accepted resume lists the generation's resource subjects (one stream-info
  request per page) and reads every resource record once; resource records are never
  physically deleted
  ([issue #114](https://github.com/nberlee/mqtt-nats-broker/issues/114) reclaims
  exchanges and duties, not resources), so the walk
  covers every consumer the generation ever
  provisioned. It runs in the background after the CONNACK and retries an incomplete visit
  with capped backoff while the session stays resident.
- **A held unnamed source waits on its holds.** A settled consumer still held by an
  obligation stuck at `Publish` (the shared delivery another member consumed while its
  member was away) is decided but not retired until that obligation ends; with the stuck
  exchange, it stays for the generation's life.
- **A late CREATE after a retirement** — a queued create landing once the name is RETIRED
  — leaves an orphan the plain orphan sweep reclaims on a later pass; nothing can depend
  on it. It consumes storage until then; it is not promised to exist only briefly.


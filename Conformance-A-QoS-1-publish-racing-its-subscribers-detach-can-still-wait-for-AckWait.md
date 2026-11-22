### A QoS 1 publish racing its subscriber's detach can still wait for AckWait

[issue #170](https://github.com/nberlee/mqtt-nats-broker/issues/170). A v5 client with a
nonzero Session Expiry Interval holds a QoS 1 subscription and sends DISCONNECT, closing
at once (paho.golang's `Disconnect` does); another client publishes QoS 1 to the topic
immediately; the first resumes with Clean Start 0. The broker's own loss of that offer is
fixed: the ordinary QoS 1/2 delivery subscription is DRAINED at detach rather than
unsubscribed, so every offer the server routed to it before the UNSUB reaches a callback,
and a predecessor's offer is either read by the successor's resume or NAKed by its writer
(`docs/ARCHITECTURE.md`, "Delivery subscriptions are drained at detach"). Measured with
that witness: 6 of 10 rounds waited for AckWait before the change; 7 of 36 still do. In
the failing rounds traced, no offer reached any broker callback. These remain:

- **A push JetStream routes to no subscriber.** nats-server's push consumer learns of lost
  interest asynchronously, so a message selected under stale interest, or routed after the
  UNSUB, reaches no subscriber. Its `didNotDeliver` does not requeue the sequence in push
  mode (the pull branch does), so the message is redelivered only at AckWait although the
  server knows it was not delivered. Pinned v2.15.2 and `main` alike
  (`docs/known-upstream-issues.md`, PUSH-DIDNOTDELIVER). The broker never sees a reply
  subject for it. The remaining failing rounds are consistent with this; they are not
  individually attributed.
- **A late NAK can duplicate.** A NAK decided before the successor mapped the same,
  already routed offer is published after it: one extra copy with the same packet
  identifier and DUP set.
- **An allocation already in flight at the detach** (registration pending, or an open send
  section) is not replayed by the resume and settles on its own path or at AckWait.
- **A marker for a durable the session no longer references** is skipped by every reader
  and stays in memory until the first reader pass at which the absence is settled (no
  record transaction open, no record write unresolved), a purge of that durable or a
  clear.
- **Shared, session-affine QoS 2 and PUBREL deliveries** keep the unsubscribe at detach,
  and a server shutdown unsubscribes every delivery subscription not already being
  drained.
- **A rejoined shared group** another member kept alive, rejoined before any settled
  reader pass pruned the old marker, makes it eligible again; its NAK asks the group for
  redelivery (one extra offer at most). After a settled pass the marker is gone and that
  message is re-offered at AckWait.

`TestWSPahoV311` and `TestWSPahoV5Session` still wait for the old connection's
deregistration before publishing, because "published while offline" means after the broker
processed the DISCONNECT.


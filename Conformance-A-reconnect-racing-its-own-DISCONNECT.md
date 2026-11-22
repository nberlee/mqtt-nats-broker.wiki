### A reconnect racing its own DISCONNECT

[issue #44](https://github.com/nberlee/mqtt-nats-broker/issues/44): when a v5 client
ends its session with DISCONNECT (Session Expiry Interval 0) and its reconnect takes the
ownership gate before the old connection's close, a takeover that finds the DISCONNECT's
connection still bound persists the ending on the close's behalf and discards (Spec5
[3.1.2.11], [MQTT-3.2.2-3]); see `docs/ARCHITECTURE.md`, "The DISCONNECT lifetime
override is a connection's OBLIGATION". Three gaps remain.

- **A DISCONNECT recorded after the takeover's sample is a displaced connection's
  DISCONNECT, and does nothing.** The broker observes the override when the packet
  handler records it under the connection's lock, not when its bytes arrive or are
  parsed. A client that writes DISCONNECT and immediately reconnects on another
  socket can therefore still see Session Present 1 when the broker processes the
  new CONNECT first: the two connections carry no order the broker could observe,
  and it serves them in the order it recorded them. Rare in practice, because the
  takeover samples only after its own record round trips; under heavy load it is
  the remaining way `TestMQTTv5SessionExpiry/disconnect_overrides_expiry_to_zero`
  can fail.
- **Across brokers, the record arbitrates.** The override is memory-only and is
  never marshalled, so a CONNECT on another broker sees only the record. If the
  close's [issue #45](https://github.com/nberlee/mqtt-nats-broker/issues/45)
  write lands first, the remote acceptance fails its CAS or
  re-drives onto a Clean record and discards. If the remote acceptance's metadata
  lands first, the close's write takes a disposing verdict and the remote CONNECT
  proceeds to resume, subject to its own later acceptance failures, even though
  the first broker had already recorded the DISCONNECT. Closing that would need a
  remote acceptance to be ordered against a local obligation; nothing here does
  that, and it is not claimed to be impossible.
- **A definite failure of the takeover's ending write** leaves the pre-override
  terms durable, exactly as on the close's own path (the
  [issue #45](https://github.com/nberlee/mqtt-nats-broker/issues/45) residual above). The
  takeover still discards in memory and warns; a retirement that then fails after
  its detach leaves a resumable record.


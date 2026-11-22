### CONNECT latency on an R1 file-backed session stream — UPSTREAM DEFECT

[issue #183](https://github.com/nberlee/mqtt-nats-broker/issues/183), tracked in
`docs/known-upstream-issues.md` (BATCH-SYNC-UNDER-STREAM-LOCK). A CONNECT commits durable
atomic batches on `$MQTT_sess` before its success CONNACK. In nats-server v2.15.2 an R1
batch's staging store is synced while the stream's locks are held, so a CONNECT can wait
for other clients' session-stream commits, background reclamation included, as well as
its own staging sync. Same-ID clean starts right after a cleanup have exceeded the Paho
suite's 0.3 s CONNACK read while their plain requests answered in under a millisecond.
The broker gives no bound on CONNECT latency on such a store. Not an alpha blocker: it
closes when a nats-server release syncs outside the stream-wide locks and CONNECT latency
is re-measured on it.


### On MQTT 5.0, an asynchronous PUBREL-intent rollback waits for a reconnect

One path reinstates a PUBLISH after the client's PUBREC on a connection that does not end:
the asynchronous resolver of a PUBREL intent (`pubrel_intent_resolution.go`) rolls the
exchange back to its PUBLISH phase when the intent is classified as never recorded. The
client proved receipt on that connection, so on MQTT 5.0 the reinstated PUBLISH is held by
it and not resent there; the client, which answered PUBREC, receives no PUBREL either, and
the exchange continues only when it reconnects. A 3.1.1 connection still gets
the AckWait resend. The synchronous rollback in the PUBREC handler ends the
connection, so it has no such wait.


### What the 3.1.1 forced leave still costs after it stopped being a CONNECT exit

The leave is broker hygiene, so its failure no longer closes an acknowledged connection merely
because a write did not succeed. Seven residuals remain, and the first three are the
exits that
survive on purpose.

1. **A post-CONNACK refusal still closes, and therefore still publishes the Will**
   ([MQTT-3.1.2-8] requires it on a close not preceded by a DISCONNECT, and post-CONNACK
   there is no licence to discard it). Three arms reach it: an **unresolvable**
   ambiguous write, a **10164** outcome that is local-definite or unresolved, and a
   **10071** classified as a fork or as ownership-unsettled. The first two are the right
   trade — a connection serving a session that can persist nothing is worse — and the
   third is an ownership disposition, where stopping is the point. Each abandons the
   restore verdict so withheld deliveries are woken rather than parked.
2. **A leave that never completes leaves the memberships durable and their group durables
   alive** until a later resume re-derives it. This belongs to the refusing arms only:
   on the
   arms that continue, the leave has completed.
3. **The plain QoS 0 drop window is enlarged by the duration of the leave's
   settlement**, for a
   3.1.1 resume carrying shared memberships. The restore verdict now opens after that
   settlement, and QoS 0 has no redelivery to wait for, so it drops while the verdict is
   unopened; QoS 1/2, PUBREL and affine deliveries wait and are unaffected. Serving a message
   under a membership whose ownership is still unproven cannot be undone, and a dropped
   QoS 0
   message is what QoS 0 means.
4. **`resolutionAfterContinuations` considers only uncertainty, not an armed
   rejection.** The
   forced leave samples both itself, so it is covered; the shared helper remains
   incomplete for
   other continuation callers, which have not been analysed for it. A known gap, stated.
5. **A late rejection or ambiguity raised by the commit's register cleanup on the CONTINUATION
   path** — where the connection may already be gone — is logged and left to the marker or
   uncertainty the write itself armed. Nothing is serving there, so there is nothing to gate;
   the asymmetry with the in-connection path is stated rather than implied.
6. **A pre-CONNACK ownership refusal can tell a v5 client why, but not "do not retry".**
   `0x8E` "Session taken over" is not a legal CONNACK Reason Code ([3.2.2.2]) and no legal
   code carries that instruction, so the refusal uses `0x83` with a Reason String. A client
   that reconnects will contend for the session again. A protocol limit, not a gap. The
   refusal does not claim a takeover either, and since
   [issue #86](https://github.com/nberlee/mqtt-nats-broker/issues/86) neither
   does the DISCONNECT
   these arms would otherwise have sent: on none of them was a successor established.
7. **Restated for the ordinal rule:** a malformed shared membership key names no
   acquisition, so it protects nothing and releases nothing; the orphaned-consumer sweep no
   longer reads memberships at all for shared consumers — it classifies each by its ordinal
   against the group record — so the consumer such a key was meant to hold is retained while
   its incarnation is live and deleted once the group record retires it. The pre-CONNACK
   preflight refuses the record carrying the malformed key, which makes the condition visible
   to an operator rather than served.


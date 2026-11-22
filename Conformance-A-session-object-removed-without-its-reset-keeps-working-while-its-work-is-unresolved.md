### A session object removed without its reset keeps working while its work is unresolved

A takeover through another broker (the session-record watch's eviction), a foreign
disposition, the expiry hand-off to the record path, a re-drive detach and the CONNECT
path's refusal removals take a session object out of the account maps without resetting it:
its generation and its incarnation tracker stand. Its background work therefore continues
on its own conditions: the custody dispatcher and its tick, the floor unit, disposals and
the reconcile retries keep running, each with point reads every 2 to 30 seconds, and the
object stays reachable through them. Some of that work is the displaced holder's alone (an
exact-token action drain its successor cannot clear without a close certificate), the
floor's reclamation needs no entitlement, and a removal does not prove that a successor
exists, so nothing suppresses it.

The end is CONDITIONAL, not bounded. The object is released once its unresolved work
resolves and its generation's ledger is quiescent; retention and the aggregate polling
grow with the number of displacements while those conditions persist, and persist
indefinitely without the required progress: a client that never acknowledges, a ledger
whose span stays above the floor's slack. An object still reachable after its work
completed and its ledger went quiescent exceeds this residual and is a defect; the
failover soak fails on one (`TestResourceChurnFailover`,
`TestResourceDisplacedDisposalCollected`). A displaced disposal whose exchange the serving
broker abandoned under its own tenure ends once its tenure no longer serves and its source
is settled, whether or not the exchange record still exists (`docs/ARCHITECTURE.md`,
"Resource lifetime and shutdown release"). See
[issue #138](https://github.com/nberlee/mqtt-nats-broker/issues/138), D1.


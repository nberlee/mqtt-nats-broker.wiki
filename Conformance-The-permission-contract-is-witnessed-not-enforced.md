### The permission contract is witnessed, not enforced

The broker checks no deployment's grants (`docs/ARCHITECTURE.md`, "The permission
contract"); what keeps the contract true is a set of tests, and they reach this far:

- **The runtime witness shows the asserted outcomes, not every write.** It demonstrates
  the asserted scenario outcomes under the specified grants and observes an attributed
  denial when each exercised grant entry is removed. It does not prove that every attempted
  broker operation stays within those grants. The census detects unclassified `$`-prefixed
  literal roots; the trailing violation check detects additional violations on a
  best-effort basis. Unobserved asynchronous operations can escape both, including
  operations outside the grant under an already-classified root, so a change can come to
  need a permission the contract does not name without a test failing.
- **The domain-qualified API grant is not exercised.** The witness's server runs the
  JetStream domain itself and judges the request after mapping it onto `$JS.API.`, so the
  `$JS.<domain>.API.>` entry, needed where the domain is reached over a leaf node, is
  stated from the server's behavior rather than witnessed.
- **A shortfall in a deployment's grants is not reported by the broker.** It shows up as
  the denied operation failing (a startup that does not finish, a delivery that never
  arrives, an acknowledgement that never lands), with the denial in nats-server's log.


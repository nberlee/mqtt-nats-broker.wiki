### The persisted-identity census is complete over a stated span, not over everything

[issue #134](https://github.com/nberlee/mqtt-nats-broker/issues/134) enumerates
what durable state this broker
holds and which of its identities another stream issues, and eight tests enforce that
enumeration rather than leaving it to care. What it claims is bounded, and the bound is
stated here rather than left to be inferred:

- **Mechanically enforced, over a derived type universe:** every field of every
  persisted body type, plus `StreamConfig`, `ConsumerConfig`, `ConsumerInfo`,
  `SequenceInfo` and the configuration types reachable from them — including unexported
  fields, with each field's encoding recorded, and with the type universe DERIVED by a
  recursive walk from the persisted roots rather than hand-listed. A type the walk stops
  at must declare why.
- **A drift GUARD, not a closure proof:** the interpretation surface, 161 sites derived
  by parsing the package with `go/ast` and checked against the manifest in both
  directions. Its root set is hand-maintained and it keys a site by unqualified function
  name, so three kinds of drift still pass — a new branch or call inside an
  already-named function, a new wrapper around the transport primitives, and a same-named
  method on another receiver.
- **Named and NOT enumerated field by field:** message headers and subjects. Three of
  [issue #70](https://github.com/nberlee/mqtt-nats-broker/issues/70)'s fourteen
  sample rows are deferred to named families, and the test requires a
  deferral to carry its family and reason rather than allowing a row to be silently
  absent.

**So [issue #70](https://github.com/nberlee/mqtt-nats-broker/issues/70)'s completeness
deferral is NOT discharged**, and the census says so at its head rather than in a
footnote. An unproven closure class means claiming neither completeness nor that
discharge, and the interpretation surface is such a class: a guard that catches real
drift is not a proof that no drift is possible.
[issue #70](https://github.com/nberlee/mqtt-nats-broker/issues/70)'s remedy is not
bounded by it: the all-seven recreation contract is keyed on the STREAM set rather than on
the identities those streams carry, so an unclosed interpretation surface does not bound
it, and the census's undischarged deferral above stands exactly as written.


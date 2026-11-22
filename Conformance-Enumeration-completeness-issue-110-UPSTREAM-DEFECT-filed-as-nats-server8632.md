### Enumeration completeness (issue #110) — UPSTREAM DEFECT, filed as nats-server#8632

**This is a defect in the data layer, not in this broker, and the broker does not
compensate for it.** By the boundary ruling of 2026-09-21
(`docs/known-upstream-issues.md`) JetStream is the data layer and a store that misreports
its own contents is never this
broker's issue. The limitation below is real and current; it is recorded so the behaviour
is not mistaken for a broker guarantee, and it closes when upstream corrects it and the
pin moves. It is filed as
[nats-io/nats-server#8632](https://github.com/nats-io/nats-server/issues/8632) with a
real-server reproduction.
[issue #110](https://github.com/nberlee/mqtt-nats-broker/issues/110) stays
unchecked until then.

**What is true of this broker today.** No enumeration in this broker has authoritative
evidence that it reached the end of what it was enumerating, and several turn a failed store
read into a positive claim of absence:

- The pinned server maps every error from `LoadMsg`, `LoadNextMsg` and `LoadLastMsg` to
  `NewJSNoMessageFoundError()`, so a disk read failure, a corrupt block or a closing store
  is indistinguishable from an exhausted suffix. - A record whose deferred checksum check
  fails is **silently skipped** by `msgBlock.firstMatching` — and by `firstMatchingMulti`,
  none of whose three lookups propagates any error — which returns a LATER record
  successfully, with no error and no no-message response. Reproduced against the pinned
  server on 2026-09-21. A walk can therefore complete, by any client-visible measure,
  having never visited a record a healthy replica still retains. - A `STREAM.INFO` horizon
  samples `State` and `Cluster.Leader` independently, so an election between the two
  samples returns a lagging follower's state under the new leader's name. Refusing a
  leaderless answer does not close that, and comparing two unchanged tails does not
  either.

**What that exposes.** Destructive reconciliation can act on a reference set that is short;
a shared-cleanup classifier can reach a deletion verdict from a truncated walk; a
paged collector can skip coverage; a Will can be published despite a qualifying acceptance
the scan never visited; and a source message that is present but unreadable can be reported
authoritatively gone. `docs/known-upstream-issues.md` carries the
[issue #110](https://github.com/nberlee/mqtt-nats-broker/issues/110) evidence, the
affected sites found so far, and — because a prose list of sites has no natural end — a
**frozen census** of every load path and every response classifier in `internal/mqtt`,
bounded and counted at `6c85279`. That census is a **preserved record of which broker
decisions rest on the server's answer**, not a repair audit: by the boundary ruling no
broker-side compensation is planned, and the record closes when the upstream correction
lands. The named sites are its output to date, **not a closed set**, and
`mqttClassifyMsgGetResponse` is named there as one function rather than as a list of its
callers. The supported suffix enumerations it reaches since the
[issue #107](https://github.com/nberlee/mqtt-nats-broker/issues/107) cutover are listed
by file and line in "The storage this design keeps in `$MQTT.inflight.`"
([issue #107](https://github.com/nberlee/mqtt-nats-broker/issues/107) section).

**What a correction must supply.** The requirement is a read contract in which an
unreadable candidate cannot silently disappear from a successful enumeration while genuine
exhaustion stays distinguishable; no mechanism is built on evidence that is not
authoritative. **No client-side protocol satisfying that has been established under the
present constraints, and universal client-side impossibility is NOT claimed**: two
narrower error-reporting paths exist and are recorded in
[issue #110](https://github.com/nberlee/mqtt-nats-broker/issues/110), neither yet an
approved primitive.

**[issue #111](https://github.com/nberlee/mqtt-nats-broker/issues/111)** covers
the same root cause for per-subject point reads, and
**[issue #109](https://github.com/nberlee/mqtt-nats-broker/issues/109)** — in
chapter P since 2026-09-20, because it is affine-only — covers the
separate admission-closure premise. Neither absorbs this one.


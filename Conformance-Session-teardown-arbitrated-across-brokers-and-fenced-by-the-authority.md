### Session teardown: arbitrated across brokers, and fenced by the authority

Discarding a session (clean start, a v5 DISCONNECT with expiry 0, session expiry,
takeover-discard) runs under a durable **teardown claim** on the session record
and deletes only resources named after the **retiring session incarnation**
(`internal/mqtt/sess_teardown.go`, `sess_incarnation.go`). A broker that loses the
claim deletes nothing; the release is a sequence-targeted delete whose outcome is
classified by re-reading, never assumed; and a CONNECT that can interpret the record
finishes a claim it finds before starting fresh, so a crashed teardown self-heals
rather than leaking. A record the restore boundary refuses is not adopted by the
CONNECT at all: a reserved-namespace record with a valid generation is still finished
by the expiry path and the orphan sweep, but one with no valid generation is adopted by
nothing and persists with its consumers until an operator resets the stream
bundle — the
pre-existing consequence of the generation refusal, since a generation-scoped deletion
has no name to use.

The claim makes the generation noncurrent in the same atomic batch that marks the record
([issue #133](https://github.com/nberlee/mqtt-nats-broker/issues/133);
`docs/ARCHITECTURE.md`, "A teardown is one batch"), before it deletes anything, so the
fact survives the one thing the record cannot: an unconditional foreign write evicting
the marker off the record's own subject. The authority then says the generation is
outstanding, and later retired, for as long as it or the client's registry shard stands.
The CONNECT restore reads it, and an unmarked record whose generation the authority no
longer serves is **obsolete**: it is not resumed, and not torn down again (that would
author a second discard of one generation); it alone is deleted at its exact sequence,
with a warning, and the restore reads again, so the client gets a fresh session with
Session Present false. No broker writer produces that shape; it arises from an
unconditional foreign write after the claim, or from the store's revival of a
limit-evicted record after a restart (`docs/known-upstream-issues.md`,
MAXMSGSPER-REVIVAL). An authority the restore cannot read refuses the CONNECT.

What the repair is, exactly: **truthful termination, never restoration.** The deleted
consumers, holds and in-flight registers are gone; what the readers guarantee is that
the session is not served as though they existed. A client whose obsolete record was
deleted gets Session Present false on its next connection, and its QoS 1/2 messages held
by the deleted durables are lost — which is what a session discard means, and why the
window mattered.

Residuals and hard requirements:

- **The hollow interval is bounded by observation, not by an instant.** Between the
  foreign write applying and a reader acting on it, the survivor's broker still answers
  for the session: the next CONNECT for the client deletes the obsolete record, and
  nothing reaps it without one (no sweep condemns a survivor). Nothing is lost by the
  delay that was not already destroyed by the deletions.
- **A finish can outrun the survivor's own observation.** Whoever finishes the marker
  deletes the record, and a bound, silent Keep Alive 0 client on the survivor's broker
  that dropped the marker observation then faces an ABSENT record — the
  [issue #40](https://github.com/nberlee/mqtt-nats-broker/issues/40) shape: its licensed
  retirement converges that client where its generation reads noncurrent in the
  authority, and leaves it stranded where the authority cannot be read, which is the
  residual stated with it. The sweep defers its finish by a pass to narrow the case it
  owns; a CONNECT adoption finishes immediately by design.
- **A whole-bundle reset loses every authority and registry**, along with everything else
  the seven streams hold
  ([issue #70](https://github.com/nberlee/mqtt-nats-broker/issues/70)).
- **A PUBREL durable standing under a RETIRED name is reaped, and the PUBRELs it held go
  with it.** The licence is the name's RETIRED ownership record, which only the batch
  authorizing the resource's deletion writes (every hold released, a disposal decision
  standing) and which is never reversed during the epoch; LIVE-owned and ownerless PUBREL
  consumers are never deleted by the sweep. Such a consumer is one a crash left between
  that authorization and the executor's delete, or one a delayed CREATE resurrected under
  the spent name; nothing may adopt it, so the PUBRELs it holds have no session to deliver
  them. **It is deleted on the first pass that reaches the name**, with no stable-
  observation grace and no instance fingerprint, since a spent name has no construction
  window to protect; the only vetoes are a session record that still names the generation
  or the durable (or cannot be read) and a consumer config that does not match its name.
- **A session record without a generation is rejected, not resumed.** Records
  written before generation-scoped naming existed carry no `gen`, and a CONNECT that
  finds one fails with recreate guidance rather than falling back to hash-only
  names. That fallback is not a weaker form of the same safety: such a session has
  no identity to scope an arbitration with, so its inbound QoS 2 release could not
  be arbitrated against a session discard, and the discard would blind-purge a held
  payload whose releaser had already claimed it — silent loss, and strictly worse
  than the ordering deviation the claim exists to fix. The broker is pre-release and
  its `$MQTT_*` schemas carry no compatibility contract, so the remedy is to
  recreate the development store. A record carrying a subscription in the reserved
  `$MQTT.>` namespace is refused on the same terms and for the same reason (see the
  namespace section of `docs/ARCHITECTURE.md`).
- **A refused restore can defer a due session expiry to a later sweep pass.** Every
  refusal on that path returns while the client ID is still registered in the
  in-process `sessLocked` map, and `expireSessionFromRecord` yields to that
  registration without re-arming the one-shot timer it has already consumed. A
  session whose deadline falls inside that window is therefore not expired at its
  deadline. It is not stranded — the periodic `sweepSessionExpiries` re-arms an
  absent timer for a due record — but the DELAY is not bounded by one sweep
  interval either: `reconcileResidentRecordState` runs ahead of it on the same
  goroutine and can hold the pass up (the unbounded-walk residual above). The window
  is pre-existing and shared by every refusal on this path rather than specific to
  one; deferring indefinitely would take a client holding a CONNECT in flight across
  every pass, which gains it nothing, since every attempt is refused.


### An ambiguous record write COMPLETES rather than aborts, once it is settled

A save whose outcome is unknown is settled by re-attempting its exact bytes at its own CAS
base, never by reading the base sequence and calling the write dead (see
`docs/ARCHITECTURE.md`). That closes the false-foreign disposal for a non-zero base. What
it does *not* promise:

- **A wedged proposal keeps the session unresolved across passes.**
  A proposal genuinely stuck in process upstream
  leaves the session unresolved until the pipeline settles it (apply, or a leader
  transition clearing the in-process entry), bounded by the periodic pass cadence. That is
  an availability cost, not a correctness one: unresolved is the posture every caller
  already handles, and a wrong verdict is not.
- **For operations the client was never positively acknowledged for, the ambiguity now
  COMPLETES.** A SUBSCRIBE with no SUBACK, the 3.1.1 UNSUBSCRIBE (whose error closes the
  connection with no UNSUBACK), and a refused CONNECT's lifetime grant all keep their
  mutation, and once a resolution verdict is obtained that mutation is durable unless a
  competing write intervened. Both outcomes were always legal — the client was told nothing
  and must reconcile on reconnect — and the landed one is
  taken deterministically. A granted Session Expiry Interval of 0 therefore ends
  the session at that close even though the CONNECT was refused, which is the
  grant-at-durability rule.
  **A shared membership can survive a failed SUBSCRIBE on a second route, and it is not a
  resolution verdict.** Its eager per-filter write goes to the record BEFORE its group
  consumer exists, so that write may have succeeded while the packet's final update AND its
  compensation both failed definitely. The rollback then restores the membership rather
  than discarding it, so a resume restores a filter the client was never acknowledged for.
  This does **not** mean every definite failure establishes retained remote membership: the
  restored value is local state as it stood before the compensation, and whether the record
  agrees is the arbitration question. The alternative was worse — dropping the holder while
  its group durable stayed live, which no sweep reclaims.
  The shared QoS 2 affine provisioning is NOT a second acknowledged caller either: its
  save runs BEFORE the loop that persists shared memberships, and that later save is
  refused while the session is unresolved — so the per-filter SUBACK failure it reports
  is truthful, with no membership for that filter becoming durable.
- **What the shared QoS 2 affine provisioning DOES leave durable is the path itself, and
  the settlement removes it when no membership owns it.** The bytes made durable name
  `Q2Aff`/`Q2AffGen` — in the
  fresh-SUBSCRIBE shape for a subscription that never became durable, and in the
  pre-affine RESUME shape for shared memberships the restored record already carried and
  the settlement preserves — and no orphan sweep will touch a consumer the record
  references. A generation MINTED by that save therefore registers a landed continuation
  that unwinds the path under the resolver's token — unless a real membership owns it by
  then, or the generation still owes a STARTED DELIVERY, which a failed packet may not
  discard because `Discarded` means the owning session ended and this one is still live —
  in this order: confirm the record that no longer names the path, discard the
  generation's assignments, release the delivery subscription and the MaxAckPending
  charge, and only then delete the consumer — a delete whose own failure is logged and
  leaves an unreferenced durable with **no retry anchor**: since
  [issue #40](https://github.com/nberlee/mqtt-nats-broker/issues/40) course E the orphan
  sweep does not collect an affine consumer, so it is retained until an authorized lifecycle
  cleanup reaches it or an operator removes it by hand. A generation the save merely
  re-established is deliberately excluded: it may owe assignments to a delivery already
  started to it. If the assignment scan FAILS — it is account-wide and fails closed on any
  claim it cannot read or attribute — the subscription and the charge are still released,
  because once the record stops naming the path nothing else can reach them. The discard
  is a STREAMING one, so its progress is PARTIAL rather than none: the generation's claims
  the scan had already reached are discarded, and a claim that was already proven on both
  sides may also have been reaped, while the malformed record aborts the remainder. Those
  remaining assignments and the consumer stay pending, and they are not deferred to
  the orphan sweep either: **since
  [issue #40](https://github.com/nberlee/mqtt-nats-broker/issues/40) course E
  its candidate-reclamation route no longer
  reclaims an affine consumer by absence**, and even for the CLAIMS it does reconcile the
  same unreadable claim aborts its inventory, deliberately, since an incomplete inventory
  cannot authorize a transition. So
  an unreferenced consumer stays on `$MQTT_out` regardless of this record — that is the
  accepted course-E leak, not a wedge — while what this malformed claim additionally wedges
  is affine CLAIM reconciliation account-wide until the record is repaired or removed.
  That wedge is confined to that class: the sweep's other phases — including PUBREL
  durable reclamation, which needs no assignment inventory — keep running.
  The RESIDUAL is the crash window between the ambiguous
  save and its settlement. After a restart the record names the path and the resume
  re-establishes it — without recharging, and without reclaiming it. From there session
  TEARDOWN is the only thing that removes it: a later shared QoS 2 SUBSCRIBE reuses the
  same generation and consumer, which ends the path's UNUSED status but deletes nothing
  and refunds nothing. So the durable consumer on `$MQTT_out` persists until teardown. Its
  MaxAckPending charge is process-local and lasts the life of the provisioning process —
  the broker's, for a never-expiring session — and a restart drops that charge with the
  process while leaving the durable behind. The reclaim also adds ONE
  more arbitrating CAS site — plus whatever re-attempts and rejection probes its own
  failures invoke — to the exposure of the same-base leader-transition overwrite below;
  the exception's class and window are unchanged, its frequency is not.
- **The packet's two unwinds discard this generation's assignments BEFORE the CAS that
  arbitrates whether they still own them**, so a cleanup save lost to a remote winner that
  PRESERVED the generation leaves that winner's started QoS 2 delivery discarded —
  terminated for a session that is still live, which is the [MQTT-4.8.2-5] outcome applied
  to the wrong owner. `restoreQ2AffineUnwind` cannot undo it: the discard is monotonic by
  design. The settlement reclaim does NOT have this exposure — it prepares its unwind with
  `disposeNow` false and discards only once the cleanup record is confirmed — but the
  defect CLASS predates it and remains in `rollbackSubscribePacket` and the packet's
  unused-path unwind, both filed in `docs/ROADMAP.md`. Session teardown never had it:
  `claimTeardown` wins a durable ownership marker first, and only a WON claim discards.
  Disposing late is recoverable rather than stalling, which is what makes the reclaim's
  order safe: `materializeQ2AffOnBehalf` discards, source-acks and reaps a claim whose
  record no longer names its generation.
- **SEPARATELY, the v5 UNSUBSCRIBE is acknowledged**, and its UNSUBACK is made truthful:
  the packet's true per-filter reasons are restored in place of the 0x83 whenever the
  attempt's own landed continuation has fired by the time the packet tail loads its flag.
  The residual is exactly that scope. Whenever PROOF is unavailable at the flag load — the
  resolution deferred by a busy fence or gate, an unreadable read, an ambiguous
  re-attempt, or a re-attempt rejected while the record reads at-base or is unreadable —
  the unsubscribe may be durably applied (already landed, or landing before or after the
  acknowledgment, including a verdict arriving between the flag load and the enqueue)
  while the 0x83 stands. The guarantee is defined at the flag-load linearization point,
  not at socket write time. It is NOT claimed strictly narrower than before: an
  ambiguously-successful re-attempt can durably apply an unsubscribe whose original
  proposal alone would never have landed, a new execution the forward-resolution posture
  accepts. 3.1.1 is unaffected — no per-filter codes, and the error closes the connection
  with no UNSUBACK.
- **A DISPLACED connection is not acknowledged, with one interleaving left open.** The
  acknowledgment is refused when this connection's one server-initiated DISCONNECT has
  already been ATTEMPTED, read under `c.mu` in the same critical section as the write —
  which is what every displacement reaching that point has done. (The tail also samples
  `sess.c == c` beforehand; that half is defensive and changes no reachable outcome
  today.) What is NOT covered is a displacement that detaches without ever notifying —
  one whose 0x8E the CONNACK gate refuses, or whose claim an earlier writer already
  spent — landing after the ownership sample: such a connection can still receive its
  UNSUBACK. That is the pre-existing "nothing gates non-DISCONNECT traffic" residual of
  the claim mechanism, narrowed here rather than closed.
- **Base 0 is not excluded: the create is conditional
  ([issue #31](https://github.com/nberlee/mqtt-nats-broker/issues/31)).** A first-ever
  record write carries the expected-last-subject-sequence header at 0, where it means "the
  subject must currently be empty". An ambiguous create therefore flows through the
  ordinary arms and is settled by RE-ATTEMPTING it, exactly as any other base is. What
  remains at base 0 is not specific to it: an absent record whose re-attempt is refused
  10071 is still classified foreign fail-safe, for the reason item 7 of "A definite
  record-CAS rejection is settled by a probe, with bounded convergence" states.
- **A record found BELOW the attempt's base is classified foreign fail-safe**, not proven:
  sequences are monotonic within a stream incarnation, so that shape implies a reset or
  re-provisioned store. Nothing is adopted and nothing is written there.
- **A FOREIGN unconditional write can supersede this broker's conditional write, and
  that is not fixed here.** The route is an UNCONDITIONAL foreign write, which carries
  no expectation for any check to compare (a competing CONDITIONAL write off our base is
  excluded — see the same-base boundary below). **The direction matters, because the
  reverse is not reachable.** If the unconditional write is admitted first it is recorded
  in the stream's in-flight state, so our later expected-sequence re-attempt is REFUSED;
  and if it has already applied, the moved subject sequence refuses the re-attempt too.
  What is reachable is the other order: our re-attempt is admitted, and the unconditional
  write lands afterwards and overwrites it — the record then holds a body this broker
  never wrote, while the local session believes its own write settled. This is the
  pinned per-subject-CAS
  linearization contract failing (`docs/ARCHITECTURE.md`, "JetStream behaviors this design
  depends on"), and it fails identically for EVERY arbitrating CAS this broker makes: the
  definite-rejection probe's re-attempt of current memory, the repair retry's exact-byte
  re-send, and any ordinary save. What this change contributes is FREQUENCY, not the
  window — the resolver now writes where it previously only read. Closing the window is out
  of reach (production NATS is external, and the only apply-time-rechecked precondition
  compares a stream-wide value), so what `$MQTT_sess` carries instead is a **parent
  pointer** that makes the outcome recognisable. See the next section for exactly how much
  that buys.
- **This broker's original and its re-attempt cannot both commit, and the design no
  longer rests on tolerating it if they did.** Both are broker-authored conditional
  writes off one base, so the same-base boundary below excludes the second. The
  tolerance described here is RETAINED as ordinary defensive depth, and it is NOT
  coverage of the unconditional route: an external replay supplies no second
  acknowledgement for this broker to adopt, so the reasoning below does not
  transfer to it. Both landings would carry IDENTICAL bytes, log order makes the
  re-attempt's sequence the surviving one, and `$MQTT_sess` is `MaxMsgsPer: 1`, so the
  duplicate is discarded on arrival and the end state is one record with those bytes at the
  adopted sequence. The cost is one consumed stream sequence and one extra (idempotent)
  persist notification. No cluster leader-transition test exercises the double commit
  itself — making an accepted-but-unapplied entry survive an election deterministically is
  not something this harness can do — so what is pinned by test is the CONSEQUENCE: two
  identical framed writes both landing leave exactly one record, with the attempt's bytes,
  at the sequence the broker adopted.
- **An ABSENT record is fail-safe too, and one window stays open.** A clustered stream
  checks the expected sequence only before proposing, so a proposal already accepted into
  the log applies even if an exact-sequence delete removed the record in between — an
  absent subject is therefore not proof that the attempt is dead. The resolver arbitrates:
  a re-attempt refused with **10164** (a write for the subject is in process, possibly that
  proposal) leaves the session UNRESOLVED rather than disposing it. A refusal with
  **10071** is classified foreign, and that is the residual: an unconditional foreign
  write carries no expectation for any check to compare, so a body that lands on the
  subject is still read as not-ours.
  (For a competing CONDITIONAL write the
  route is closed — see the same-base boundary below.) Narrowed from "absence is a
  verdict", not closed.


### A definite record-CAS rejection is settled by a probe, with bounded convergence

A rejected session-record CAS says the subject moved, and the only thing that evicts a
displaced session object otherwise is an at-most-once core-NATS persist notification. The
settlement re-attempts the write so a fresh CAS arbitrates ownership (see
`docs/ARCHITECTURE.md`). What it does *not* promise:

- **For an UNBOUND session, convergence is bounded by the pass's SCHEDULING, not by the
  sweep interval alone.** The settlement runs on the next periodic pass that reaches
  the session. That pass is the same serial, unbudgeted walk over every resident session
  that the residency residual above describes: it performs blocking JetStream work per
  candidate that needs it, so a session late in the walk converges after roughly the
  interval PLUS the backlog ahead of it (order N × the JetStream request timeout for N
  candidates doing round trips). A pass budget is a candidate follow-up, the same one the
  residency residual names; until it exists, the honest bound is "the next pass that reaches
  this session", not "one interval".
- **A BOUND session is settled before its next packet is dispatched, and that is narrower
  than "never serves a displaced client".** The gate runs per packet inside `mqttParse`,
  claims the ownership gate as the bound client, and serves only on a landed CAS; every
  other outcome closes the connection — a `0x89` ownership-unsettled ATTEMPT when the
  probe proved the session foreign (it claims no successor, which the probe never
  established; [issue #86](https://github.com/nberlee/mqtt-nats-broker/issues/86)),
  a `0x89` "server busy" attempt when nothing was established, and
  SILENCE when the session was found REBOUND (the displacement owns the notification and
  makes its own attempt; a courtesy packet here would contradict it on the same socket).
  Each of those is
  an attempt rather than a delivered packet: a connection's one server DISCONNECT is claimed
  once (see (10)), the displacement notification is additionally gated on the CONNACK, and
  a write can lose to a concurrent close. A refused ownership claim is retried while this
  connection is still the owner rather than read as a verdict. What that leaves:
  1. **Outbound deliveries continue** to the displaced client until an inbound packet
     triggers the settlement, the periodic backstop pass reaches the session, or the
     connection ends. Closing that needs a delivery-side gate, which nothing here
     provides.
  2. **A silent client with keepalive 0 is never reached by the pre-dispatch gate.** It
     converges at the periodic backstop pass or at unbind. For the gate, the bound is a
     conformant client's PINGREQ — about 1.5 keepalive intervals — and a client that
     promises nothing is owed nothing.
  3. **The packet that races the marker's arming is served.** A rejection that lands after
     a packet's pre-dispatch check is invisible to it; the NEXT packet gates. This is
     inherent to any check-then-dispatch: a barrier synchronised with the arming would
     deadlock, because arming happens inside the save on the dispatch path itself.
  4. **A no-verdict close may drop a connection whose session was still ours.** That is the
     availability side of failing closed. The Will then follows the ordinary close rules,
     which includes the rejected-close Will publication residual below.
  5. **While suspended by an unresolved write of ours, the connection fails closed
     immediately without probing** — no probe is possible — and the teardown follows the
     courtesy write, which is deadline-bounded rather than able to defer the teardown
     indefinitely
     ([issue #39](https://github.com/nberlee/mqtt-nats-broker/issues/39)). That
     0x89 goes through the shared claim like every other
     server DISCONNECT, so a displacement that already notified this connection suppresses
     it and the close is silent.
  6. **The protection is per OWNING broker** (see the last bullet): a session's bound
     split-brain is closed by whichever broker owns that session, and no broker acts on
     another's residents.
  7. **The AT-BASE false foreign verdict is CLOSED at every CAS base, base 0 included;
     one fail-safe residual remains.** The uncertainty resolver does not clear an
     ambiguity on a plain load at the base sequence: it RE-ATTEMPTS the attempt's exact
     bytes, so a late-committing proposal loses that arbitration instead of being read
     later as another owner's record. Every create is conditional
     ([issue #31](https://github.com/nberlee/mqtt-nats-broker/issues/31)),
     so base 0 is settled the same way as any other, and two brokers creating one
     session from nothing are arbitrated rather than one erasing the other.
     That is unqualified for two broker-authored conditional writes — a create is
     conditional too, base 0 meaning *the subject must currently be empty* — see the
     same-base boundary below. What remains is a parentless record arriving by a route no
     CAS excludes (an unconditional write, or an out-of-band deletion then a create),
     which the loser cannot tell from an ordinary takeover; closing that needs a durable
     identity for the empty-subject interval.
     Still open, and NOT covered by the closure:
     - **an absent record whose re-attempt is refused 10071** (nothing in process for the
       subject). That refusal does not prove the ORIGINAL proposal is dead, and an
       unconditional foreign write is excluded by nothing, so a body landing on the
       subject afterwards is still classified foreign — evicting
       the session and closing a live connection before its own write lands. Narrowed
       (10164 defers instead of disposing) rather than closed; see the settlement
       section below. That close reports `0x89`
       ownership-unsettled rather than `0x8E`, and the connection's Will is CONSUMED rather
       than discarded, so a wrongly-classified live connection does not lose its Will and
       is not told to stop reconnecting
       ([issue #86](https://github.com/nberlee/mqtt-nats-broker/issues/86)).
  8. **An ambiguous probe's fail-closed close parks a memory-only teardown**, so a crash
     before resolution loses the parked Will and the original expiry deadline. That is the
     pre-existing parked-teardown exposure, newly reachable from this path.
  9. **The park after an ambiguous probe is not guaranteed.** Between the sentinel return
     and the close bookkeeping, the periodic pass's bound-uncertain resolver can classify
     foreign and dispose first, reaching the owed-Will arm the Will bullet below names.
  10. **At most one server-DISCONNECT ATTEMPT per connection, which is narrower than one
      delivered packet with the right reason.** The second-DISCONNECT class is closed: the
      notification is a per-connection claim (`mqttClaimDisconnectLocked`) shared by all four
      displacement paths, the parse-error footer, the packet-too-large 0x95 and the shutdown
      drain, so no second server DISCONNECT can follow a first on one socket, which is what
      [MQTT-3.14.4-1] forbids. The guarantee is about the COUNT, which is what the claim
      enforces. Every enqueue-path writer consumes it in the
      same `c.mu` critical section as its write; `shutdownDisconnect` is the exception and
      RESERVES it, claiming under the lock and attempting its capped write
      (`writeActionlessFrameBy`) after releasing it.
      What remains:
      - **Zero notifications is a legal outcome.** The displaced arm closes synchronously
        while the displacer notifies asynchronously, so the socket can be gone first; a
        3.1.1 or size-suppressed build never reaches the claim; a connection displaced
        before its own CONNACK is closed silently by design ([MQTT-3.2.0-1]); and the
        shutdown drain can spend its reservation and then write nothing — suppressing a
        competing displacement DISCONNECT — if the process dies or the capped write fails
        after the unlock.
      - **A notification can be dropped for an already-acknowledged client.** The CONNACK
        gate is read under `c.mu` and the flag is stored inside the CONNACK write's own
        critical section, so a notifier entering AFTER that write always sees it. Entering
        BEFORE it, the notifier reads `false` and stays silent, and the client gets a
        success CONNACK followed by a silent close. Nothing can retract bytes or predict a
        future CONNACK, so this ordering is accepted; it is strictly better than the
        pre-CONNACK 0x8E it replaces. Its server-side half — the displaced CONNECT's own
        goroutine continuing until the asynchronous close lands — is unchanged by the claim
        and is arbitrated by the session record's CAS, which rejects every write it still
        attempts once another broker has moved the record.
      - **Which reason wins is race-determined**, so the winning attempt's reason — if it
        is delivered at all — can be stale: a 0x89 "try again later" claimed a moment
        before a real takeover is never corrected to 0x8E: written bytes cannot be retracted.
        A client told 0x89 by mistake reconnects and is handled normally.
      - **Non-DISCONNECT packets can still trail the final DISCONNECT** until the close
        lands — a PINGRESP, or an in-flight PUBLISH from a delivery goroutine — which
        [MQTT-3.14.4-1] also forbids. The reader-owned error DISCONNECTs (the parse-error
        footer and 0x95) seal the output gate in the same write section, so nothing trails
        those; the displacement notifications discussed here are not gated, and closing that
        needs a delivery-side gate, which nothing here provides.
      - **The notification write is deadline-bounded**
        ([issue #39](https://github.com/nberlee/mqtt-nats-broker/issues/39)) and
        the persist
        observation's eviction worker holds no lock across it, but it does still issue
        it inline and it takes `c.mu` to do so, so a stalled client still occupies that
        worker — for a time this design puts **no figure on**, only one a non-reading
        socket can no longer make indefinite. The old overlap with a gate-held probe is
        gone — the worker OBSERVES the gate and defers to a holder — at the price that
        the deferral can lose the eviction (bounded retries, then a refused exit).
      - **In-process, so no wire, stream or record state is involved** (see (6)). Every
        broker is built from this tree (Compatibility boundary), so the claim is not
        qualified by a rollout.
  11. **The gate hold is bounded against non-blocking writers only.** "At most one probe per
      arming, roughly three JetStream timeouts" needs the record fence to reach the waiting
      settlement once its current holder releases. The TRY-BARGE half of that is closed:
      `beginRecordTx` announces itself before it contends on `sess.mu`, and every
      non-blocking acquisition refuses while an announce is outstanding, so sustained
      off-readLoop writer activity can no longer pass the fence between try-callers while
      the settlement starves — at most one already-admitted transaction precedes it.
      What remains open is BLOCKING-vs-BLOCKING: `Cond` gives no FIFO, so a newly arriving
      `beginRecordTx` can win the post-broadcast mutex race against an older waiter, and
      identity churn can starve one waiter indefinitely even at a small constant count. In
      ordinary operation there is at most one blocking caller per session, which is an
      observation about the call sites rather than an enforced invariant; a same-client-ID
      CONNECT can still fail against a starved waiter's gate hold. The remedy also has a
      RECIPROCAL cost, accepted deliberately: while blocking writers keep arriving,
      non-blocking writers can be refused indefinitely, and their retries are event-driven
      (packet tails, redeliveries, later register stores, the periodic pass) rather than
      time-bounded — so a refusal on a session that then goes idle converts an immediate
      persistence into one that waits for the next event. The void-verdict release handoff
      is deferred the same way, which lengthens the memory-only window for a staged
      verdict (the periodic backstop's own attempt defers too; the usual convergence is
      the prioritized transaction's own landed save, since every landed save marshals
      current memory). And the never-expire close stamp, the one non-blocking writer that
      does NOT retry, takes its unordered fallback on more occasions — including with the
      fence FREE but reserved for an announced waiter. Nothing is marshalled at the instant
      of that refusal, but the prioritized writer can open its transaction and marshal
      `DisconnectedAt = 0` before the fallback stamps, so that arm reaches the SAME one-body
      exposure rather than a cost-free state. Waiter priority is a per-broker property of
      an in-process fence, and no wire, stream or record state is involved either way.
  12. **A takeover still mid-flight can have its Will published by this connection's
      close.** The rebound arm applies the takeover's own discard rule as soon as the rebind
      is observable. Before the rebind there is nothing to observe: if the bounded retry
      gives up while the session is still ours (a CONNECT holding the gate for longer than
      the spin, without having rebound yet), the fail-closed close marks the Will owed —
      independently of whether its 0x89 attempt is written at all — and the
      takeover's later discard preserves an owed Will by design. Narrow, and the same
      Will-disposition race
      [issue #42](https://github.com/nberlee/mqtt-nats-broker/issues/42) tracks.
- **Sustained contention holds the object for as long as it lasts.** A readback that finds
  the record at the probe's own base sequence, or that cannot be performed at all,
  establishes nothing, so the marker stays and the object is kept until a later pass — at
  one probe per pass, indefinitely if the contention never clears.
  Reading the base
  sequence as ownership is not available as a shortcut: JetStream returns 10164 while a
  write for the subject is in process, so that read is compatible with the contender
  committing a moment later.
- **A rejected close still publishes its Will, and the settlement cannot retract it.**
  When the ordinary close's disconnect save is CAS-rejected by a remote takeover, the Will
  is published synchronously by that close, before anything has classified the rejection;
  a probe that later proves the session foreign cannot take it back. A CAS rejection is
  contention, not takeover evidence, so discarding the
  Will on one would drop a Will a session that is still ours owes, and parking it is
  memory-only and non-transferable. **Accepted as a residual
  ([issue #42](https://github.com/nberlee/mqtt-nats-broker/issues/42) arm (a), 2026-10-12):**
  a remote takeover racing an ordinary finite close can cause one unwanted immediate Will
  from that close, which subscribers may read as a false offline notification; it is never
  a lost Will, and its scope is that close's publication, not an exactly-once guarantee.
  Retracting it needs a durable Will intent. The periodic pass's bound-foreign disposal
  does not reach the takeover arm
  ([issue #86](https://github.com/nberlee/mqtt-nats-broker/issues/86)).
- **A rejected finite close that crashes before settlement loses its deadline
  ([issue #41](https://github.com/nberlee/mqtt-nats-broker/issues/41),
  accepted as a residual 2026-10-12).** The ordinary close's finite disconnect save, when
  rejected, leaves `disconnectedAt` set in memory only; a landed probe re-saves it, but a
  crash before any settlement write lands leaves the record reading as connected. Such a
  persistent session can survive its original expiry deadline and resume later than the
  client asked; recovery may reconstruct a later deadline (the 15-minute sweep stamps it),
  but no bound measured from the original disconnect is guaranteed, and the sweep's origin
  gate can defer it until the originating broker returns. Reached only by a rejected save
  followed by a crash in that window.
- **A takeover with the notification lost and NO local rejection converges at the
  backstop, not at the probe.** The probe runs only where a rejection armed the marker.
  A resident session that never writes again is re-read by the committed-read backstop
  on the periodic pass (see "a lost observation is no longer lost" above), so its
  convergence is bounded by the next pass that reaches the session, not by a fixed
  interval ([issue #40](https://github.com/nberlee/mqtt-nats-broker/issues/40)).
- **The marker is memory-only.** A crash drops it, which is benign: nothing durable was
  written and the crash removes the object the settlement would have removed.
- **The record arbitrates the last accepted state transition; it is not a liveness
  lease.** A broker that crashes between its accept save and its success CONNACK leaves a
  record that reads as connected with no acknowledged connection behind it, and `Origin`
  is only a configured node name (uniqueness is documented, not enforced). Ownership is
  revalidated by CAS, and no part of this design infers liveness from the record.
- **Protection is PER SESSION, not per account.** No stream, subject, record field,
  header or cross-broker message is added; the probe is an ordinary session save. A
  broker settles the rejections of the sessions IT owns, and the pre-dispatch gate
  protects those sessions — which is the whole account only because every broker runs
  this code (Compatibility boundary). The contender in process is another broker's
  ordinary write either way, which is why the probe retries a CAS instead of trusting a
  read.
- **The never-expire disconnect stamp has outlived its consumer.** It was a Will-fence
  fix: a never-expiring session's close recorded the disconnect time so a later write
  could not read as a live newer connection and cancel an owed delayed Will. That fence
  is GONE — delayed-Will suppression is decided from the Will anchor in the client's
  authority and reads no session record at all — so for a never-expiring session the stamp
  is
  currently inert, every remaining `DisconnectedAt` reader being an expiry path that
  pre-filters on never-expire. The mechanism is retained rather than removed, and this
  entry says so plainly rather than restating a rationale that no longer holds; removing
  it touches the close paths, the rejection probe and waiter priority, and is its own
  change. The description below is of what the code still does. The stamp is taken
  inside a RECORD TRANSACTION when one can be had, which is what orders it: `sess.mu`
  alone leaves a body an off-readLoop writer had already marshalled with
  `DisconnectedAt = 0` free to
  land after the Will's origin sequence is captured, while holding the fence means every
  earlier marshal has completed and advanced the sequence that capture reads. The
  acquisition is NON-BLOCKING, and what a refused acquisition costs is stated exactly: the
  close **still stamps**, unordered, so every marshal from that point on — the rejection probe
  included — carries the disconnect time, and the residual is at most the ONE body already
  marshalled inside an open transaction, which no non-blocking form can order against.
  Refusal has two causes and the same cost. An open (or already-admitted) transaction is
  the case above. WAITER PRIORITY refuses on a FREE fence reserved for an announced
  blocking writer: nothing is open at the refusal, but that writer can take `sess.mu`,
  open its transaction and marshal `DisconnectedAt = 0` before the stamp is taken, so the
  exposure is the same one body rather than none. Because this site does not retry, waiter
  priority gives more occasions of this same residual — not a cost-free arm (residual 11
  above).
  Stamping there is not optional: the probe is a writer this change ADDS, and skipping it
  would leave the probe free to persist current memory with `DisconnectedAt = 0` at a newer
  sequence, which the fence reads as a reconnect. The fence is not WAITED for, because
  waiting bought two defects for one fix — a wait spans the very writer being waited on
  going ambiguous, which makes the close's entry uncertainty check stale, and a park taken
  after a wait timestamps the close up to a JetStream timeout late, re-opening an
  already-elapsed Will Delay for a reconnect to cancel. The in-fence arm additionally
  re-checks that the record state is still resolved and parks the teardown if it is not;
  the refused arm makes no such check, because without the fence there is no sound one
  to make. The field is inert for expiry (every reader pre-filters on never-expire), and
  the pre-existing finite-close window where the purge's own write publishes
  `DisconnectedAt = 0` before the disconnect save corrects it is unchanged — not widened,
  and not bounded in time either, since that corrective save can itself fail and the
  window then lasts until some later settlement succeeds.


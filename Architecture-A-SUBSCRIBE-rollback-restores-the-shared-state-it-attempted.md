## A SUBSCRIBE rollback restores the shared state it attempted

`rollbackSubscribePacket` undoes a SUBSCRIBE whose final record save failed. On its
**definite-failure** arm it puts back `sess.cons`, the delivery subscriptions it closed,
the register nonces it voided and the affine QoS 2 path it unwound — and also
`sess.sharedSubs`, `sess.rapSubs` and `sess.subIDs` for the shared keys it dropped. (The
drain maps are not part of that arm: they are put back at the reset itself, on every arm,
before the rollback's own save.)

**Why the pre-packet snapshot is not the right value.** A shared filter's membership is
persisted **eagerly, per filter, before its group consumer is created**, carrying the
acquisition references its J1 reserved, so a crash finds what to repair and a rollback finds
what to release. That means the packet has already made a separate durable attempt at the
membership under its own record CAS, and the final save's failure did not undo it. Replacing
the live map with the pre-packet snapshot therefore discards state nothing reverted, and the
next routine save from the session — the disconnect stamp, or `clear()`'s teardown — rewrites
the record **without** a member whose acquisition is still listed. That acquisition is not
lost: the packet rollback's own record write
carries a release verdict for every acquisition the attempted membership holds outside the
pre-packet one, and the resume's reconciliation cancels any the ledger lists that the record
does not name. What the restoration below buys is the in-memory truth on the arm where
the compensating write DEFINITELY failed.

The invariant is therefore **the local shared state as it stood immediately before the
packet's compensation** — the same sample `rollbackSharedSub` takes for a single filter,
taken for the packet. It is deliberately **not** a claim that the map equals the record's
`SharedSubs`: a CAS-rejected eager write leaves the session continuing against a record
another broker moved, which is the arbitration question and not this one's. The
restoration improves membership bookkeeping and **binds nothing atomically**.

**Three things are load-bearing.**

- **The capture is filtered by membership and copied.** `rapSubs` and `subIDs` are keyed by
  session key and carry plain filters too, whose state the pre-packet snapshot owns — so
  only the keys the membership names are carried. Copying a whole option map would let a
  plain filter's identifier survive a rollback that removed its subscription.
- **The restoration writes through an alias, and that is safe for a reason.** The reset
  assigns `snap.shared` into `sess.sharedSubs` **by reference**, so the restoration mutates
  the snapshot object. The survivor set is copied off `snap.shared` *before* the reset, and
  the only other reader of it — the "existed before this packet" test inside
  `finishSubscribeRollback` — is reachable only on the confirmed arm and the landed
  continuation, never on the arm that writes. The exclusion is structural, not a matter of
  timing. Do not "simplify" the survivor set to read the live map.
- **The definite arm only.** On an ambiguous rollback the rolled-back record may be exactly
  what is stored and the resolver settles it forward by re-attempting those bytes, so the
  rolled-back view must stand. Restoring there would also write into the map that the
  "existed before" test consults from the resolver, and could leave a raw subscription the
  packet *added* installed as though it predated the packet.

**Ordering.** The restoration runs last in the definite arm, after the affine unwind, so a
shared QoS 2 membership is never in memory without its affine generation — the pairing a
record-shape validator refuses. Both restorations are synchronous and neither saves.

**What it does not cover.** Group durable reclamation across crash windows belongs to the
shared-group lifecycle transfer: a release is a verdict in the record executed against the
group record's count, the closing seals before it releases and releases before the record
goes, and there is no scan. What this section removes is the one window where the broker
*itself* destroyed the membership evidence with a routine save.


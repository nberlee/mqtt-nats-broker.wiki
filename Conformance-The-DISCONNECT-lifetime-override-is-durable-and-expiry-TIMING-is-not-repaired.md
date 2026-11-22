### The DISCONNECT lifetime override is durable, and expiry TIMING is not repaired

[issue #45](https://github.com/nberlee/mqtt-nats-broker/issues/45) makes a v5
DISCONNECT's Session Expiry Interval override durable: `Clean`
and `ExpiryInterval` are written together at the close, carried across every
park, and applied on both discharge branches. Two timing residuals remain, and
neither is the deviation that item closed.

- **This change adds expiry lateness, without a demonstrated sub-second bound.** The
close performs one extra record write on the override path, so every sample taken after
it — the disconnect stamps, the expiry timer — is later than it was. The bound is not
"tens of milliseconds": the record fence's blocking acquisition carries no bounded-wait
guarantee and the JetStream API timeout is five seconds. The close's timer is armed to
the deadline of the stamp it took (`mqttSessionExpiryDeadline`), so the lateness is the
stamp's: **it can be client-visible.** With a one-second interval, a stamp at `t.990`
gives a deadline of `t+2.000` while a delayed stamp at `t+1.010` gives `t+3.000`; a
reconnect at `t+2.500` is overdue under the first and resumable under the second, which
changes Session Present and the restored subscriptions. What holds in the other
direction is only this: **for a fixed interval, delaying these samples cannot make a
computed deadline earlier**, so a Will's `FireAt` — anchored at the untouched close
observation — is never overtaken as a result.
- **Expiry is dated conservatively, a second late at most from the stamp.**
`DisconnectedAt` is a seconds field, so the real disconnect lies in `[stamp, stamp+1)`;
every consumer dates the expiry as stamp + interval + 1 s (`mqttSessionExpiryDeadline`),
the first instant the interval is proven to have elapsed. A session is therefore never
ended early, and it can be resumed with Session Present true up to one second after its
interval elapsed, measured from the sampled stamp; that is the trade, not a claim that
it is harmless. The four consumers that used to derive a deadline able to precede a
capped `FireAt` (the parked action, the resident `overdue` check in
`mqttProcessConnect`, the expiry callback's recheck, and the record-driven sweep) now
derive one that cannot, for the ordinary close whose observation precedes its stamp; the
missing-close- observation fallback is unchanged.
- **A park's disconnect stamp is still dated at the park, not at the close**, so
  a slow ownership-gate spin dates it late. Pre-existing, unchanged, and subsumed
  by the first residual above.


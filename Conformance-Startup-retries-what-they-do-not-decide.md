### Startup retries: what they do not decide

Not an MQTT conformance item; the limits of `docs/ARCHITECTURE.md` "Startup retries"
([issue #177](https://github.com/nberlee/mqtt-nats-broker/issues/177)).

- **A permission denial on a publication is caught by a snapshot.** A denied request
  times out; the initialization attempt fails, and startup ends, when the service
  connection's last error is a permission violation newer than the attempt's baseline at
  the attempt's end. A violation that a later error replaced before the check is missed:
  that request keeps timing out and startup keeps retrying, while the backend's error
  handler has logged the violation as it happened. Denied subscriptions of the manager
  itself are checked synchronously and always end startup.
- **A signal ends startup within one subscription flush,** not instantly: a flush in
  progress (nats.go, up to 10 s) does not observe the cancellation.
- **A request already waiting when `Start` succeeds can report the startup cancellation
  once** if `Start`'s context ended at that moment; the manager's callers treat it as any
  failed request.
- **A failed `Start` waits for the server's whole shutdown lifecycle** before it returns,
  with no bound of its own; the orchestrator's SIGKILL is the final one.


# Rules for delaymesh-delivery

In addition to the [rules of the repository](../AGENTS.md). The design is in the [technical design, sections 10.4 and 10.5](../docs/init/03-technical-design.md#104-投递), the details in the [spec of iteration 09](../docs/specs/m1-core/09-delivery.md).

- **First the permit of the downstream, then the one of the node, then the claim.** `DownstreamQueues` hands out both permits at once, and only to downstreams below their limit. A message that waits is still `pending`.
- **Permits are always returned**, whatever a step throws. `DefaultDeliveryEngine.deliver` returns them in a `finally` block, and `DownstreamQueues` itself if a delivery cannot be started.
- `DueMessage` is compared by identity. After a recovery there may be a newer registration of the same message, which the end of the former delivery must not remove. A delivery of an earlier epoch never blocks its message: `DueMessages.add` replaces it.
- **First remove the registration, then call `TimeWheel.add`.** The time wheel may trigger the message at once, and it would be rejected as a duplicate.
- Look up the time wheel in the `TimeWheelRegistry` each time. Never keep one during a delivery.
- `onDue` runs in the thread of a timer: no storage, no waiting, no calls that can be interrupted.
- **An unknown result is not a failure.** After it, a rejected `complete` counts as written, and a `recover` counts as done. Only `StorageUnavailableException` means that nothing has happened.
- Never call the storage, a sink, a time wheel or the metrics while holding a lock. Do not use `synchronized` around calls that may block, because deliveries run in virtual threads.
- Never interrupt a sink, not even when the node stops.
- Compare times of the storage with the `Clock`. Pauses use the real time, so that they also end when the clock stands still.
- Neither payloads, `sink_config`, responses nor the messages of exceptions get into logs. Use `Failures.withoutMessage`. An error summary only comes from the sink itself.

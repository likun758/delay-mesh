# Rules for delaymesh-router

In addition to the [rules of the repository](../AGENTS.md). The design is in the [technical design, section 10](../docs/init/03-technical-design.md#10-消息流程), the details in the [spec of iteration 08](../docs/specs/m1-core/08-ingress-routing.md).

- **The hash ring selects a time wheel only for a new message.** Afterwards the time wheel is read from `message_id`. Listing other nodes in the order of the ring is not a selection.
- **An unknown result is neither a success nor a failure.** Never create the message in another time wheel then, because this could lead to two messages. Without an idempotency key, `BackgroundCancellation` cancels it; with one, nothing is cancelled, because the caller repeats the request.
- With an idempotency key, create exactly what is registered: the `message_id` and the time of the record, not those of the current request.
- Only the node that has received the request of a client forwards it. `LocalLeader` executes or rejects, and never uses `LeaderClients`.
- First the storage, then the time wheel. After an unknown result the message is scheduled as well.
- Positions on the hash ring, fingerprints and the canonical JSON are the same in all versions. Their tests contain the expected values; never change those.
- `Deadline` decides whether another step may begin. It never interrupts a step.
- Neither payloads, `sink_config` nor addresses of nodes get into logs and errors. The messages of unexpected exceptions may contain them, so only their type and stack trace are logged.
- This module does not depend on Spring.
- Times come from the `Clock`, durations of requests from `nanoTime`. Tests replace both.

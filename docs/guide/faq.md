# Questions and answers

English | [简体中文](faq.zh-CN.md)

## Why did a message arrive twice?

Delivery is at least once. The most frequent reason: the target has processed the message, but its answer took longer than the timeout. DelayMesh cannot know this and sends it again. Failures of nodes and of Redis can cause it, too. The target has to recognize the ID, see [Receive messages](receiving.md#recognize-repetitions).

If the two messages have different IDs, they were submitted twice. Use an [`Idempotency-Key`](idempotency.md).

## Can DelayMesh deliver a message exactly once?

No. If the answer of the target is lost, DelayMesh cannot tell whether the work was done, and has to send the message again. If the target recognizes repetitions, the work is done once nevertheless.

## Why did a message arrive late?

- A delivery has failed and was repeated. Look at `retry_count` and `last_error` of the message.
- A node has failed. Others take over within about 10 seconds, and then deliver what has become due.
- More messages were due at the same time than the target or the nodes can handle. See [Backlog of deliveries](../runbooks/delivery-backlog.md).
- Redis was not available. What became due meanwhile follows afterwards.
- The clocks of the nodes are wrong.

A message is never sent before its time, as far as the clocks of the nodes are right.

## Is the order of messages kept?

No. Two messages with nearly the same time can arrive in any order, and a retry comes later than everything that was due in between. If the order matters, submit the next message when the one before has been processed.

## Can I change a message, or its time?

No. [Cancel it](api.md#cancel-a-message), and submit a new one, with another `Idempotency-Key`.

## Can I wait longer than 30 days?

Not with a single message. Submit one for 30 days from now, and let the target submit the next one. For a date that is far away, keep it in your database, and submit the message when it comes closer.

## Why is a message not found?

- It ended more than 7 days ago, or as long as `DELAYMESH_STATUS_RETENTION` says.
- The ID belongs to another cluster, or is not complete.
- All nodes were stopped for more than 7 days, or Redis has lost data, see [Requirements](../deploy/requirements.md).

A new message can appear in the list of the admin console a moment later. Searching by its ID always works at once.

## Can I see the payload of a message?

No. The API, the admin console and the logs never show it, because it may be confidential. Use `business_tag` to recognize a message, and do not write anything confidential into it.

## What do I do with failed messages?

Find the reason in `last_error`, solve it, and deliver the messages again, in the admin console or with the admin API. This is possible for 7 days by default. See [Many failures](../runbooks/many-failures.md).

## How do I find out what happened to a message?

- The admin console shows its last 20 deliveries, with their times, results and errors.
- Search the logs of all nodes for its ID in the field `message_id`. This also shows on which node it was delivered.
- The log entry of the submission has a `trace_id`. The deliveries have the same value in the field `origin_trace_id`.

## What happens if Redis or ETCD is not available?

| | Submit and cancel | Find | Deliver |
|---|---|---|---|
| Without Redis | Rejected with 503 | Rejected with 503 | Paused, continues by itself |
| Without ETCD | Works | Works | Works, but nobody replaces a node that fails meanwhile |

See the [runbooks](../runbooks/README.md).

## How many messages can DelayMesh handle?

That depends on the nodes, on Redis and on the targets. By default, 500,000 messages can wait in each time wheel, which are 2 million for each node. Redis needs about 2 GB for each million messages with a payload of 1 KB. [Requirements](../deploy/requirements.md) explains how to estimate what you need. Measure it with your own messages before you rely on it.

## Can several applications share a cluster?

Yes, if they trust each other. All tokens of the business API have the same permissions, and whoever knows the ID of a message can find and cancel it. There are no limits for single applications. Otherwise, give each one a cluster of its own; they can use the same Redis and ETCD if `DELAYMESH_CLUSTER_NAME` differs.

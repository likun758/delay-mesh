# Receive messages

English | [简体中文](receiving.zh-CN.md)

What a target has to do:

1. check that the request comes from DelayMesh;
2. **recognize messages that it has processed already**, because delivery is at least once;
3. answer with a status from 200 to 299 when the message has been processed, or stored safely.

This page is about HTTP. For Kafka, see [the end](#kafka).

## What arrives

The body is the payload of the message, byte for byte. These headers are added:

| Header | Content |
|---|---|
| `X-DelayMesh-Message-Id` | The ID of the message. The same for every delivery |
| `X-DelayMesh-Attempt` | The number of this delivery, starting at 1 |
| `X-DelayMesh-Deliver-At` | When the message was due, in Unix milliseconds |
| `X-DelayMesh-Timestamp` | When this request was sent, in Unix milliseconds |
| `X-DelayMesh-Signature` | The signature, if the operator has set `DELAYMESH_SINK_SIGNING_KEY` |
| `traceparent` | The context for tracing, in the W3C format |

## Recognize repetitions

A message arrives again if

- the target has processed it, but its answer came too late or was lost;
- a node failed during the delivery, and another one repeats it;
- Redis has failed over to a replica and lost the last few changes;
- an administrator delivers a failed message again.

**Use `X-DelayMesh-Message-Id`, not `X-DelayMesh-Attempt`.** The number does not tell whether an earlier delivery has been processed, and the second request can even arrive before the first one has ended.

The reliable way is a table in your database with the ID as its unique key:

1. begin a transaction, and insert the ID;
2. if the ID exists already, answer with 200 and do nothing else;
3. otherwise do the work in the same transaction, commit it, and answer with 200.

If the work fails, the ID disappears with the transaction, and the next delivery can succeed. If you wrote the ID before the work and outside of the transaction, a crash in between would lose the message.

- Keep the IDs for longer than failed messages can be delivered again. With the default of 7 days for `DELAYMESH_STATUS_RETENTION`, 8 days are enough if a failed message is delivered again at most once. Each time it fails again, another 7 days begin, so keep the IDs longer if this can happen repeatedly.
- Also check whether the action is still wanted, for example whether the order is still unpaid.
- Two submissions without an [`Idempotency-Key`](idempotency.md) are two messages with different IDs.

## Answer

| Answer | What DelayMesh does |
|---|---|
| 200 to 299 | The message is delivered |
| 408, 429, 500 to 599, no answer in time, or a lost connection | Tries again, [up to 5 times within about 16 minutes](api.md#what-happens-when-a-message-is-due) |
| Everything else | The message has failed for good. It is not repeated |

- **Do not answer with 400, 401 or 404 for problems that will pass**, such as a database that is not available. Use 503.
- Answer within the timeout, 5 seconds by default. If the work takes longer, store the message first, answer, and do the work afterwards. The timeout can be raised to 30 seconds with [`timeout_ms`](sinks.md#http).
- Repeated messages also get 200. Any other answer would only lead to more repetitions.
- The content of the answer is ignored.

## Check the signature

Without a check, everybody who can reach the target can send it messages. If the operator has set `DELAYMESH_SINK_SIGNING_KEY`, each request contains

```text
X-DelayMesh-Signature: v1=<HMAC-SHA256 of "<message ID>.<timestamp>.<body>" in lowercase hexadecimal>
```

- Calculate it from the bytes of the body as they have arrived, before anything parses them.
- Compare the two values in constant time.
- Reject requests whose timestamp differs from your clock by more than 5 minutes. Otherwise, somebody could send a request again that they have seen. The clocks have to be right for this.
- Every delivery has a timestamp and a signature of its own, also a retry after 8 minutes.

**A rejection with 401 is final for the message.** If the key is wrong or a clock is not right, all messages fail at once. After you have corrected this, [deliver them again](../runbooks/many-failures.md). How to change the key without such failures is described in [Security](../deploy/security.md).

## A complete receiver

Save this as `receiver.mjs`. It needs Node.js and nothing else.

```js
import { createHmac, timingSafeEqual } from 'node:crypto';
import { createServer } from 'node:http';

const { PORT, SIGNING_KEY } = process.env;
if (!PORT || !SIGNING_KEY) {
  throw new Error('PORT and SIGNING_KEY are required');
}
const MAX_BODY = 64 * 1024;
const MAX_DIFFERENCE = 5 * 60 * 1000;

// Only for this example: use a table with a unique key instead, which survives a restart.
const processed = new Set();

function isSigned(id, timestamp, signature, body) {
  const expected = Buffer.from(
    'v1=' + createHmac('sha256', SIGNING_KEY).update(`${id}.${timestamp}.`).update(body).digest('hex'),
  );
  const actual = Buffer.from(signature);
  return actual.length === expected.length && timingSafeEqual(actual, expected);
}

function handle(headers, body) {
  const id = headers['x-delaymesh-message-id'] ?? '';
  const timestamp = headers['x-delaymesh-timestamp'] ?? '';
  const signature = headers['x-delaymesh-signature'] ?? '';
  if (!id || !/^[0-9]+$/.test(timestamp) || !isSigned(id, timestamp, signature, body)) {
    return 401;
  }
  if (Math.abs(Date.now() - Number(timestamp)) > MAX_DIFFERENCE) {
    return 401;
  }
  if (!processed.has(id)) {
    try {
      // Do the work here.
      console.log(`processed ${id}`);
    } catch (error) {
      // The ID is not remembered, so that the next delivery can succeed.
      console.error(`failed ${id}`, error);
      return 503;
    }
    processed.add(id);
  }
  return 200;
}

createServer(async (request, response) => {
  const chunks = [];
  let size = 0;
  try {
    for await (const chunk of request) {
      size += chunk.length;
      if (size > MAX_BODY) {
        response.writeHead(413, { Connection: 'close' }).end();
        return;
      }
      chunks.push(chunk);
    }
  } catch {
    // The connection was lost, so nobody waits for an answer.
    return;
  }
  response.writeHead(handle(request.headers, Buffer.concat(chunks))).end();
}).listen(Number(PORT), () => console.log(`listening on port ${PORT}`));
```

The check and the work must not be interrupted by a second delivery of the same message. This is the case here because the work has no `await`. If yours is asynchronous, a second request can arrive between `has` and `add`: use the table and the transaction from [above](#recognize-repetitions).

Start it:

```console
PORT=8090 SIGNING_KEY=example-signing-key node receiver.mjs
```

In another terminal, send it a signed request twice. It answers with 200 both times, but prints `processed 3-7` only once:

```console
timestamp=$(date +%s)000
body='{"order":1}'
signature=$(printf '%s' "3-7.$timestamp.$body" | openssl dgst -sha256 -hmac example-signing-key | sed 's/^.*= *//')
for attempt in 1 2; do
  curl -sS -o /dev/null -w '%{http_code}\n' http://127.0.0.1:8090/orders \
    -H 'X-DelayMesh-Message-Id: 3-7' \
    -H "X-DelayMesh-Attempt: $attempt" \
    -H "X-DelayMesh-Timestamp: $timestamp" \
    -H "X-DelayMesh-Signature: v1=$signature" \
    -d "$body"
done
```

To receive real messages, start the nodes with the same key, and allow the address of the receiver, see [Security](../deploy/security.md).

## Kafka

A consumer has to recognize repetitions in the same way. The ID is in the header `delaymesh-message-id` of the record, and the number of the delivery in `delaymesh-attempt`. The ID is also the key of the record, unless the message names another one.

There is no signature. Use the permissions of Kafka to decide who can write to the topic.

DelayMesh only knows that Kafka has the record. The message is `delivered` then, whatever the consumer does with it.

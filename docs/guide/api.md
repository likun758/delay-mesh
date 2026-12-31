# API

English | [简体中文](api.zh-CN.md)

Submit a message, look at its state, and cancel it. Every node accepts every request.

> **Messages are delivered at least once.** A target can get the same message more than once, for example after the failure of a node. It has to recognize a message that it has processed already by its ID, see [Receive messages](receiving.md).

The [introduction](README.md) explains the variables in the commands. If DelayMesh has been configured with tokens, every request needs the header `Authorization: Bearer <token>`.

## Submit a message

This message is due in 3 seconds. The payload is `{"order":1}` in Base64.

```bash
message_id=$(curl -fsS "$DELAYMESH_URL/api/v1/messages" \
  -H "Authorization: Bearer $DELAYMESH_TOKEN" \
  -H 'Content-Type: application/json' \
  -d '{
    "delay_seconds": 3,
    "sink_type": "http",
    "sink_config": {"url": "http://echo/orders"},
    "payload": "eyJvcmRlciI6MX0=",
    "business_tag": "order-timeout"
  }' | jq -r '.message_id')
echo "$message_id"
```

| Field | | Meaning |
|---|---|---|
| `delay_seconds` | One of the two | How long to wait, 1 to 2,592,000 seconds, which are 30 days |
| `deliver_at` | One of the two | When to deliver the message, in Unix milliseconds, 1 second to 30 days from now |
| `sink_type` | Required | The kind of target: `http`, `kafka` or the type of a [plugin](plugins.md) |
| `sink_config` | Required | Where and how to send the message, see [Sinks](sinks.md). At most 16 KB |
| `payload` | Optional | The content in standard Base64 with padding, at most 64 KB after decoding. DelayMesh does not interpret it |
| `business_tag` | Optional | A tag of your own to find messages in the admin console, 1 to 128 characters |

The answer has the status 201. **The message has been stored when you get it.** Keep the `message_id`: you need it to find or cancel the message.

```json
{
  "message_id": "3-318226432081920",
  "status": "pending",
  "deliver_at": 1798000003000
}
```

- The ID is a text without a meaning. Do not take it apart.
- Unknown fields are rejected, and so are numbers in quotation marks.
- The whole request can have up to 128 KB.
- To be able to repeat the request safely, send an `Idempotency-Key`, see [Idempotent submissions](idempotency.md).

## Find a message

Wait until the message has been delivered, and look at it:

```bash
sleep 8
curl -fsS -H "Authorization: Bearer $DELAYMESH_TOKEN" \
  "$DELAYMESH_URL/api/v1/messages/$message_id" | jq .
```

```json
{
  "message_id": "3-318226432081920",
  "status": "delivered",
  "sink_type": "http",
  "business_tag": "order-timeout",
  "created_at": 1798000000000,
  "deliver_at": 1798000003000,
  "next_attempt_at": 1798000003000,
  "delivered_at": 1798000003021,
  "retry_count": 0,
  "last_error": null
}
```

| `status` | Meaning | What can follow |
|---|---|---|
| `pending` | Waits until it is due, or for the next retry | `delivering`, `cancelled` |
| `delivering` | Is being delivered right now | `delivered`, `failed`, or `pending` before a retry |
| `delivered` | The target has accepted it | Nothing |
| `failed` | The target has refused it for good, or all retries have failed | An administrator can deliver it again, see [Many failures](../runbooks/many-failures.md) |
| `cancelled` | Was cancelled before a delivery | Nothing |

- `next_attempt_at` is the time of the next delivery, which only differs from `deliver_at` after a failure.
- `retry_count` does not include the first delivery. `last_error` is a summary of the last failure, see [Sinks](sinks.md).
- The payload and `sink_config` are never returned.
- Delivered, failed and cancelled messages can be found for 7 days, or as long as `DELAYMESH_STATUS_RETENTION` says. Afterwards, the answer is 404.

## Cancel a message

```bash
message_id=$(curl -fsS "$DELAYMESH_URL/api/v1/messages" \
  -H "Authorization: Bearer $DELAYMESH_TOKEN" \
  -H 'Content-Type: application/json' \
  -d '{
    "delay_seconds": 1800,
    "sink_type": "http",
    "sink_config": {"url": "http://echo/orders"},
    "payload": "eyJvcmRlciI6Mn0="
  }' | jq -r '.message_id')
curl -fsS -X DELETE -H "Authorization: Bearer $DELAYMESH_TOKEN" \
  "$DELAYMESH_URL/api/v1/messages/$message_id" | jq .
```

The answer is the message with the status `cancelled`. It will not be sent any more.

- Only a message with the status `pending` can be cancelled, including one that waits for a retry. Otherwise, the answer is 409 with the code `MESSAGE_STATE_CONFLICT`.
- **The target may have got it already**: if an earlier delivery has failed without an answer, or was interrupted, the message may have arrived nevertheless. The target should therefore check whether the action is still wanted, for example whether the order is still unpaid.
- A message cannot be changed. Cancel it, and submit a new one.

## What happens when a message is due

DelayMesh sends it to its target. If this fails for a reason that may pass, it tries again up to 5 times:

| Retry | 1 | 2 | 3 | 4 | 5 |
|---|---|---|---|---|---|
| Time since the end of the delivery before | 30 seconds | 1 minute | 2 minutes | 4 minutes | 8 minutes |

Each time differs randomly by up to 20 %, so that not all messages come back at the same moment. After the last retry, about 16 minutes after the first delivery, the message is `failed`. It becomes `failed` at once if the target refuses it for good, for example with the HTTP status 400. [Sinks](sinks.md) contains the complete list.

## Errors

Every error has the same form. Your program should decide by `code`. `message` is for people and can change. `request_id` is also in the header `X-Request-Id` of every answer; write it to your log.

```json
{
  "code": "INVALID_DELIVER_AT",
  "message": "deliver_at must be between 1 second and 30 days from now",
  "request_id": "7c1f0f5e2b3a4d18"
}
```

| Status | `code` | Meaning | What to do |
|---|---|---|---|
| 400 | `INVALID_ARGUMENT` | A field or a header is missing or wrong, or no node has a sink of this type. Also with the status 404 for a path that does not exist, 405 for a wrong method, and 415 if the content type is not `application/json` | Correct the request |
| 400 | `INVALID_DELIVER_AT` | The time is less than 1 second or more than 30 days away | Correct the time, and check your clock |
| 400 | `INVALID_SINK_CONFIG` | `sink_config` does not fit the sink. `message` names the field | Correct the request |
| 400 | `SINK_TARGET_NOT_ALLOWED` | DelayMesh must not send anything to this target | Ask the operator to allow it, see [Security](../deploy/security.md) |
| 400 | `INVALID_CURSOR` | Only in the admin API: the cursor does not belong to this list | Begin with the first page |
| 401 | `UNAUTHORIZED` | The token is missing or wrong. The tokens of the business API and the admin API are different ones | Use the right token |
| 404 | `MESSAGE_NOT_FOUND` | The message does not exist, or it ended so long ago that it has been deleted | Check the ID |
| 409 | `MESSAGE_STATE_CONFLICT` | The message cannot be cancelled, or not be delivered again, in its current status. `message` contains the status if you wanted to cancel it | Look at the message |
| 409 | `NODE_COUNT_MISMATCH` | Only in the admin API: the number of nodes is not the expected one | See [Scaling](../runbooks/scaling.md) |
| 413 | `PAYLOAD_TOO_LARGE` | The payload has more than 64 KB, or the request more than 128 KB | Store the content elsewhere, and send its address |
| 422 | `IDEMPOTENCY_KEY_REUSED` | The `Idempotency-Key` has been used for a different request | Use another key, see [Idempotent submissions](idempotency.md) |
| 500 | `INTERNAL_ERROR` | An unexpected error. It is not known whether the request took effect | Repeat it like a request without an answer. If it happens again, give the `request_id` to the operator |
| 503 | `STORAGE_UNAVAILABLE` | Redis is not available. **The message may have been stored nevertheless** | Repeat the request with the same `Idempotency-Key` |
| 503 | `LEADER_UNAVAILABLE` | The node that is responsible has failed, and another one is taking over. The message has not been stored or cancelled | Repeat the request, usually successful after 10 seconds |
| 503 | `NODE_NOT_READY` | The node is starting, stopping or has too many requests. It has not processed the request | Repeat the request, if possible with another node |
| 503 | `CAPACITY_EXCEEDED` | Too many messages are waiting. The message has not been stored | Repeat the request later. The operator has to add capacity, see [Scaling](../runbooks/scaling.md) |

New codes can be added. Treat an unknown one according to its HTTP status.

## When to repeat a request

| Result | Repeat it? |
|---|---|
| No answer, or a lost connection | Yes. It may have taken effect |
| 503 | Yes. The header `Retry-After` contains the shortest time to wait, in seconds |
| 500 | Yes, but only a few times |
| Everything else from 400 to 499 | No. The same request gets the same answer |

- **Send an `Idempotency-Key` with every submission that you may repeat.** Otherwise, a repetition can create a second message.
- Wait longer after each attempt, for example 1, 2, 4 and 8 seconds, and add a random part.
- A request can take up to 10 seconds while a part of the cluster has failed. Set the timeout of your client to more than that, for example 15 seconds.
- Decide what happens if all attempts fail. For example, write the submission to your database first, and mark it when it has succeeded.
- You can repeat a cancellation as well. If the first one was successful, the answer is 409, and the message has the status `cancelled`.

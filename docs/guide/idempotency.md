# Idempotent submissions

English | [简体中文](idempotency.zh-CN.md)

If a submission gets no answer, nobody knows whether the message has been stored. If you repeat it, there may be two messages; if you do not, there may be none. With an `Idempotency-Key`, you can repeat it as often as you like and get **one** message.

This is only about submitting. The message itself is still delivered at least once, so [the target has to recognize repetitions](receiving.md) as well.

## Submit with a key

The header `Idempotency-Key` contains a text of your own that identifies the action. This sends the same request twice:

```bash
key="order-timeout:$(date +%s)"
body='{
  "delay_seconds": 60,
  "sink_type": "http",
  "sink_config": {"url": "http://echo/orders"},
  "payload": "eyJvcmRlciI6MX0="
}'
for attempt in 1 2; do
  curl -sS -w '\nstatus %{http_code}\n' "$DELAYMESH_URL/api/v1/messages" \
    -H "Authorization: Bearer $DELAYMESH_TOKEN" \
    -H 'Content-Type: application/json' \
    -H "Idempotency-Key: $key" \
    -d "$body"
done
```

Both answers contain the same `message_id` and the same `deliver_at`. The first one has the status 201, the second one 200:

```text
{"message_id":"7-318226432081920","status":"pending","deliver_at":1798000060000}
status 201
{"message_id":"7-318226432081920","status":"pending","deliver_at":1798000060000}
status 200
```

A repetition does not start the delay again.

## Choose a key

- Use something that belongs to the action and does not change when the program starts again, such as `order-timeout:12345`. A random value only helps if you store it before the first attempt.
- All applications share the keys of a cluster. Begin them with the name of the application or of the purpose.
- A key has 1 to 128 visible ASCII characters without spaces.
- Do not write secrets or personal data into a key.

## What a repeated request returns

| Situation | Answer |
|---|---|
| The message exists | 200 with the message and its current status, also if it has been delivered, has failed or was cancelled |
| The first request was interrupted before the message was created | 201. It is created now with the time of the first request. If that has passed, it is delivered at once |
| The request has another content | 422 with the code `IDEMPOTENCY_KEY_REUSED`. Nothing is created |
| The key has expired | 201 with a new message |

**The content must be the same.** DelayMesh compares the time, `sink_type`, `sink_config`, `payload` and `business_tag` as you have sent them. If you calculate `deliver_at` anew for each attempt, it differs, and you get 422. Calculate it once, or use `delay_seconds`:

```bash
curl -sS -w '\nstatus %{http_code}\n' "$DELAYMESH_URL/api/v1/messages" \
  -H "Authorization: Bearer $DELAYMESH_TOKEN" \
  -H 'Content-Type: application/json' \
  -H "Idempotency-Key: $key" \
  -d "$(printf '%s' "$body" | jq '.delay_seconds = 61')"
```

## When the result is not known

This is the case if there is no answer, the connection is lost, or the answer is 500 or 503 with the code `STORAGE_UNAVAILABLE`.

**With a key**: repeat the request with the same key and the same content until you get a clear answer:

- 200 or 201: the message exists.
- 400 to 499: stop, the same request will not succeed. With `deliver_at`, `INVALID_DELIVER_AT` can also mean that the time has passed meanwhile. The key is not registered then, so no message was created by the attempts before. Decide whether you still want the action, and submit it with a new time. (If a gateway in front of DelayMesh answers with 429, repeat it.)

The pauses are described in [API](api.md#when-to-repeat-a-request). `curl` 7.71 or newer can do it by itself, also after a lost connection:

```bash
curl -sS --retry 5 --retry-all-errors --max-time 15 "$DELAYMESH_URL/api/v1/messages" \
  -H "Authorization: Bearer $DELAYMESH_TOKEN" \
  -H 'Content-Type: application/json' \
  -H "Idempotency-Key: $key" \
  -d "$body" | jq .
```

If there were several attempts, the last object is the result. Do not add `-f` here: together with `--retry-all-errors`, `curl` would also repeat answers from 400 to 499.

If you give up instead, the message may be delivered. If you do not want that, submit it once more with the same key to get its `message_id`, and cancel it.

**Without a key**: DelayMesh tries to cancel a message whose request has ended with an unknown result, but this can fail as well. If you repeat the request, there can be two messages with different IDs, and the target cannot recognize them as the same one by their ID. Compare something in the payload then, such as the number of the order.

## How long a key is remembered

Until the message was due, plus 7 days or what `DELAYMESH_STATUS_RETENTION` says. For a message with a delay of 30 minutes, this is a little more than 7 days. After that, the same key creates a new message.

- **A cancelled message keeps its key.** To submit the action again, use another key, for example with a number at the end: `order-timeout:12345:2`.
- If the master of Redis fails, the last few keys can be lost with it. A repetition then creates a second message. See [Requirements](../deploy/requirements.md).

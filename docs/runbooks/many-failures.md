# Many failures

English | [简体中文](many-failures.zh-CN.md)

Messages have the status `failed`: the target has refused them, or all retries have failed. DelayMesh does not deliver them any more by itself. Remove the cause, then deliver them again. **This is possible for 7 days**, or as long as `DELAYMESH_STATUS_RETENTION` says.

## Symptoms and alerts

- The alert `DelayMeshDeliveriesFailing` fires: more than 5 % of the messages that ended in the last 10 minutes have failed.
- The admin console shows many messages with the status `failed`.
- The logs contain the event `delivery.failed` with an `error_code`.

## Impact

- The targets have not processed these messages. A target may have processed some of them nevertheless, if only its answer was lost.
- Other messages are not concerned.
- After 7 days, failed messages are deleted.

## How to confirm

This counts the failed messages that were due in the last 24 hours, up to 10,000, by sink, `business_tag` and error:

```bash
to=$((($(date +%s) + 60) * 1000))
failed=$(
  cursor=
  for _ in $(seq 100); do
    page=$(curl -fsS -H "Authorization: Bearer $DELAYMESH_ADMIN_TOKEN" \
      "$DELAYMESH_ADMIN_URL/admin/v1/messages?status=failed&from=$((to - 86400000))&to=$to&limit=100$cursor")
    echo "$page" | jq -c '.items[]'
    cursor=$(echo "$page" | jq -r 'if .has_more then "&cursor=" + (.next_cursor | @uri) else "" end')
    if [ -z "$cursor" ]; then break; fi
  done
)
echo "$failed" | jq -rs 'group_by([.sink_type, .business_tag, .last_error])[]
  | "\(length)  \(.[0].sink_type)  \(.[0].business_tag // "-")  \(.[0].last_error)  for example \(.[0].message_id)"'
echo "$failed" | jq -es 'length > 10'
```

`true`: more than 10 messages have failed. The lines before show the errors with an example of each.

## What to do

**Do not do this:**

- Do not deliver the messages again before the cause is removed. They fail again, and the target gets even more requests.
- Do not submit them again as new messages. They would have new IDs, and the target could not recognize those that it has processed already.
- Do not wait too long. After 7 days, they are gone.

**1. Find the cause.** The error begins with a code:

| Error | Usual cause | What to do |
|---|---|---|
| `HTTP_400: ...`, `HTTP_404: ...`, `HTTP_422: ...` | The target does not understand the request, or the URL is wrong | Correct the target. A wrong URL or payload cannot be changed: see below |
| `HTTP_401: ...`, `HTTP_403: ...` | A wrong signing key, a clock that is not right, or credentials that have expired | Correct the key or the clock. Credentials in `sink_config` cannot be changed: see below |
| `HTTP_301: ...`, `HTTP_308: ...` | The URL has moved. DelayMesh does not follow redirects | Let the old URL work again, or see below |
| `HTTP_500: ...`, `HTTP_503: ...`, `HTTP_TIMEOUT: ...`, `HTTP_CONNECT_FAILED: ...` | The target was not available for about 16 minutes | Restore the target |
| `HTTP_DNS_FAILED: ...`, `HTTP_TLS_FAILED: ...` | DNS, or a certificate that has expired | Correct it |
| `SINK_TARGET_NOT_ALLOWED: ...` | The target is not in the list of allowed ones any more | Correct `DELAYMESH_SINK_HTTP_ALLOWED_HOSTS` or `DELAYMESH_SINK_KAFKA_ALLOWED_BOOTSTRAP` on all nodes |
| `KAFKA_AUTH_FAILED: ...`, `KAFKA_INVALID_RECORD: ...` | The login or the permissions, or a limit of the topic | Correct it in Kafka |
| SINK_NOT_INSTALLED | A plugin is missing on a node | Install it on all nodes |

[Sinks](../guide/sinks.md#errors-of-deliveries) explains all codes. The admin console shows each delivery of a message.

**2. Collect the messages.** Do this when the cause is removed. To choose only some, set `error` to the beginning of their error, such as `HTTP_503`, or `tag` to their `business_tag`. If you leave them empty, all failed messages of the last 24 hours are chosen. For older ones, change `from`, at most 7 days before `to`. The time range ends a minute in the future, so that a small difference between the clocks does not leave out any message.

```bash
error=
tag=
to=$((($(date +%s) + 60) * 1000))
from=$((to - 86400000))
ids=$(mktemp)
cursor=
while :; do
  page=$(curl -fsS -H "Authorization: Bearer $DELAYMESH_ADMIN_TOKEN" \
    "$DELAYMESH_ADMIN_URL/admin/v1/messages?status=failed&from=$from&to=$to&limit=100$cursor")
  echo "$page" | jq -r --arg error "$error" --arg tag "$tag" '.items[]
    | select((.last_error // "" | startswith($error)) and ($tag == "" or .business_tag == $tag))
    | .message_id' >> "$ids"
  cursor=$(echo "$page" | jq -r 'if .has_more then "&cursor=" + (.next_cursor | @uri) else "" end')
  if [ -z "$cursor" ]; then break; fi
done
echo "messages: $(($(wc -l < "$ids")))"
```

If the number is 0, there is nothing to deliver again.

**3. Try it with one message.** This delivers the first one again, and waits up to a minute:

```bash
redeliver() {
  curl -fsS "$DELAYMESH_ADMIN_URL/admin/v1/messages/redeliver" \
    -H "Authorization: Bearer $DELAYMESH_ADMIN_TOKEN" \
    -H 'Content-Type: application/json' -d "$1"
}
first=$(head -n 1 "$ids")
redeliver "$(jq -nc --arg id "$first" '{message_ids: [$id]}')" | jq -c .
for _ in $(seq 30); do
  sleep 2
  message=$(curl -fsS -H "Authorization: Bearer $DELAYMESH_ADMIN_TOKEN" \
    "$DELAYMESH_ADMIN_URL/admin/v1/messages/$first" | jq -c '.message')
  if echo "$message" | jq -e '.status == "delivered" or .status == "failed"' > /dev/null; then break; fi
done
echo "$message" | jq -e '{status, last_error}, .status == "delivered"'
```

**Continue only if this ends with `true`.** Otherwise, `last_error` shows that the cause is still there.

**4. Deliver the others again**, 100 at a time with a pause of a second. Make the pause longer if the target is weak.

```bash
tail -n +2 "$ids" |
  jq -Rnc '[inputs] as $all | range(0; $all | length; 100) | {message_ids: $all[. : . + 100]}' |
  while read -r batch; do
    redeliver "$batch" | jq -c '.results | group_by([.result, .error_code])[]
      | {result: .[0].result, error_code: .[0].error_code, count: length}'
    sleep 1
  done
rm "$ids"
```

Each message starts from the beginning, with all of its retries. If some were rejected with `LEADER_UNAVAILABLE`, `STORAGE_UNAVAILABLE` or `CAPACITY_EXCEEDED`, repeat steps 2 to 4 after a minute. `MESSAGE_STATE_CONFLICT` means that somebody else has delivered the message again already.

**If the message itself is wrong**, such as its URL, its credentials or its payload, it can never succeed. Let the application submit a corrected message with a new `Idempotency-Key`. The failed one disappears after 7 days.

## How to confirm the recovery

```bash
to=$((($(date +%s) + 60) * 1000))
cursor=
failed=0
for _ in $(seq 100); do
  page=$(curl -fsS -H "Authorization: Bearer $DELAYMESH_ADMIN_TOKEN" \
    "$DELAYMESH_ADMIN_URL/admin/v1/messages?status=failed&from=$((to - 86400000))&to=$to&limit=100$cursor")
  failed=$((failed + $(echo "$page" | jq '.items | length')))
  cursor=$(echo "$page" | jq -r 'if .has_more then "&cursor=" + (.next_cursor | @uri) else "" end')
  if [ -z "$cursor" ]; then break; fi
done
echo "failed: $failed"
jq -ne --argjson failed "$failed" '$failed == 0'
```

`true`: no message of the last 24 hours is `failed`. If you had to leave some, the result stays `false`. Then check that the number does not grow.

A message that fails again can need about 16 minutes for it. Repeat the check after that time.

## Prevention

- Let targets answer with 503 instead of 400, 401 or 404 for problems that will pass, see [Receive messages](../guide/receiving.md#answer).
- Change signing keys and credentials without a gap, see [Security](../deploy/security.md).
- Test a new target with a single message first.
- If the targets can be away for longer than 16 minutes, agree on who delivers failed messages again, and within which time.

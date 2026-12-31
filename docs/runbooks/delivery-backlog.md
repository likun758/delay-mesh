# Backlog of deliveries

English | [简体中文](delivery-backlog.zh-CN.md)

Messages are due, but have not been delivered. No message is lost by this. First find out which of three causes it is: a slow or failing target, too many messages at the same time, or nodes that are too busy.

## Symptoms and alerts

- The alert `DelayMeshDeliveryLate` fires: more than 1 % of the first deliveries begin over 5 seconds late.
- Targets get messages late, or no messages.
- The metric `delaymesh_delivery_waiting` grows and does not go back to 0.

If `DelayMeshRedisUnavailable` or `DelayMeshFrequentFailovers` fires too, begin with [Redis is not available](redis-unavailable.md) or [Frequent changes of the Leader](leader-changes.md). The backlog is only a consequence then.

## Impact

- Messages arrive late, but at least once.
- One slow target hardly delays the others: each node sends up to 200 messages at a time to the same target, and 1,000 to all together. Several slow targets can use up these 1,000, and then everything is late.
- If a target stays unavailable for about 16 minutes, its messages have used all of their retries and become `failed`, see [Many failures](many-failures.md).

## How to confirm

This counts messages that were due between 30 seconds and one hour ago and have not ended yet. It examines up to 2,000 of them.

```bash
now=$(($(date +%s) * 1000))
late=$(
  for status in pending delivering; do
    cursor=
    for _ in $(seq 10); do
      page=$(curl -fsS -H "Authorization: Bearer $DELAYMESH_ADMIN_TOKEN" \
        "$DELAYMESH_ADMIN_URL/admin/v1/messages?status=$status&from=$((now - 3600000))&to=$((now - 30000))&limit=100$cursor")
      echo "$page" | jq -c '.items[]'
      cursor=$(echo "$page" | jq -r 'if .has_more then "&cursor=" + (.next_cursor | @uri) else "" end')
      if [ -z "$cursor" ]; then break; fi
    done
  done
)
echo "$late" | jq -rs --argjson now "$now" '
  group_by([.sink_type, .business_tag, .status, .next_attempt_at > $now, .last_error])[]
  | "\(length)  \(.[0].sink_type)  \(.[0].business_tag // "-")  \(
      if .[0].status == "delivering" then "being delivered"
      elif .[0].next_attempt_at > $now then "waits for a retry"
      else "waits for its turn" end)  \(.[0].last_error // "-")"'
echo "$late" | jq -es 'length > 20'
```

`true`: more than 20 messages are late. The lines before show how many, with their sink, their `business_tag`, what they wait for, and their last error. If your cluster always has some retries, compare the number with a normal day.

These are the deliveries on this node, by sink. Look at each node:

```bash
curl -fsS "$DELAYMESH_ADMIN_URL/metrics" |
  awk '/^delaymesh_delivery_(waiting|inflight)[{ ]/ || /^delaymesh_delivery_duration_seconds_(sum|count)[{ ]/'
```

| What you see | Cause |
|---|---|
| Most messages wait for a retry or are being delivered, often with an error such as `HTTP_TIMEOUT: ...` or `HTTP_503: ...` | **The target is slow or fails** |
| Many wait for their turn, `delaymesh_delivery_inflight` is near 200 or 1,000, and the target answers quickly. It began at a certain time, such as a full hour | **Too many messages are due at the same time** |
| Many wait for their turn, `delaymesh_delivery_inflight` is low, and the CPU of the nodes is busy | **The nodes have too little capacity** |

The average duration of a delivery is `sum` divided by `count`, in seconds.

## What to do

**Do not do this:**

- Do not restart the nodes. It does not make deliveries faster, and those that are running may be repeated.
- Do not raise the limits while the target is slow. It would get even more requests at the same time.
- Do not submit the messages again. They would arrive twice.

**The target is slow or fails**: repair the target, or give it more capacity. The messages follow by themselves, each at its next retry, which is at most about 10 minutes away. If its answers take longer than `timeout_ms`, let it store the message first and do the work afterwards, see [Receive messages](../guide/receiving.md#answer).

**Too many messages are due at the same time**: wait, if the number gets smaller. If the target can handle more, raise `DELAYMESH_DELIVERY_MAX_INFLIGHT_PER_DESTINATION`, and `DELAYMESH_DELIVERY_MAX_INFLIGHT` if the sum is reached, and restart the nodes [one after the other](../deploy/operations.md).

**The nodes have too little capacity**: add CPU or nodes, see [Scaling](scaling.md). New nodes take over existing time wheels, so this also helps with the messages that wait already.

Look at the pending messages of the time wheels to see whether the load is spread evenly:

```bash
curl -fsS -H "Authorization: Bearer $DELAYMESH_ADMIN_TOKEN" "$DELAYMESH_ADMIN_URL/admin/v1/timewheels" |
  jq -r '.items[] | "time wheel \(.tw_id)  \(.leader // "no Leader")  \(.status)  pending \(.pending // "?")  being delivered \(.inflight // "?")"'
```

A time wheel without a Leader delivers nothing, see [Frequent changes of the Leader](leader-changes.md).

## How to confirm the recovery

```bash
now=$(($(date +%s) * 1000))
late=0
for status in pending delivering; do
  cursor=
  for _ in $(seq 10); do
    page=$(curl -fsS -H "Authorization: Bearer $DELAYMESH_ADMIN_TOKEN" \
      "$DELAYMESH_ADMIN_URL/admin/v1/messages?status=$status&from=$((now - 3600000))&to=$((now - 30000))&limit=100$cursor")
    late=$((late + $(echo "$page" | jq '.items | length')))
    cursor=$(echo "$page" | jq -r 'if .has_more then "&cursor=" + (.next_cursor | @uri) else "" end')
    if [ -z "$cursor" ]; then break; fi
  done
done
echo "late: $late"
jq -ne --argjson late "$late" '$late <= 20'
```

`true`: at most 20 messages are late. While it is `false`, repeat it every minute. The number has to get smaller. The last messages wait for their next retry, so this can take some minutes after the target has recovered.

Then check whether messages have failed for good meanwhile: [Many failures](many-failures.md).

## Prevention

- Let targets answer quickly, and do long work afterwards.
- Spread messages that do not need an exact time, for example by a random part of some minutes in `delay_seconds`.
- Measure how many deliveries per second your targets and your nodes can handle, and leave a reserve for the failure of a node.
- Look at `delaymesh_delivery_lag_seconds` and `delaymesh_delivery_waiting` in the dashboard regularly.

# Scaling

English | [简体中文](scaling.zh-CN.md)

Add nodes when the cluster reaches its limits. Remove nodes one at a time, and reduce the number of time wheels afterwards.

## Symptoms and alerts

Add nodes if

- the alert `DelayMeshTimeWheelNearlyFull` fires: a time wheel has had more than 400,000 pending messages for 10 minutes. At 500,000, it accepts no more;
- submissions get the status 503 with `CAPACITY_EXCEEDED`;
- the CPU of the nodes is busy, and [deliveries are late](delivery-backlog.md) because of it.

Reduce the number of time wheels if nodes have been removed **for good** and the cluster has more than four `active` time wheels for each node, or more than `DELAYMESH_TIMEWHEELS_PER_NODE` says.

## Impact

| | |
|---|---|
| A time wheel is full | It rejects new messages. Those that it has are delivered normally |
| Nodes are added | Some time wheels change their Leader, two at a time, without a loss. New time wheels take a part of the **new** messages; those that wait stay where they are |
| Time wheels are reduced | The surplus ones accept no new messages, but deliver all that they have |
| Time wheels are **not** reduced | Everything works. The nodes only have more time wheels than usual |

## How to confirm

This shows the nodes, and the time wheels with most pending messages first:

```bash
curl -fsS -H "Authorization: Bearer $DELAYMESH_ADMIN_TOKEN" "$DELAYMESH_ADMIN_URL/admin/v1/cluster" |
  jq -r '"connected: \(.connected), nodes: \(.nodes | length)",
    (.nodes[] | "\(.node_id)  \(.status)  leads \(.leaders), follows \(.followers)")'
curl -fsS -H "Authorization: Bearer $DELAYMESH_ADMIN_TOKEN" "$DELAYMESH_ADMIN_URL/admin/v1/timewheels" |
  jq -r '.items | sort_by(-(.pending // 0))[]
    | "time wheel \(.tw_id)  \(.lifecycle)  \(.status)  \(.leader // "no Leader")  pending \(.pending // "?")"'
```

| `lifecycle` | Meaning |
|---|---|
| `creating` | New, and does not accept messages yet |
| `active` | In use. Four for each node by default |
| `retiring` | Accepts no new messages, and delivers those that it has |
| `deleting` | Is empty, and is being deleted |

## What to do

**Do not do this:**

- **Do not reduce the number of time wheels if a node is only away for a while**, for example because of a failure or an upgrade.
- Do not stop several nodes at the same time. Their messages would be late.
- Do not add or remove nodes while ETCD is not available.

### Add nodes

1. Check that Redis has enough memory and the targets can take more.
2. Start the new nodes with the same settings and plugins as the others, see [Operations](../deploy/operations.md#add-nodes).
3. Wait. 30 seconds after the last node has started, the cluster gives it time wheels and creates new ones.

If a time wheel is nearly full, new nodes help only slowly, because its messages stay in it. If the nodes and Redis have enough memory, raise `DELAYMESH_TIMEWHEEL_MAX_PENDING` on all nodes as well, and the limit in the alert.

Also check why there are so many messages. If deliveries fail or are late, their messages stay pending: solve this first.

### Remove nodes

**1. Check that the remaining nodes can carry the whole load**, also if one of them fails: their CPU and memory, and the pending messages, see [Requirements](../deploy/requirements.md#estimate-the-capacity). To estimate the pending messages of each node, divide those of **all** time wheels by the number of remaining nodes. The number of time wheels does not shrink with the nodes: the surplus ones stay until their messages are finished.

**2. Stop the nodes** one at a time, and wait after each one until all others are ready and every time wheel is `running`, see [Operations](../deploy/operations.md#remove-nodes).

**3. Compare the number of nodes** with the one that you want to keep. All of them have to be ready:

```bash
nodes=$(curl -fsS -H "Authorization: Bearer $DELAYMESH_ADMIN_TOKEN" "$DELAYMESH_ADMIN_URL/admin/v1/cluster" |
  jq '[.nodes[] | select(.status == "ready")] | length')
echo "ready nodes: $nodes"
```

**Only continue if this is the number of nodes that are to stay.** If one of them is just missing, wait for it.

**4. Reduce the time wheels.** The answer contains those that accept no new messages from now on. If it is empty, there was nothing to do.

```bash
curl -sS "$DELAYMESH_ADMIN_URL/admin/v1/timewheels/shrink" \
  -H "Authorization: Bearer $DELAYMESH_ADMIN_TOKEN" \
  -H 'Content-Type: application/json' \
  -d "{\"node_count\": $nodes}" | jq -c 'if .tw_ids then . else ., error("the request was rejected") end'
```

If the answer is an error with the code `NODE_COUNT_MISMATCH`, a node has come or gone meanwhile. Nothing has changed. Begin again with step 3.

You can run this again at any time. If you add nodes later, retiring time wheels are used again before new ones are created.

### Why a time wheel stays `retiring` for a long time

This is normal. It is deleted when

- all of its messages have ended, which can take up to 30 days, the longest delay;
- and their states have expired, 7 days later by default.

So it can take up to 37 days. It needs hardly any resources, and nothing has to be done. Never delete its keys in Redis. This shows how many messages each one still has:

```bash
curl -fsS -H "Authorization: Bearer $DELAYMESH_ADMIN_TOKEN" "$DELAYMESH_ADMIN_URL/admin/v1/timewheels" |
  jq -r '.items[] | select(.lifecycle == "retiring") | "time wheel \(.tw_id)  \(.leader // "no Leader")  pending \(.pending // "?")"'
```

## How to confirm the recovery

This waits up to a minute until all nodes are ready and every time wheel is running with a Leader and a Follower:

```bash
admin() {
  curl -fsS --max-time 15 -H "Authorization: Bearer $DELAYMESH_ADMIN_TOKEN" "$DELAYMESH_ADMIN_URL/admin/v1$1"
}
deadline=$((SECONDS + 60))
result=
while [ "$result" != true ] && [ "$SECONDS" -lt "$deadline" ]; do
  result=
  cluster=$(admin /cluster) || cluster=
  wheels=$(admin /timewheels) || wheels=
  if [ -n "$cluster" ] && [ -n "$wheels" ]; then
    result=$(jq -n --argjson cluster "$cluster" --argjson wheels "$wheels" '
      $cluster.connected and all($cluster.nodes[]; .status == "ready")
      and ($wheels.items | length) > 0
      and all($wheels.items[]; .status == "running" and .leader != null
        and (.follower != null or ($cluster.nodes | length) == 1))') || result=
  fi
  if [ "$result" != true ]; then sleep 2; fi
done
printf '%s' "$cluster" | jq -r '"nodes: \(.nodes | length)"' || true
printf '%s' "$wheels" | jq -r '.items | group_by(.lifecycle)[] | "\(.[0].lifecycle): \(length)"' || true
echo "${result:-unknown}"
[ "$result" = true ]
```

`unknown`: a request has failed. Check the address and the token.

`true`: the cluster is stable. The number of `active` time wheels should be four for each node. After nodes have been added, it takes some minutes until all of them have time wheels.

After `DelayMeshTimeWheelNearlyFull`, also look at the pending messages again: they have to get fewer, or at least grow more slowly.

## Prevention

- [Estimate](../deploy/requirements.md#estimate-the-capacity) how many messages will wait, and compare it with the limits regularly. Longer delays count as much as more messages.
- Add nodes before 400,000 pending messages are reached, because existing messages do not move.
- Leave so much reserve that the cluster can carry the load without one node.

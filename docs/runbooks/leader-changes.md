# Frequent changes of the Leader

English | [简体中文](leader-changes.zh-CN.md)

Each time wheel has a Leader, the node that delivers its messages. If a node does not report to ETCD for 6 seconds, others take over its time wheels. Once after a failure, this is right. Again and again, it means that a node, ETCD or the network is not stable.

## Symptoms and alerts

- The alert `DelayMeshFrequentFailovers` fires: more than 5 time wheels got a new Leader in 10 minutes because a node had failed. If one node with more than 5 time wheels fails once, it fires as well.
- In the admin console, the Leaders of time wheels change, or nodes disappear and come back.
- Submissions sometimes get the status 503 with `LEADER_UNAVAILABLE`.
- The logs contain the events `timewheel.lost`, `timewheel.fenced` and `timewheel.acquired`.

These changes are normal, and end after a few minutes: after the start or the end of a node, and during an upgrade.

## Impact

- Messages of the time wheels concerned are up to about 10 seconds late with each failure.
- Deliveries that were running are repeated, so targets get more messages twice.
- No message is lost.

## How to confirm

The `epoch` of a time wheel grows with every change of its Leader, and each node shows it. This watches it for up to 90 seconds, and ends with the first change:

```bash
admin() {
  curl -fsS --max-time 15 -H "Authorization: Bearer $DELAYMESH_ADMIN_TOKEN" "$DELAYMESH_ADMIN_URL/admin/v1$1"
}
leaders() {
  admin /timewheels | jq -r '.items[] | "time wheel \(.tw_id): epoch \(.epoch), Leader \(.leader // "none")"' | sort
}
before=$(leaders) || before=
after=$before
failed=
deadline=$((SECONDS + 90))
while [ -n "$before" ] && [ "$before" = "$after" ] && [ "$SECONDS" -lt "$deadline" ]; do
  sleep 5
  now=$(leaders) || now=
  if [ -z "$now" ]; then failed=yes; else after=$now; fi
done
diff <(echo "$before") <(echo "$after") || true
if [ "$before" != "$after" ]; then result=true
elif [ -z "$before" ] || [ -n "$failed" ]; then result=unknown
else result=false; fi
echo "$result"
[ "$result" = true ]
```

`true`: time wheels have a new Leader or a new `epoch`. The lines with `<` show the state before, those with `>` the state after. The node that disappears from them is the one to look at. If you see a change once, run it again after a few minutes to be sure that it goes on.

`unknown`: no change was seen, but at least one request has failed. Check the address and the token, or ask another node.

How often it happened, and why, is only counted by the Controller, one of the nodes. The log of the Controller also names both nodes and the reason for each change. In Prometheus, ask for all nodes:

```promql
sum by (reason) (increase(delaymesh_leader_failover_total[10m]))
```

`failover` means that the node before has failed. `planned` is a handover when a node stops or the cluster is balanced.

## What to do

**Do not do this:**

- Do not restart nodes one after the other in the hope that it helps. Each restart changes Leaders again.
- Do not reduce the number of time wheels, and do not add nodes, before the cluster is stable. Both cause more changes.

**1. Find the node.** `started` shows whether a node has started again, and `leads` whether it has lost its time wheels:

```bash
curl -fsS -H "Authorization: Bearer $DELAYMESH_ADMIN_TOKEN" "$DELAYMESH_ADMIN_URL/admin/v1/cluster" |
  jq -r '"connected: \(.connected), Controller: \(.controller)",
    (.nodes[] | "\(.node_id)  \(.status)  started \(.started_at / 1000 | floor | todate)  leads \(.leaders)")'
```

**2. If the node has started again**, its process ends by itself or is killed. Look at the end of its log, and at the reason in systemd or Kubernetes. Often, it has too little memory: raise the limit of the container, or reduce the heap with `JAVA_OPTS`.

**3. If the node keeps running**, it could not reach ETCD for more than 6 seconds. Look at the node itself, with its own address in `DELAYMESH_ADMIN_URL`:

```bash
curl -fsS "$DELAYMESH_ADMIN_URL/metrics" |
  awk '/^jvm_gc_pause_seconds_(max|sum|count)[{ ]/ || (/^delaymesh_dependency_requests_total[{]/ && /dependency="etcd"/) || /^delaymesh_etcd_connected[{ ]/'
```

| Cause | How it shows | What to do |
|---|---|---|
| Long pauses of the garbage collection | `jvm_gc_pause_seconds_max` has several seconds | Give the node more memory and a larger heap |
| Too little CPU | The CPU is full, or the container is throttled | Raise the limit, or move other programs away |
| The machine was paused | The log has a gap of several seconds | Look for migrations of virtual machines and for swapping |
| Slow ETCD | Many nodes are concerned. The numbers with `failure` grow | Check the latency of the disks of ETCD, see [ETCD is not available](etcd-unavailable.md) |
| Unstable network | Only nodes on one machine or in one zone are concerned | Check the network between them and ETCD |

**4. If you cannot find the cause and it is always the same node**, stop this node, if the others can carry its load. It hands over its time wheels first, and the cluster becomes stable. Look for the cause afterwards.

## How to confirm the recovery

This watches the cluster for 90 seconds, and ends earlier if something changes:

```bash
admin() {
  curl -fsS --max-time 15 -H "Authorization: Bearer $DELAYMESH_ADMIN_TOKEN" "$DELAYMESH_ADMIN_URL/admin/v1$1"
}
leaders() {
  admin /timewheels | jq -r '.items[] | "time wheel \(.tw_id): epoch \(.epoch), Leader \(.leader // "none"), \(.status)"' | sort
}
before=$(leaders) || before=
after=$before
failed=
deadline=$((SECONDS + 90))
while [ -n "$before" ] && [ "$before" = "$after" ] && [ "$SECONDS" -lt "$deadline" ]; do
  sleep 5
  now=$(leaders) || now=
  if [ -z "$now" ]; then failed=yes; break; else after=$now; fi
done
diff <(echo "$before") <(echo "$after") || true
cluster=$(admin /cluster | jq '.connected and all(.nodes[]; .status == "ready")') || cluster=
echo "connected, and all nodes ready: ${cluster:-unknown}"
if [ "$before" != "$after" ] || [ "$cluster" = false ]; then result=false
elif [ -z "$before" ] || [ -n "$failed" ] || [ -z "$cluster" ]; then result=unknown
elif printf '%s' "$before" | grep -q 'Leader none'; then result=false
else result=true; fi
echo "$result"
[ "$result" = true ]
```

`true`: no Leader has changed, every time wheel has one, and all registered nodes are ready. Compare the number of nodes with the one you expect.

`unknown`: **this is not a recovery.** A request has failed.

When a node has come back, the cluster waits 30 seconds and then gives it time wheels again, two at a time. The result is `false` until this has ended, so repeat it for some minutes.

## Prevention

- Give the nodes enough memory and CPU, and do not let them swap.
- Run ETCD on disks with low latency, and near the nodes.
- Give a node 60 seconds to stop, so that it can hand over its time wheels, see [Operations](../deploy/operations.md).
- Set an alert for restarts of the nodes.

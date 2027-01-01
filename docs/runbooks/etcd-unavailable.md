# ETCD is not available

English | [简体中文](etcd-unavailable.zh-CN.md)

The nodes use ETCD to agree on who leads which time wheel. Without it, everything stays as it is and keeps working. **Restore ETCD, and do not restart any node before.**

## Symptoms and alerts

- The alert `DelayMeshEtcdDisconnected` fires, and the metric `delaymesh_etcd_connected` is 0.
- The admin console says that the state of the cluster is not up to date.
- Messages are still accepted and delivered. `/ready` still returns 200.
- The logs contain the event `dependency.unavailable` with the `dependency` `etcd`.

## Impact

| | |
|---|---|
| Submitting, querying, cancelling, delivering | Go on. Every Leader keeps its time wheels |
| A node that fails or is stopped now | **Nobody takes over its time wheels.** Their messages are late until ETCD is back |
| A node that is started now | Waits for ETCD, and does not become ready |
| New nodes, balancing, reducing time wheels | Not possible |

So there is no hurry for the messages, but there is no protection against a second failure.

## How to confirm

```bash
admin() {
  curl -fsS --max-time 15 -H "Authorization: Bearer $DELAYMESH_ADMIN_TOKEN" "$DELAYMESH_ADMIN_URL/admin/v1$1"
}
result=$(admin /cluster | jq 'if .connected == null then empty else .connected == false end') || result=
echo "${result:-unknown}"
[ "$result" = true ]
```

`true`: this node has no connection to ETCD. Ask the other nodes as well:

- **Only one node**: ETCD works. Check the network of this node, and its settings that begin with `DELAYMESH_ETCD_`. The others have replaced it already.
- **All nodes**: ask ETCD itself:

```console
export ETCDCTL_API=3 ETCDCTL_ENDPOINTS=etcd-1.example.internal:2379,etcd-2.example.internal:2379,etcd-3.example.internal:2379
etcdctl endpoint health
etcdctl endpoint status --write-out=table
etcdctl alarm list
```

`unknown`: the node has not answered. This says nothing about ETCD. Check the address and the token, and ask another node.

## What to do

**Do not do this:**

- Do not restart or stop nodes, and do not begin or continue an upgrade. A node that ends now is not replaced, and does not come back without ETCD.
- Do not delete the data of ETCD to get it running again, unless it cannot be restored.

**1. Restore ETCD.**

| What you see | What to do |
|---|---|
| Fewer than half of the members have failed | ETCD works. Replace the failed ones |
| Half of the members or more have failed | Start them again with their data |
| The alarm `NOSPACE` | Compact and defragment ETCD, or raise its quota, then run `etcdctl alarm disarm` |
| Members run, but change their leader all the time | Check the latency of their disks and their network |
| Access denied | Check `DELAYMESH_ETCD_USERNAME` and the permissions of this user |

**2. Wait until the nodes are connected again.** They do it by themselves within a few seconds. This waits up to 100 seconds:

```bash
admin() {
  curl -fsS --max-time 15 -H "Authorization: Bearer $DELAYMESH_ADMIN_TOKEN" "$DELAYMESH_ADMIN_URL/admin/v1$1"
}
for _ in $(seq 50); do
  connected=$(admin /cluster | jq '.connected') || connected=
  if [ "$connected" = true ]; then break; fi
  sleep 2
done
echo "connected: ${connected:-unknown}"
```

**3. Check that no node is missing.** All nodes register again within about 10 seconds. After that, others take over the time wheels of a missing one.

```bash
curl -fsS -H "Authorization: Bearer $DELAYMESH_ADMIN_TOKEN" "$DELAYMESH_ADMIN_URL/admin/v1/cluster" |
  jq -r '.nodes[] | "\(.node_id)  \(.status)  leads \(.leaders), follows \(.followers)"'
```

**4. Check whether ETCD has lost data.** This is the case if a member was started with an empty data directory or from a backup while there was no majority of members with the old data. The log of the Controller also shows it: the time wheels that were missing in ETCD appear with this text, usually directly after the event `controller.elected`:

```console
grep 'missing in ETCD, but not in the storage' delaymesh.log
```

An older backup may contain all time wheels, so that this text does not appear. **If the data of ETCD is lost, or was restored from a backup**, stop **all** nodes, let ETCD run, and start all nodes again. No message is lost: the first node restores the time wheels from Redis. The nodes must not keep running, because they remember a newer state than the one in ETCD. Nothing is delivered in between. If you had reduced the number of time wheels before, [do it again](scaling.md).

## How to confirm the recovery

```bash
admin() {
  curl -fsS --max-time 15 -H "Authorization: Bearer $DELAYMESH_ADMIN_TOKEN" "$DELAYMESH_ADMIN_URL/admin/v1$1"
}
cluster=$(admin /cluster) || cluster=
wheels=$(admin /timewheels) || wheels=
printf '%s' "$cluster" | jq -r '"connected: \(.connected), nodes: \(.nodes | length)"' || true
printf '%s' "$wheels" | jq -r '"time wheels: \(.items | length), running: \([.items[] | select(.status == "running")] | length)"' || true
result=
if [ -n "$cluster" ] && [ -n "$wheels" ]; then
  result=$(jq -n --argjson cluster "$cluster" --argjson wheels "$wheels" '
    $cluster.connected and all($cluster.nodes[]; .status == "ready")
    and ($wheels.items | length) > 0
    and all($wheels.items[]; .status == "running" and .leader != null
      and (.follower != null or ($cluster.nodes | length) == 1))') || result=
fi
echo "${result:-unknown}"
[ "$result" = true ]
```

`unknown`: **this is not a recovery.** A request has failed.

`true`: the node is connected, all registered nodes are ready, and every time wheel has a Leader and a Follower. **Compare the number of nodes with the one you expect**: a node that is gone does not appear here. `false` directly after the recovery is normal, repeat it for a minute or two.

## Prevention

- Run 3 or 5 members of ETCD on different machines, on disks with low latency, see [Requirements](../deploy/requirements.md).
- Set alerts for ETCD itself: failed members, the size of its database, and the latency of its disks.
- Check that `connected` is `true` before every upgrade and every change of the nodes.
- Back up ETCD if other applications use it too. DelayMesh does not need the backup.

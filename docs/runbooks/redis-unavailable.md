# Redis is not available

English | [简体中文](redis-unavailable.zh-CN.md)

Redis contains all messages. Without it, DelayMesh accepts and delivers nothing. **Restore Redis, and leave the nodes running**: they continue by themselves.

## Symptoms and alerts

- Submissions, queries and cancellations get the status 503 with `STORAGE_UNAVAILABLE`.
- `/ready` returns 503 on all nodes, so a load balancer has no node left.
- The alert `DelayMeshRedisUnavailable` fires. If it lasts longer, `DelayMeshLoadingBehind` follows.
- The logs contain the event `dependency.unavailable` with the `dependency` `redis`.

If only `DelayMeshLoadingBehind` fires, Redis is probably reachable, but slow. Begin with [What to do](#what-to-do).

## Impact

| | |
|---|---|
| New messages | Rejected. If the answer was `STORAGE_UNAVAILABLE`, a message may have been stored nevertheless |
| Waiting messages | Stay in Redis. What becomes due is delivered late, after the recovery |
| Deliveries that were running | Their results may not have been stored. These messages are delivered again |
| If the master has failed over to a replica | The last few writes can be lost: messages just accepted, cancellations, results, and records of an `Idempotency-Key` |

**If all of this lasts more than 7 days, messages are lost**, because Redis removes them 7 days after they were due.

## How to confirm

```bash
ready=$(curl -sS --max-time 10 "$DELAYMESH_ADMIN_URL/ready") || ready=
printf '%s\n' "$ready"
result=$(printf '%s' "$ready" | jq 'if .status == "ready" or .status == "not_ready"
  then any(.reasons[]?; . == "REDIS_UNAVAILABLE") else empty end') || result=
echo "${result:-unknown}"
[ "$result" = true ]
```

`true`: this node cannot read from Redis. Ask the other nodes as well. If only one is concerned, look at its network and its settings for Redis.

`false`, but submissions are rejected with `STORAGE_UNAVAILABLE`: Redis answers reads, but probably rejects writes. `/ready` does not notice this. Usually, the memory of Redis is full, or there are too few replicas for `min-replicas-to-write`. Ask Redis itself:

```console
redis-cli -h redis.example.internal ping
redis-cli -h redis.example.internal info memory | grep -E '^(used_memory_human|maxmemory_human|maxmemory_policy):'
redis-cli -h redis.example.internal info replication
```

`unknown`: the node has not answered as expected. This says nothing about Redis. Check the address and whether the node runs.

## What to do

**Do not do this:**

- Do not restart the nodes. Without Redis, they do not become ready again.
- Do not change `maxmemory-policy` to make room. Redis would delete messages.
- Do not run `FLUSHALL` or `FLUSHDB`, and do not delete keys that begin with `delaymesh:`.
- Do not start an empty Redis in place of the old one. Nodes would accept new messages, but the old ones would be missing.

**1. Restore Redis.**

| What you see | What to do |
|---|---|
| Redis does not run | Look at its log, and start it with its data directory |
| The memory is full | Raise `maxmemory`, or the memory of the server. If other applications use this Redis, make room there |
| The master has failed | Let Sentinel or the cluster promote a replica. The nodes find the new master by themselves |
| Redis runs, but the nodes do not reach it | Check the network, the firewall, the password and the settings `DELAYMESH_REDIS_MODE` and `DELAYMESH_REDIS_NODES` |
| Redis is slow | Look at `SLOWLOG`, the CPU, the disk with the AOF, and other applications that use it |

**2. See whether the nodes have noticed it.** These are the requests of this node to Redis since its start, by operation and result. Repeat the command: only the numbers with `success` should grow.

```bash
curl -sS "$DELAYMESH_ADMIN_URL/ready" | jq -c .
curl -fsS "$DELAYMESH_ADMIN_URL/metrics" |
  awk '/^delaymesh_dependency_requests_total[{]/ && /dependency="redis"/'
```

**3. If the master has failed over**, or if Redis started from an older state, tell the applications that submit messages. They should repeat the submissions of the last seconds before the failure **with the same `Idempotency-Key`**. If the record of the key still exists, no second message is created. **If only this record was lost, there are two messages with different IDs afterwards**: Redis Cluster can keep the record and the message on different masters. The target then has to recognize the repetition by the content, for example by the number of the order. See [Idempotent submissions](../guide/idempotency.md).

**4. If Redis has lost its data and you have a backup**, stop all nodes, restore the backup, and start them. Messages that were delivered after the backup are delivered again, and those submitted after it are missing.

## How to confirm the recovery

This takes 10 seconds:

```bash
failures() {
  curl -fsS --max-time 10 "$DELAYMESH_ADMIN_URL/metrics" |
    awk '/^delaymesh_dependency_requests_total[{]/ && /dependency="redis"/ {
        found = 1
        if (/result="failure"/) sum += $NF
      }
      END { if (found) print sum + 0 }'
}
before=$(failures) || before=
sleep 10
after=$(failures) || after=
ready=$(curl -sS --max-time 10 "$DELAYMESH_ADMIN_URL/ready" | jq -r '.status // empty') || ready=
echo "status: ${ready:-unknown}, failed requests before and after 10 seconds: ${before:-unknown}, ${after:-unknown}"
if [ -z "$ready" ] || [ -z "$before" ] || [ -z "$after" ]; then result=unknown
elif [ "$ready" = ready ] && [ "$before" = "$after" ]; then result=true
else result=false; fi
echo "$result"
[ "$result" = true ]
```

`true`: this node reads from Redis, and none of its requests has failed in this time. Check the other nodes as well, and that a real submission succeeds: if nobody writes, a full memory does not show.

`unknown`: **this is not a recovery.** The node has not answered, or its `/metrics` are empty.

Then many overdue messages are delivered at once. [Backlog of deliveries](delivery-backlog.md) shows whether they get fewer.

## Prevention

- Set `maxmemory-policy` to `noeviction`, turn on AOF, and use replicas with Sentinel or a cluster, see [Requirements](../deploy/requirements.md).
- Set an alert for the memory of Redis, for example at 70 %. DelayMesh has no such alert.
- Let applications submit with an `Idempotency-Key` and repeat after 503.
- Let `/ready` only decide where requests go, never whether a node is restarted.

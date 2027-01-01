# Runbooks

English | [简体中文](README.zh-CN.md)

What to do when DelayMesh does not work as it should. Each runbook has the same sections: symptoms, impact, how to confirm, what to do, how to confirm the recovery, and prevention.

## Find the runbook

| Alert | What you notice | Runbook |
|---|---|---|
| `DelayMeshRedisUnavailable` | Submissions are rejected with 503, nothing is delivered | [Redis is not available](redis-unavailable.md) |
| `DelayMeshLoadingBehind` | Nodes cannot load the next messages from Redis in time | [Redis is not available](redis-unavailable.md) |
| `DelayMeshEtcdDisconnected` | The state of the cluster does not change any more | [ETCD is not available](etcd-unavailable.md) |
| `DelayMeshDeliveryLate` | Messages arrive late | [Backlog of deliveries](delivery-backlog.md) |
| `DelayMeshFrequentFailovers` | Time wheels change their Leader again and again | [Frequent changes of the Leader](leader-changes.md) |
| `DelayMeshDeliveriesFailing` | Many messages have the status `failed` | [Many failures](many-failures.md) |
| `DelayMeshTimeWheelNearlyFull` | Submissions are rejected with `CAPACITY_EXCEEDED`, or will be soon | [Scaling](scaling.md) |

If several alerts fire, begin with the one that is highest in this table: a failure of Redis also causes most of the others.

[`observability/`](../../observability/README.md) contains the rules of the alerts and a dashboard.

## Do not make it worse

These are wrong in nearly every failure:

- **Do not restart nodes only because they are not ready or deliveries wait.** They continue by themselves when the cause is gone. A restart interrupts deliveries, and does not succeed without Redis and ETCD.
- **Do not delete keys in Redis or ETCD.** The messages are only in Redis.
- **Do not reduce the number of time wheels** while nodes are missing for a while.

## Prepare the commands

The commands need Bash, `curl`, `jq` and `awk`. Set these variables first:

```console
export DELAYMESH_ADMIN_URL=http://node-1.example.internal:8081
export DELAYMESH_ADMIN_TOKEN=replace-with-an-admin-token
```

| Variable | Meaning |
|---|---|
| `DELAYMESH_ADMIN_URL` | The address of the admin API and the metrics, port 8081 of **one node**, not of a load balancer |
| `DELAYMESH_ADMIN_TOKEN` | A token of the admin API, one of those in `DELAYMESH_ADMIN_TOKENS`. If there are none, any value works |
| `DELAYMESH_URL` | The address of the business API, port 8080. Only the [guide](../guide/README.md) needs it |
| `DELAYMESH_TOKEN` | A token of the business API. Only the guide needs it |

- In each runbook except [Scaling](scaling.md), where only the last check does so, the commands under "How to confirm" and "How to confirm the recovery" end with `true`, `false` or `unknown`. `true` means that the failure is there, or that it is over. **`unknown` means neither**: a request has failed, or not everything could be examined. The line before says what happened. Check the address and the token, or ask another node.
- Paste the commands into zsh or a current Bash. The Bash 3.2 of macOS can damage long blocks when they are pasted: save them to a file there, and run it with `source <file>`, which keeps the variables for the next block.
- Run the commands of a section from top to bottom in the same terminal.
- `/ready` and `/metrics` only tell about the node that you ask. If its answer does not fit what you see, ask the other nodes as well. Everything below `/admin/v1` is about the whole cluster.
- In Kubernetes, see [how to reach the admin API](../deploy/kubernetes.md).

The logs of the nodes have one JSON object in each line. The runbooks name values of its field `event`. To look for one in a file:

```console
jq -c 'select(.event == "dependency.unavailable")' delaymesh.log
```

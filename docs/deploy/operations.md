# Operations

English | [简体中文](operations.zh-CN.md)

Upgrade DelayMesh, and add or remove nodes, while it keeps working.

## How a node stops

Every message belongs to a time wheel, and every time wheel has a Leader: the node that delivers its messages. When a node gets the signal SIGTERM, it

1. reports on `/ready` that it is not ready;
2. hands over its time wheels to the other nodes, for up to 15 seconds;
3. finishes the requests and the deliveries that are running, for up to 30 seconds;
4. leaves the cluster and ends.

This can take up to 60 seconds. **Give it this time.** The guides do so with `TimeoutStopSec` and `terminationGracePeriodSeconds`. If a node is killed instead, no message is lost, but the others need up to 10 seconds to take over, and deliveries that were running are repeated.

Stop **one node at a time**, and wait until all others are ready. A handover needs another node, and ETCD. Do not begin while ETCD is not available.

## Check the state of the cluster

```console
curl -fsS -H "Authorization: Bearer $admin_token" http://node-1.example.internal:8081/admin/v1/cluster
curl -fsS -H "Authorization: Bearer $admin_token" http://node-1.example.internal:8081/admin/v1/timewheels
```

Before each step, check that `connected` is `true`, that all nodes have the status `ready`, and that every time wheel is `running` and has a Leader and a Follower. The admin console shows the same. In Kubernetes, see [how to reach the admin API](kubernetes.md).

## Upgrade

Read the release notes first. A rolling upgrade works from one minor version to the next, for example from 1.0 to 1.1. Do not skip a minor version. Test versions such as `1.0.0-beta.1` do not promise this.

Upgrade the admin console after the nodes.

### Hosts

On one node after the other:

```console
tar -xzf delaymesh-server-<version>.tgz -C /opt
mv /opt/delaymesh-server-<version>/conf/application.yml /opt/delaymesh-server-<version>/conf/application.yml.default
cp -p /opt/delaymesh/conf/application.yml /opt/delaymesh-server-<version>/conf/
cp -Rp /opt/delaymesh/plugins/. /opt/delaymesh-server-<version>/plugins/
systemctl stop delaymesh
ln -sfn delaymesh-server-<version> /opt/delaymesh
systemctl start delaymesh
```

Then wait until the cluster is in order again, see above, before you continue with the next node. The file of the new package is now called `conf/application.yml.default`. Compare it with yours: it may have new settings.

To go back, let the link `/opt/delaymesh` point to the old directory again, and restart the node. The release notes tell if this is not possible.

### Kubernetes

Change `newTag` in your overlay, take over the changes of `deploy/k8s/base` from the source code of the new version, and apply it:

```console
kubectl apply --kustomize deploy/k8s/overlays/production
kubectl --namespace delaymesh rollout status statefulset/delaymesh
```

Kubernetes replaces one Pod after the other. It waits until each one has been ready for 10 seconds. If a new Pod does not become ready, the update stops there.

## Add nodes

Start a new node with the settings of the others, or raise `count` below `replicas` in your overlay. It needs the same name of the cluster, the same tokens and the same plugins, and an ID of its own.

- When the nodes have been the same for 30 seconds, some of the existing time wheels move to the new node, at most two at a time, and new time wheels are created. Nothing else has to be done.
- Messages stay in their time wheel. A single time wheel that is full does not get smaller by this, so **add nodes before the limits are reached**.
- Redis and the targets get more load. If they are near their limits, enlarge them first.

## Remove nodes

1. Check that the remaining nodes can carry the whole load, see [Requirements](requirements.md).
2. Stop **one node at a time**, and wait until the cluster is in order again before you stop the next one. On hosts, use `systemctl disable --now delaymesh`. In Kubernetes, lower `count` in your overlay **by one**, apply it, and repeat this: Kubernetes would stop several Pods at the same time otherwise.
3. When all nodes that remain are ready, tell the cluster their number. Surplus time wheels then stop accepting new messages:

```console
curl -fsS -X POST http://node-1.example.internal:8081/admin/v1/timewheels/shrink \
  -H "Authorization: Bearer $admin_token" \
  -H 'Content-Type: application/json' \
  -d '{"node_count": 3}'
```

If the number is not that of the nodes that are ready, the request is rejected with `NODE_COUNT_MISMATCH` and nothing changes. The time wheels keep delivering their messages and are deleted later, after up to 37 days with the default settings. The nodes do not have to wait for this.

Step 3 is not urgent. Without it, everything works, but each node has more time wheels than usual. **Do not do it if a node is only away for a while**, for example during an upgrade.

There is no automatic scaling: whether nodes are gone for good is for you to decide, and nodes that come and go would cause handovers all the time.

## Stop everything

Messages stay in Redis when all nodes are stopped, and those that have become due meanwhile are delivered after the start. **After more than 7 days, they are lost.**

## Change settings

Nodes read their settings when they start. Change them on all nodes, and restart one after the other as for an upgrade. To replace a token without an interruption, see [Security](security.md).

## Watch it

Prometheus gets the metrics from `/metrics` on the management port. [`observability/`](../../observability/README.md) contains alerts, what to do about each of them, and a dashboard. Also set alerts for the memory of Redis and for ETCD. The [runbooks](../runbooks/README.md) lead through each kind of failure step by step.

The log has one JSON object in each line and goes to the standard output.

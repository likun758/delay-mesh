# Observability

Alerts and a dashboard for the metrics of DelayMesh. Both are examples: adjust the limits to what you need.

## Import

1. Let Prometheus scrape `/metrics` on the **management port** of every node, at least every 30 seconds. Give each cluster a job of its own, because the alerts are calculated per `job`.

   ```yaml
   rule_files:
     - alerts.yml
   scrape_configs:
     - job_name: delaymesh
       static_configs:
         - targets: ["node-1:8081", "node-2:8081"]
   ```

2. Copy [`prometheus/alerts.yml`](prometheus/alerts.yml) next to the configuration of Prometheus, and check it with `promtool check rules alerts.yml`.
3. In Grafana, choose *Dashboards > New > Import* and upload [`grafana/delaymesh.json`](grafana/delaymesh.json). The data source is chosen at the top of the dashboard.

If a node was started with `MANAGEMENT_METRICS_ENABLE_ALL=false`, its `/metrics` is empty and no alert can fire.

## Alerts

The logs are JSON objects, one per line. The events below are values of their field `event`.

### DelayMeshDeliveryLate

More than 1 % of the first deliveries in the last 5 minutes began over 5 seconds after they were due. No message is lost.

- Many waiting deliveries in the panel *Waiting and running deliveries*: the sinks are too slow, or too many messages are due at the same time. Look at *Delivery duration*, speed up the targets, or raise `DELAYMESH_DELIVERY_MAX_INFLIGHT` and `DELAYMESH_DELIVERY_MAX_INFLIGHT_PER_DESTINATION`.
- A failover or an outage of Redis at the same time: what was due meanwhile is delivered late. The alert ends by itself.
- Otherwise, check the CPU and the garbage collection of the nodes, and add nodes if they are busy.

### DelayMeshLoadingBehind

A time wheel should have loaded the messages of at least the next 30 minutes, but has not for 5 minutes. If it does not recover, messages will be delivered late.

- `DelayMeshRedisUnavailable` fires too: solve that first.
- Look for the event `timewheel.load_failed` with this `tw_id`. Its field `exception` contains the reason.
- Without such an event, Redis is probably slow. Look at the duration of its requests, `delaymesh_dependency_request_duration_seconds`.

### DelayMeshTimeWheelNearlyFull

A time wheel has had more than 400,000 pending messages for 10 minutes. At 500,000, or `DELAYMESH_TIMEWHEEL_MAX_PENDING`, it rejects new ones.

- Add nodes: the cluster creates more time wheels, which get a part of the new messages. The existing messages stay where they are. If the nodes and Redis have enough memory, you can also raise `DELAYMESH_TIMEWHEEL_MAX_PENDING`, and the limit of this alert with it.
- If deliveries fail or wait, solve that, because their messages remain pending.
- Check whether a client submits more than intended.

### DelayMeshDeliveriesFailing

More than 5 % of the messages that were finished in the last 10 minutes have failed for good. They are not delivered any more. Retries do not count.

- Look for the event `delivery.failed`. Its field `error_code` contains the reason, and *Delivery results* shows the sink.
- Check the targets, and `DELAYMESH_SINK_HTTP_ALLOWED_HOSTS` or `DELAYMESH_SINK_KAFKA_ALLOWED_BOOTSTRAP` if they are rejected.
- When the reason is solved, deliver the failed messages again with the admin console or the admin API. Do not submit them again: they would get new IDs, and the target could not recognize duplicates. [Many failures](../docs/runbooks/many-failures.md) explains the steps.

### DelayMeshEtcdDisconnected

A node has had no connection to ETCD for a minute. The time wheels keep running, but no other node can take them over if one fails now.

- Only one node: check its network, and its settings for ETCD.
- All nodes: restore ETCD as soon as possible, and do not restart nodes before.
- The event `dependency.unavailable` with the `dependency` `etcd` contains the type of the error.

### DelayMeshFrequentFailovers

In 10 minutes, time wheels got a new Leader more than 5 times because a node had failed. If one node with many time wheels fails, this is expected once. Handovers of nodes that are stopped, and those that balance the cluster, do not count.

- Check whether nodes crash or are killed, for example because they have too little memory.
- If they keep running, they lose their registration in ETCD: look for long pauses of the garbage collection, a slow ETCD or an unstable network.

### DelayMeshRedisUnavailable

For a minute, more than half of the requests of a node to Redis have failed, measured over 2 minutes. New messages are rejected or their result is unknown, and nothing is delivered. The stored messages are delivered when Redis works again.

- Check Redis and the network. The event `dependency.unavailable` with the `dependency` `redis` contains the type of the error, and `suppressed` the number of further failures.
- If Redis is reachable, check whether its memory is full, and that `maxmemory-policy` is `noeviction`.
- The event `dependency.recovered` only tells that one request has succeeded after a failure. If Redis works in part, for example if it answers reads but rejects writes because its memory is full, `dependency.unavailable` and `dependency.recovered` alternate. It works again when no new `dependency.unavailable` follows.

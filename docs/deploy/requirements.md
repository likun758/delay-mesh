# Requirements

English | [简体中文](requirements.zh-CN.md)

What a production environment has to provide. Redis is the only place where messages are stored, so **DelayMesh cannot restore what Redis has lost**.

## Versions

| Component | Version | Needed for |
|---|---|---|
| Java | 21 or newer | Nodes on hosts. The image contains it |
| Redis | 5.0 or newer, as a single server, with Sentinel or as a cluster | All messages |
| ETCD | 3.4 or newer | The coordination of the nodes |
| Kafka | 2.1 or newer | Only if messages are delivered to it |

Packages run on Linux, and on macOS for development. There are images for amd64 and arm64.

## Redis

- **`maxmemory-policy` has to be `noeviction`.** With any other value, Redis deletes messages when its memory is full. A node warns about this in its log when it connects.
- **Turn on AOF and use replicas.** Without AOF, a restart of Redis loses messages.

```text
appendonly yes
appendfsync everysec
maxmemory-policy noeviction
```

- **Keep free memory, and set an alert for its use.** When the memory is full, all writes fail, also those that record the results of deliveries. Nothing is accepted then, and deliveries are repeated.
- **Restrict the access.** Messages are stored without encryption, including the headers of the requests, which can contain credentials. DelayMesh connects without TLS, so the network has to be trusted.
- All keys begin with `delaymesh:<name of the cluster>:`. Do not change or delete them. Several clusters can share a Redis if they have different names.

Redis copies data to its replicas asynchronously. If the master fails, the last few writes can be lost:

- messages that have just been accepted;
- changes of the state: a message that has just been cancelled is delivered after all, and one that has just been delivered is delivered again;
- records of an `Idempotency-Key`, so that a repeated request creates a second message.

If this matters to you, let the master only accept writes while a replica is connected. This makes the loss smaller, but does not rule it out. It needs Redis 6.0 or newer, because Redis 5 does not apply it to scripts:

```text
min-replicas-to-write 1
min-replicas-max-lag 10
```

**Do not stop all nodes for more than 7 days.** Redis removes messages 7 days after they were due, whether they have been delivered or not.

## ETCD

- Use 3 or 5 members in production, on disks with low latency.
- Do not use the ETCD of the control plane of Kubernetes.
- DelayMesh connects with `http://`, without TLS. A user name and a password are supported. The user needs to read and write keys that begin with `/delaymesh/<name of the cluster>/`.

If ETCD fails, the nodes keep accepting and delivering messages. However, if a node fails at the same time, its messages are late until ETCD is back. If its data is lost, the time wheels are restored from Redis.

## Kafka

- Create the topics before you submit messages for them, or let Kafka create them. If a topic does not exist, the delivery fails and is repeated.
- The nodes need to reach all brokers at the addresses that Kafka advertises, not only the bootstrap servers.

## Clocks

Synchronize the clocks of all nodes with NTP. They must not differ by more than 100 milliseconds, because messages are delivered too early or too late otherwise. If a clock is set back by a lot, the node stops accepting new messages until the time has caught up.

## Network

| Port | Protocol | Open it for |
|---|---|---|
| 8080 | Business API, HTTP | The applications that submit messages |
| 8081 | Admin API, metrics and health checks, HTTP | Administrators and Prometheus |
| 9080 | gRPC between the nodes, **not encrypted** | Only the other nodes |

The nodes themselves connect to Redis, to ETCD, to each other, and to the targets of the messages. All of this has to be in a network that you trust. DelayMesh has no TLS of its own: put a gateway in front of it, and do not open it to the internet.

A load balancer can send requests to any node: `/ready` on the management port returns 200 if a node can accept them. `/health` only tells that the process works. **Do not restart nodes because of `/ready`**: an outage of Redis would restart all of them again and again.

## Estimate the capacity

The number of waiting messages is about

> messages per second × average delay in seconds

With 1,000 messages per second and an average delay of 30 minutes, these are about 1.8 million. Compare this number with three limits:

| What | Default limit | If it is not enough |
|---|---|---|
| Time wheels | 500,000 messages each, so 2 million for each node | Add nodes, or raise `DELAYMESH_TIMEWHEEL_MAX_PENDING` |
| Memory of a node | 2 million messages, but only those that are due within the next 1 to 2 hours | Add nodes, or raise `DELAYMESH_TIMEWHEEL_MAX_ENTRIES` and the heap of the JVM together |
| Memory of Redis | Yours. About 2 GB for each million messages with a payload of 1 KB | Give Redis more memory |

- The longer the delay, the more messages wait. With an average delay of 1 day, 1,000 messages per second are about 86 million, and Redis is the first limit.
- The states of delivered, failed and cancelled messages stay in Redis for `DELAYMESH_STATUS_RETENTION`, 7 days by default. With many short delays, they can need more memory than the waiting messages.
- Leave a reserve: when a node fails, the others take over its work, and new messages are not spread perfectly evenly.
- The time wheels of a node in Kubernetes have to fit into its limit of 2 GiB. Raise the limit in your overlay if you raise the settings above.

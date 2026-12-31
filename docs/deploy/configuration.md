# Configuration

English | [简体中文](configuration.zh-CN.md)

All ways to deploy DelayMesh use the same settings with the same names.

## Where to set them

| Way | Where |
|---|---|
| Hosts | `conf/application.yml`, or environment variables |
| Containers | Environment variables. The file is `/opt/delaymesh/conf/application.yml` |
| Kubernetes | The ConfigMap and the Secret called `delaymesh`, which become environment variables |

`conf/application.yml` contains all settings with their defaults as comments. An environment variable takes precedence over the file:

```yaml
DELAYMESH_REDIS_NODES: "redis.example.internal:6379"
DELAYMESH_API_TOKENS: "<token>,<another token>"
```

- A node only reads its settings when it starts.
- If settings are missing or invalid, the node ends and names them. Only a wrong setting that begins with `DELAYMESH_SINK_` is reported by itself.
- **A name that does not exist is ignored without a warning.** Check the spelling if a setting has no effect.
- An empty value counts as not set. An empty environment variable also hides the value in the file.
- Keep the quotation marks in the file. Without them, YAML changes some values, for example a password that only consists of digits. Values are used literally: `${...}` is not replaced.
- Every setting has exactly one line with a single text. A YAML list does not work.

Settings that are marked as secret do not belong into a repository or an image. Use a Secret in Kubernetes. On hosts, only let `root` and the user of DelayMesh read the file.

## Settings

### Cluster

| Name | Default | Description |
|---|---|---|
| `DELAYMESH_CLUSTER_NAME` | `default` | The name of the cluster, 1 to 32 lowercase letters, digits or hyphens. The same on all nodes. **Never change it after the first start**: the existing messages would not be found any more. Clusters that share a Redis or an ETCD must have different names |
| `DELAYMESH_NODE_ID` | host name | The ID of the node, unique in the cluster, 1 to 128 letters, digits, dots, underscores or hyphens. A node waits up to 30 seconds if another one uses its ID, and then ends |
| `DELAYMESH_ADVERTISED_HOST` | host name | The host name or address at which the other nodes reach this one |

### Ports

| Name | Default | Description |
|---|---|---|
| `DELAYMESH_HTTP_PORT` | `8080` | The business API |
| `DELAYMESH_MANAGEMENT_PORT` | `8081` | The admin API, the metrics and the health checks |
| `DELAYMESH_GRPC_PORT` | `9080` | The connections between the nodes. Has to be reachable for the other nodes, and only for them |

### Access

| Name | Default | Description |
|---|---|---|
| `DELAYMESH_API_TOKENS` | empty | Secret. The tokens of the business API, separated by commas, 16 to 256 visible ASCII characters each. If it is empty, no token is required |
| `DELAYMESH_ADMIN_TOKENS` | empty | Secret. The tokens of the admin API, with the same rules |
| `DELAYMESH_ADMIN_CORS_ORIGINS` | empty | The origins of web pages that may use the admin API from another address, such as `https://console.example.com`, separated by commas. `*` is not allowed |

### ETCD

| Name | Default | Description |
|---|---|---|
| `DELAYMESH_ETCD_ENDPOINTS` | required | One or more `http://host:port`, separated by commas |
| `DELAYMESH_ETCD_USERNAME` | empty | Only together with the password |
| `DELAYMESH_ETCD_PASSWORD` | empty | Secret |

### Redis

| Name | Default | Description |
|---|---|---|
| `DELAYMESH_REDIS_MODE` | `standalone` | `standalone`, `sentinel` or `cluster` |
| `DELAYMESH_REDIS_NODES` | required | One or more `host:port`, separated by commas. Exactly one with `standalone`, the addresses of the Sentinels with `sentinel` |
| `DELAYMESH_REDIS_SENTINEL_MASTER` | `mymaster` | The name of the master with `sentinel` |
| `DELAYMESH_REDIS_USERNAME` | empty | Needs Redis 6 or newer |
| `DELAYMESH_REDIS_PASSWORD` | empty | Secret |

### Time wheels and messages

| Name | Default | Description |
|---|---|---|
| `DELAYMESH_TIMEWHEELS_PER_NODE` | `4` | How many time wheels there are for each node, 1 to 64. Use the same value on all nodes |
| `DELAYMESH_TIMEWHEEL_MAX_ENTRIES` | `2000000` | How many messages a node keeps in memory at most. Those are due within the next one to two hours |
| `DELAYMESH_TIMEWHEEL_MAX_PENDING` | `500000` | How many messages can wait in one time wheel, including those that are not in memory yet. Further ones are rejected with 503 |
| `DELAYMESH_STATUS_RETENTION` | `7d` | How long delivered, failed and cancelled messages can still be found, with the unit `s`, `m`, `h` or `d`, at most 365 days. Failed messages can be delivered again for as long, and an `Idempotency-Key` is remembered for as long after its message is due |

### Delivery

| Name | Default | Description |
|---|---|---|
| `DELAYMESH_DELIVERY_MAX_INFLIGHT` | `1000` | How many deliveries of a node run at the same time |
| `DELAYMESH_DELIVERY_MAX_INFLIGHT_PER_DESTINATION` | `200` | The same for a single target |
| `DELAYMESH_SINK_HTTP_ALLOWED_HOSTS` | empty | Where messages can be sent with HTTP, separated by commas: host names, `*.example.com`, addresses and networks. If it is empty, everywhere. See [Security](security.md) |
| `DELAYMESH_SINK_HTTP_ALLOW_LOOPBACK` | `false` | Whether HTTP requests can be sent to loopback addresses such as `127.0.0.1`. Only for development. Other addresses of the nodes are not blocked, see [Security](security.md) |
| `DELAYMESH_SINK_KAFKA_ALLOWED_BOOTSTRAP` | empty | The Kafka servers that messages can be sent to, as `host:port`, separated by commas. If it is empty, all of them |
| `DELAYMESH_SINK_KAFKA_CLIENT_CONFIG` | empty | The absolute path of a properties file for the Kafka producer, for example to log in. It is used for all Kafka targets |
| `DELAYMESH_SINK_SIGNING_KEY` | empty | Secret. If it is set, HTTP requests are signed with it |
| `DELAYMESH_SINK_<TYPE>_<NAME>` | — | Settings of a plugin, described by the plugin. `<TYPE>` is the type of its sink in uppercase, with underscores instead of hyphens |

### Observability

| Name | Default | Description |
|---|---|---|
| `DELAYMESH_LOG_LEVEL` | `INFO` | `TRACE`, `DEBUG`, `INFO`, `WARN` or `ERROR` |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | empty | Where traces are sent with OTLP over HTTP, such as `http://collector.example.internal:4318`. If it is empty, they are not exported |
| `OTEL_TRACES_SAMPLER_ARG` | `0.1` | The part of the new traces that is exported, 0 to 1 |

## Options for the JVM

The start script passes the environment variable `JAVA_OPTS` on to the JVM, on hosts and in the image. If it is not set, this is `-XX:MaxRAMPercentage=60`: the heap gets up to 60 % of the memory of the container, or of the host. Your own value **replaces** the default, so contain a limit for the heap in it, such as `-Xmx1200m`. Leave memory for everything outside of the heap.

## Examples

Redis with Sentinel:

```yaml
DELAYMESH_REDIS_MODE: "sentinel"
DELAYMESH_REDIS_NODES: "sentinel-1.example.internal:26379,sentinel-2.example.internal:26379,sentinel-3.example.internal:26379"
DELAYMESH_REDIS_SENTINEL_MASTER: "mymaster"
```

Redis Cluster:

```yaml
DELAYMESH_REDIS_MODE: "cluster"
DELAYMESH_REDIS_NODES: "redis-1.example.internal:6379,redis-2.example.internal:6379,redis-3.example.internal:6379"
```

A file for `DELAYMESH_SINK_KAFKA_CLIENT_CONFIG`, for a Kafka that needs a login. `DELAYMESH_SINK_KAFKA_ALLOWED_BOOTSTRAP` is required then, otherwise the node does not start:

```properties
security.protocol=SASL_SSL
sasl.mechanism=SCRAM-SHA-512
sasl.jaas.config=org.apache.kafka.common.security.scram.ScramLoginModule required username="<user>" password="<password>";
```

The file cannot change the settings that DelayMesh relies on, such as `acks`, the timeouts and the serializers. A node with such a file does not start.

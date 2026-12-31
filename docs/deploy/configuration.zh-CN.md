# 配置

[English](configuration.md) | 简体中文

各种部署方式使用相同的配置项和名称。

## 在哪里设置

| 方式 | 位置 |
|---|---|
| 主机 | `conf/application.yml`，或环境变量 |
| 容器 | 环境变量。配置文件是 `/opt/delaymesh/conf/application.yml` |
| Kubernetes | 名为 `delaymesh` 的 ConfigMap 和 Secret，它们成为环境变量 |

`conf/application.yml` 以注释的形式列出全部配置项和默认值。环境变量优先于文件：

```yaml
DELAYMESH_REDIS_NODES: "redis.example.internal:6379"
DELAYMESH_API_TOKENS: "<token>,<another token>"
```

- 节点只在启动时读取配置。
- 缺少配置项或配置项无效时，节点退出并列出它们的名称。只有以 `DELAYMESH_SINK_` 开头的配置项，每次只报告一个错误。
- **不存在的名称会被忽略，没有警告。** 配置不生效时，请检查拼写。
- 空值等于没有设置。值为空的环境变量也会使文件中的值失效。
- 保留文件中的引号。没有引号时，YAML 会改变某些值，例如只由数字组成的密码。值按原样使用，不会替换 `${...}`。
- 每个配置项占一行，值是一段文本，不能写成 YAML 列表。

标记为敏感的配置项不能写入代码仓库或镜像。在 Kubernetes 中使用 Secret；在主机上，只允许 `root` 和运行 DelayMesh 的用户读取配置文件。

## 配置项

### 集群

| 名称 | 默认值 | 说明 |
|---|---|---|
| `DELAYMESH_CLUSTER_NAME` | `default` | 集群名，1 ~ 32 个小写字母、数字或连字符，所有节点必须相同。**首次启动后不能修改**，否则找不到已有的消息。共用一个 Redis 或 ETCD 的集群必须使用不同的名称 |
| `DELAYMESH_NODE_ID` | 主机名 | 节点 ID，在集群内唯一，1 ~ 128 个字母、数字、点、下划线或连字符。ID 已被其他节点使用时，最多等待 30 秒，然后退出 |
| `DELAYMESH_ADVERTISED_HOST` | 主机名 | 其他节点访问本节点的主机名或地址 |

### 端口

| 名称 | 默认值 | 说明 |
|---|---|---|
| `DELAYMESH_HTTP_PORT` | `8080` | 业务 API |
| `DELAYMESH_MANAGEMENT_PORT` | `8081` | 管理 API、指标和健康检查 |
| `DELAYMESH_GRPC_PORT` | `9080` | 节点之间的通信。必须对其他节点开放，并且只对它们开放 |

### 访问控制

| 名称 | 默认值 | 说明 |
|---|---|---|
| `DELAYMESH_API_TOKENS` | 空 | 敏感。业务 API 的 Token，多个用逗号分隔，每个 16 ~ 256 个可见的 ASCII 字符。为空时不校验 |
| `DELAYMESH_ADMIN_TOKENS` | 空 | 敏感。管理 API 的 Token，规则同上 |
| `DELAYMESH_ADMIN_CORS_ORIGINS` | 空 | 允许跨域访问管理 API 的网页来源，如 `https://console.example.com`，多个用逗号分隔。不接受 `*` |

### ETCD

| 名称 | 默认值 | 说明 |
|---|---|---|
| `DELAYMESH_ETCD_ENDPOINTS` | 必填 | 一个或多个 `http://host:port`，用逗号分隔 |
| `DELAYMESH_ETCD_USERNAME` | 空 | 必须与密码同时设置 |
| `DELAYMESH_ETCD_PASSWORD` | 空 | 敏感 |

### Redis

| 名称 | 默认值 | 说明 |
|---|---|---|
| `DELAYMESH_REDIS_MODE` | `standalone` | `standalone`、`sentinel` 或 `cluster` |
| `DELAYMESH_REDIS_NODES` | 必填 | 一个或多个 `host:port`，用逗号分隔。`standalone` 模式只能填写一个，`sentinel` 模式填写 Sentinel 的地址 |
| `DELAYMESH_REDIS_SENTINEL_MASTER` | `mymaster` | `sentinel` 模式下主节点的名称 |
| `DELAYMESH_REDIS_USERNAME` | 空 | 需要 Redis 6 或更高版本 |
| `DELAYMESH_REDIS_PASSWORD` | 空 | 敏感 |

### 时间轮与消息

| 名称 | 默认值 | 说明 |
|---|---|---|
| `DELAYMESH_TIMEWHEELS_PER_NODE` | `4` | 每个节点的时间轮数，1 ~ 64。所有节点应使用相同的值 |
| `DELAYMESH_TIMEWHEEL_MAX_ENTRIES` | `2000000` | 单个节点内存中的消息上限。内存中只有未来 1 ~ 2 小时内到期的消息 |
| `DELAYMESH_TIMEWHEEL_MAX_PENDING` | `500000` | 单个时间轮的待投递消息上限，包括尚未加载到内存的。超过后，新消息返回 503 |
| `DELAYMESH_STATUS_RETENTION` | `7d` | 已送达、失败和已取消的消息可以查询多久，单位为 `s`、`m`、`h` 或 `d`，最长 365 天。失败的消息在此期间可以重新投递；幂等键从消息到期时起，也保留这么久 |

### 投递

| 名称 | 默认值 | 说明 |
|---|---|---|
| `DELAYMESH_DELIVERY_MAX_INFLIGHT` | `1000` | 单个节点同时进行的投递数 |
| `DELAYMESH_DELIVERY_MAX_INFLIGHT_PER_DESTINATION` | `200` | 单个节点对同一个目标同时进行的投递数 |
| `DELAYMESH_SINK_HTTP_ALLOWED_HOSTS` | 空 | 允许的 HTTP 目标，用逗号分隔：域名、`*.example.com`、IP 地址或网段。为空时不限制。见[安全](security.zh-CN.md) |
| `DELAYMESH_SINK_HTTP_ALLOW_LOOPBACK` | `false` | 是否允许投递到 `127.0.0.1` 等回环地址。只用于开发。节点的其他地址不会被拦截，见[安全](security.zh-CN.md) |
| `DELAYMESH_SINK_KAFKA_ALLOWED_BOOTSTRAP` | 空 | 允许的 Kafka 地址，格式为 `host:port`，用逗号分隔。为空时不限制 |
| `DELAYMESH_SINK_KAFKA_CLIENT_CONFIG` | 空 | Kafka Producer 配置文件（properties 格式）的绝对路径，例如用于登录。所有 Kafka 目标共用 |
| `DELAYMESH_SINK_SIGNING_KEY` | 空 | 敏感。设置后，用它对 HTTP 请求签名 |
| `DELAYMESH_SINK_<TYPE>_<NAME>` | — | 插件的配置，由插件说明。`<TYPE>` 是它的 Sink 类型，使用大写，连字符写成下划线 |

### 可观测

| 名称 | 默认值 | 说明 |
|---|---|---|
| `DELAYMESH_LOG_LEVEL` | `INFO` | `TRACE`、`DEBUG`、`INFO`、`WARN` 或 `ERROR` |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | 空 | 接收链路数据的地址，使用 OTLP 的 HTTP 协议，如 `http://collector.example.internal:4318`。为空时不导出 |
| `OTEL_TRACES_SAMPLER_ARG` | `0.1` | 新链路的导出比例，0 ~ 1 |

## JVM 参数

在主机上和镜像中，启动脚本都把环境变量 `JAVA_OPTS` 传给 JVM。没有设置时，使用 `-XX:MaxRAMPercentage=60`：堆内存最多使用容器或主机内存的 60%。自行设置的值会**替换**默认值，因此其中应包含堆内存的上限，如 `-Xmx1200m`，并为堆以外的部分留出内存。

## 示例

Redis Sentinel：

```yaml
DELAYMESH_REDIS_MODE: "sentinel"
DELAYMESH_REDIS_NODES: "sentinel-1.example.internal:26379,sentinel-2.example.internal:26379,sentinel-3.example.internal:26379"
DELAYMESH_REDIS_SENTINEL_MASTER: "mymaster"
```

Redis Cluster：

```yaml
DELAYMESH_REDIS_MODE: "cluster"
DELAYMESH_REDIS_NODES: "redis-1.example.internal:6379,redis-2.example.internal:6379,redis-3.example.internal:6379"
```

`DELAYMESH_SINK_KAFKA_CLIENT_CONFIG` 指定的文件，用于需要登录的 Kafka。此时必须设置 `DELAYMESH_SINK_KAFKA_ALLOWED_BOOTSTRAP`，否则节点无法启动：

```properties
security.protocol=SASL_SSL
sasl.mechanism=SCRAM-SHA-512
sasl.jaas.config=org.apache.kafka.common.security.scram.ScramLoginModule required username="<user>" password="<password>";
```

这个文件不能修改 DelayMesh 依赖的参数，如 `acks`、各项超时和序列化方式，否则节点无法启动。

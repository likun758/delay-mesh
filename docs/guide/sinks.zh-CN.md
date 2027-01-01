# Sink

[English](sinks.md) | 简体中文

每种 Sink 负责向一种目标发送消息。DelayMesh 自带 `http` 和 `kafka` 两种，其他类型可以通过[插件](plugins.zh-CN.md)增加。`sink_type` 选择 Sink，`sink_config` 说明发送到哪里。

提交消息时会检查这两项，但不会连接目标。目标不存在时，要到消息到期才会发现。

## HTTP

这条消息用 `PUT` 发送，带两个 Header，最多等待 3 秒：

```bash
message_id=$(curl -fsS "$DELAYMESH_URL/api/v1/messages" \
  -H "Authorization: Bearer $DELAYMESH_TOKEN" \
  -H 'Content-Type: application/json' \
  -d '{
    "delay_seconds": 2,
    "sink_type": "http",
    "sink_config": {
      "url": "http://echo/orders/1",
      "method": "PUT",
      "headers": {"Content-Type": "application/json", "X-Shop": "example"},
      "timeout_ms": 3000
    },
    "payload": "eyJvcmRlciI6MX0="
  }' | jq -r '.message_id')
sleep 7
curl -fsS -H "Authorization: Bearer $DELAYMESH_TOKEN" \
  "$DELAYMESH_URL/api/v1/messages/$message_id" | jq -e '.status == "delivered"'
```

| 字段 | | 含义 |
|---|---|---|
| `url` | 必填 | `http://` 或 `https://` 加主机名，可以有端口、路径和查询参数，不能有用户名、密码和 `#` |
| `method` | 默认 `POST` | `POST`、`PUT` 或 `PATCH` |
| `headers` | 可选 | 附加的 Header。值只能包含可见的 ASCII 字符、空格和制表符。没有设置 `Content-Type` 时为 `application/octet-stream` |
| `timeout_ms` | 默认 5000 | 整个请求的最长时间，100 ~ 30,000 毫秒 |

- 请求体就是 payload，一个字节也不会改变。DelayMesh 会增加[包含消息 ID 和签名的 Header](receiving.zh-CN.md)。
- 不能设置 `Host`、`Content-Length`、`Transfer-Encoding`、`Connection`、`traceparent`、`tracestate`，以及以 `X-DelayMesh-` 开头的 Header。
- 访问目标需要的凭证放在 `headers` 中。**它们以明文保存在 Redis 中**，直到消息送达或删除，但不会出现在响应和日志中。
- 证书按节点的 Java 运行环境中的 CA 列表验证。

目标的响应决定投递结果：

| 响应 | 结果 |
|---|---|
| 200 ~ 299 | 已送达 |
| 408、429、500 ~ 599、超时、无法连接 | 重试，[最多 5 次](api.zh-CN.md#到期后会发生什么) |
| 其他，例如 301、400、401、404 | 最终失败，不重试 |

DelayMesh 不跟随重定向，因此 URL 有误而返回 301 时，消息会失败。响应的内容和 `Retry-After` Header 都会被忽略。

## Kafka

这条消息发送到 topic `orders`：

```bash
message_id=$(curl -fsS "$DELAYMESH_URL/api/v1/messages" \
  -H "Authorization: Bearer $DELAYMESH_TOKEN" \
  -H 'Content-Type: application/json' \
  -d '{
    "delay_seconds": 1,
    "sink_type": "kafka",
    "sink_config": {
      "bootstrap_servers": "kafka:9092",
      "topic": "orders",
      "key": "order-1",
      "headers": {"shop": "example"}
    },
    "payload": "eyJvcmRlciI6MX0="
  }' | jq -r '.message_id')
for _ in $(seq 40); do
  status=$(curl -fsS -H "Authorization: Bearer $DELAYMESH_TOKEN" \
    "$DELAYMESH_URL/api/v1/messages/$message_id" | jq -r '.status')
  if [ "$status" = delivered ]; then break; fi
  sleep 2
done
echo "$status"
test "$status" = delivered
```

如果 topic 还不存在、由 Kafka 自动创建，第一次投递可能失败。约 30 秒后第一次重试时会送达。

| 字段 | | 含义 |
|---|---|---|
| `bootstrap_servers` | 必填 | 一个或多个 `host:port`，用逗号分隔 |
| `topic` | 必填 | topic 名称，1 ~ 249 个字母、数字、点、下划线或连字符 |
| `key` | 默认为 `message_id` | 记录的 key。key 相同的记录进入同一个分区 |
| `headers` | 可选 | 附加的 Header。名称不能以 `delaymesh-` 开头，也不能是 `traceparent` 或 `tracestate` |

- 记录的 value 就是 payload，另外增加 `delaymesh-message-id` 和 `delaymesh-attempt` 两个 Header。
- 所有同步副本都确认后（`acks=all`），消息的状态才变为 `delivered`。
- 同一条记录可能写入两次，消费者需要用 `delaymesh-message-id` 识别。
- 消息中不能包含登录信息。运维人员通过 `DELAYMESH_SINK_KAFKA_CLIENT_CONFIG` 为所有 Kafka 目标统一设置，见[配置](../deploy/configuration.zh-CN.md)。

## 允许投递的目标

可以投递到哪里由运维人员决定，配置项是 `DELAYMESH_SINK_HTTP_ALLOWED_HOSTS` 和 `DELAYMESH_SINK_KAFKA_ALLOWED_BOOTSTRAP`，见[安全](../deploy/security.zh-CN.md)。其他目标会被拒绝，错误码为 `SINK_TARGET_NOT_ALLOWED`。

每次投递之前会再检查一次。如果目标已从名单中删除，或者域名解析到了禁止访问的地址，消息直接失败，不再重试。

## 投递错误

消息的 `last_error` 以错误码开头。日志和管理台的投递记录中的 `error_code` 使用相同的错误码。

| `last_error` | 重试 | 检查什么 |
|---|---|---|
| `HTTP_503: the response had the status 503`，其他状态码与此类似 | 见上文 | 目标的日志 |
| `HTTP_TIMEOUT: there was no response in time` | 是 | 目标是否太慢，`timeout_ms` 是否太短，也可能是防火墙的原因 |
| `HTTP_DNS_FAILED: the name of the host was not found` | 是 | URL 中的域名，以及节点使用的 DNS |
| `HTTP_CONNECT_FAILED: the connection was not established` | 是 | 目标是否在运行，端口是否正确 |
| `HTTP_TLS_FAILED: the TLS handshake has failed` | 是 | 目标的证书 |
| `HTTP_IO_ERROR: the connection was lost, or the response was not HTTP` | 是 | 目标，或它前面的代理 |
| `KAFKA_TIMEOUT: there was no confirmation in time` | 是 | 节点能否访问所有 Broker 公布的地址，topic 是否存在 |
| `KAFKA_UNAVAILABLE: the cluster is not available` | 是 | Kafka 集群的状态 |
| `KAFKA_BUSY: too many messages or clusters at a time` | 是 | 每个节点对一个 Kafka 集群最多有 200 条消息在等待，最多同时写入 32 个集群 |
| `KAFKA_AUTH_FAILED: the cluster has refused the access` | 否 | 登录信息和 topic 的权限 |
| `KAFKA_INVALID_RECORD: the record is too large, or its topic is not valid` | 否 | topic 的限制 |
| `KAFKA_ERROR: unexpected error, see the log of the node` | 是 | 节点的日志 |
| `SINK_TARGET_NOT_ALLOWED: ...` | 否 | 允许投递的目标名单 |
| `INVALID_SINK_CONFIG: ...` | 否 | 配置与这个节点上的 Sink 版本不匹配 |
| SINK_NOT_INSTALLED | 是 | 某个节点缺少插件 |
| `SINK_ERROR: ...` | 是 | 插件的缺陷，异常类型见节点的日志 |

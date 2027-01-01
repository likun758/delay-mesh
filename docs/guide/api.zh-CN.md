# API

[English](api.md) | 简体中文

提交消息、查看状态、取消消息。请求可以发给任意节点。

> **投递语义是至少一次。** 目标可能多次收到同一条消息，例如在节点故障之后。目标需要用消息 ID 识别已经处理过的消息，见[接收消息](receiving.zh-CN.md)。

命令中的变量见[使用说明](README.zh-CN.md)。如果 DelayMesh 配置了 Token，每个请求都要携带 `Authorization: Bearer <token>`。

## 提交消息

这条消息 3 秒后到期，payload 是 `{"order":1}` 的 Base64 编码。

```bash
message_id=$(curl -fsS "$DELAYMESH_URL/api/v1/messages" \
  -H "Authorization: Bearer $DELAYMESH_TOKEN" \
  -H 'Content-Type: application/json' \
  -d '{
    "delay_seconds": 3,
    "sink_type": "http",
    "sink_config": {"url": "http://echo/orders"},
    "payload": "eyJvcmRlciI6MX0=",
    "business_tag": "order-timeout"
  }' | jq -r '.message_id')
echo "$message_id"
```

| 字段 | | 含义 |
|---|---|---|
| `delay_seconds` | 二选一 | 等待多久，1 ~ 2,592,000 秒，即最长 30 天 |
| `deliver_at` | 二选一 | 投递时间，Unix 毫秒时间戳，距现在 1 秒 ~ 30 天 |
| `sink_type` | 必填 | 目标的类型：`http`、`kafka`，或[插件](plugins.zh-CN.md)的类型 |
| `sink_config` | 必填 | 发送到哪里、怎样发送，见 [Sink](sinks.zh-CN.md)。最大 16 KB |
| `payload` | 可选 | 消息内容，标准 Base64 编码，保留末尾的 `=`，解码后最大 64 KB。DelayMesh 不解析它 |
| `business_tag` | 可选 | 自定义标签，用于在管理台查找消息，1 ~ 128 个字符 |

返回的状态码是 201。**收到它时，消息已经保存。** 请记下 `message_id`，查询和取消都需要它。

```json
{
  "message_id": "3-318226432081920",
  "status": "pending",
  "deliver_at": 1798000003000
}
```

- 消息 ID 只是一个标识，不要解析它的内容。
- 未知字段会被拒绝，写成字符串的数字也会被拒绝。
- 整个请求最大 128 KB。
- 如果希望可以安全地重复提交，请携带 `Idempotency-Key`，见[幂等提交](idempotency.zh-CN.md)。

## 查询消息

等消息投递完成，再查看它：

```bash
sleep 8
curl -fsS -H "Authorization: Bearer $DELAYMESH_TOKEN" \
  "$DELAYMESH_URL/api/v1/messages/$message_id" | jq .
```

```json
{
  "message_id": "3-318226432081920",
  "status": "delivered",
  "sink_type": "http",
  "business_tag": "order-timeout",
  "created_at": 1798000000000,
  "deliver_at": 1798000003000,
  "next_attempt_at": 1798000003000,
  "delivered_at": 1798000003021,
  "retry_count": 0,
  "last_error": null
}
```

| `status` | 含义 | 之后可能变为 |
|---|---|---|
| `pending` | 等待到期，或等待下一次重试 | `delivering`、`cancelled` |
| `delivering` | 正在投递 | `delivered`、`failed`；需要重试时回到 `pending` |
| `delivered` | 目标已经接收 | 不再变化 |
| `failed` | 目标明确拒绝，或重试全部失败 | 管理员可以重新投递，见[大量投递失败](../runbooks/many-failures.zh-CN.md) |
| `cancelled` | 在投递之前被取消 | 不再变化 |

- `next_attempt_at` 是下一次投递的时间，只有投递失败过才与 `deliver_at` 不同。
- `retry_count` 不包括第一次投递。`last_error` 是最近一次失败的摘要，见 [Sink](sinks.zh-CN.md)。
- payload 和 `sink_config` 从不返回。
- 已送达、失败和已取消的消息可以查询 7 天，或 `DELAYMESH_STATUS_RETENTION` 设置的时长，之后返回 404。

## 取消消息

```bash
message_id=$(curl -fsS "$DELAYMESH_URL/api/v1/messages" \
  -H "Authorization: Bearer $DELAYMESH_TOKEN" \
  -H 'Content-Type: application/json' \
  -d '{
    "delay_seconds": 1800,
    "sink_type": "http",
    "sink_config": {"url": "http://echo/orders"},
    "payload": "eyJvcmRlciI6Mn0="
  }' | jq -r '.message_id')
curl -fsS -X DELETE -H "Authorization: Bearer $DELAYMESH_TOKEN" \
  "$DELAYMESH_URL/api/v1/messages/$message_id" | jq .
```

返回状态为 `cancelled` 的消息，它不会再被发送。

- 只有状态为 `pending` 的消息可以取消，包括正在等待重试的消息。其他状态返回 409 和 `MESSAGE_STATE_CONFLICT`。
- **目标可能已经收到过它**：如果之前的投递没有得到响应，或者中途中断，消息可能已经到达。因此，目标应当检查操作是否仍然需要执行，例如订单是否仍未支付。
- 消息不能修改。请取消后重新提交。

## 到期后会发生什么

DelayMesh 把消息发送给目标。如果失败的原因可能自行消除，最多再重试 5 次：

| 重试 | 1 | 2 | 3 | 4 | 5 |
|---|---|---|---|---|---|
| 距上一次投递结束 | 30 秒 | 1 分钟 | 2 分钟 | 4 分钟 | 8 分钟 |

每次的间隔有最多 20% 的随机偏差，避免所有消息同时重试。最后一次重试大约在首次投递的 16 分钟后，仍然失败则状态变为 `failed`。如果目标明确拒绝，例如返回 400，则立即变为 `failed`。完整的规则见 [Sink](sinks.zh-CN.md)。

## 错误

所有错误的格式相同。程序应当根据 `code` 判断；`message` 供人阅读，内容可能改变。`request_id` 也在每个响应的 `X-Request-Id` Header 中，请写入日志。

```json
{
  "code": "INVALID_DELIVER_AT",
  "message": "deliver_at must be between 1 second and 30 days from now",
  "request_id": "7c1f0f5e2b3a4d18"
}
```

| 状态码 | `code` | 含义 | 怎样处理 |
|---|---|---|---|
| 400 | `INVALID_ARGUMENT` | 字段或 Header 缺失、有误，或者节点没有这种类型的 Sink。路径不存在（404）、方法不支持（405）、Content-Type 不是 `application/json`（415）时也返回它 | 修正请求 |
| 400 | `INVALID_DELIVER_AT` | 投递时间距现在不到 1 秒或超过 30 天 | 修正时间，并检查本机时钟 |
| 400 | `INVALID_SINK_CONFIG` | `sink_config` 不符合这种 Sink 的要求，`message` 会指出字段 | 修正请求 |
| 400 | `SINK_TARGET_NOT_ALLOWED` | 不允许 DelayMesh 投递到这个目标 | 请运维人员允许它，见[安全](../deploy/security.zh-CN.md) |
| 400 | `INVALID_CURSOR` | 只出现在管理 API 中：游标不属于这个列表 | 从第一页开始 |
| 401 | `UNAUTHORIZED` | Token 缺失或错误。业务 API 和管理 API 的 Token 不通用 | 使用正确的 Token |
| 404 | `MESSAGE_NOT_FOUND` | 消息不存在，或结束已久、已被删除 | 检查消息 ID |
| 409 | `MESSAGE_STATE_CONFLICT` | 消息在当前状态下不能取消或重新投递。取消时，`message` 中有当前状态 | 查询这条消息 |
| 409 | `NODE_COUNT_MISMATCH` | 只出现在管理 API 中：节点数量与预期不符 | 见[扩容和缩容](../runbooks/scaling.zh-CN.md) |
| 413 | `PAYLOAD_TOO_LARGE` | payload 超过 64 KB，或请求超过 128 KB | 把内容存到别处，在消息中传递地址 |
| 422 | `IDEMPOTENCY_KEY_REUSED` | 这个 `Idempotency-Key` 已用于另一个内容不同的请求 | 换一个 key，见[幂等提交](idempotency.zh-CN.md) |
| 500 | `INTERNAL_ERROR` | 意外错误，不确定请求是否已经生效 | 按没有收到响应处理。反复出现时，把 `request_id` 交给运维人员 |
| 503 | `STORAGE_UNAVAILABLE` | Redis 不可用。**消息可能已经保存** | 用相同的 `Idempotency-Key` 重复请求 |
| 503 | `LEADER_UNAVAILABLE` | 负责的节点发生故障，其他节点正在接管。消息没有保存，也没有取消 | 重复请求，通常 10 秒后成功 |
| 503 | `NODE_NOT_READY` | 节点正在启动、停止，或请求过多。它没有处理这个请求 | 重复请求，最好换一个节点 |
| 503 | `CAPACITY_EXCEEDED` | 等待中的消息过多，这条消息没有保存 | 稍后重复请求。运维人员需要扩容，见[扩容和缩容](../runbooks/scaling.zh-CN.md) |

以后可能增加新的错误码。遇到未知的错误码时，按 HTTP 状态码处理。

## 何时重试请求

| 结果 | 是否重试 |
|---|---|
| 没有响应，或连接中断 | 是。请求可能已经生效 |
| 503 | 是。`Retry-After` Header 是最短的等待时间，单位为秒 |
| 500 | 是，但只重试几次 |
| 其他 400 ~ 499 | 否。相同的请求会得到相同的结果 |

- **凡是可能重复的提交，都要携带 `Idempotency-Key`**，否则可能产生第二条消息。
- 逐次延长等待时间，例如 1、2、4、8 秒，并加上随机的偏差。
- 集群发生局部故障时，一个请求最长需要约 10 秒。客户端的超时时间应当更长，例如 15 秒。
- 事先决定全部重试都失败时怎么办。例如先把要提交的内容写入自己的数据库，成功后再标记。
- 取消请求也可以重复。如果第一次已经成功，会返回 409，而消息的状态是 `cancelled`。

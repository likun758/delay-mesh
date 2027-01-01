# 幂等提交

[English](idempotency.md) | 简体中文

提交后没有收到响应时，无法知道消息是否已经保存。再提交一次，可能有两条消息；不再提交，可能一条也没有。携带 `Idempotency-Key` 后，同一个请求重复多少次都只产生**一条**消息。

这里只涉及提交。消息的投递仍然是至少一次，[接收方也要识别重复](receiving.zh-CN.md)。

## 携带 key 提交

`Idempotency-Key` Header 的内容由调用方决定，用来标识这次操作。以下命令把同一个请求发送两次：

```bash
key="order-timeout:$(date +%s)"
body='{
  "delay_seconds": 60,
  "sink_type": "http",
  "sink_config": {"url": "http://echo/orders"},
  "payload": "eyJvcmRlciI6MX0="
}'
for attempt in 1 2; do
  curl -sS -w '\nstatus %{http_code}\n' "$DELAYMESH_URL/api/v1/messages" \
    -H "Authorization: Bearer $DELAYMESH_TOKEN" \
    -H 'Content-Type: application/json' \
    -H "Idempotency-Key: $key" \
    -d "$body"
done
```

两次返回的 `message_id` 和 `deliver_at` 都相同。第一次的状态码是 201，第二次是 200：

```text
{"message_id":"7-318226432081920","status":"pending","deliver_at":1798000060000}
status 201
{"message_id":"7-318226432081920","status":"pending","deliver_at":1798000060000}
status 200
```

重复提交不会重新开始计时。

## 怎样选择 key

- 使用与操作对应、程序重启后也不会变的内容，例如 `order-timeout:12345`。如果使用随机值，必须在第一次提交之前保存它。
- 同一集群的所有应用共用 key 的命名空间，请以应用名或用途作为前缀。
- key 为 1 ~ 128 个可见的 ASCII 字符，不能包含空格。
- 不要把密钥或个人信息写入 key。

## 重复提交时返回什么

| 情况 | 返回 |
|---|---|
| 消息已经存在 | 200、这条消息和它当前的状态，即使它已经送达、失败或取消 |
| 第一次请求在创建消息之前中断 | 201。现在按第一次请求的时间创建；如果时间已过，立即投递 |
| 请求的内容不同 | 422 和 `IDEMPOTENCY_KEY_REUSED`，不创建消息 |
| key 已经过期 | 201 和一条新消息 |

**内容必须相同。** DelayMesh 按收到的内容比较时间、`sink_type`、`sink_config`、`payload` 和 `business_tag`。如果每次重试都重新计算 `deliver_at`，内容就不同，会返回 422。请只计算一次，或使用 `delay_seconds`：

```bash
curl -sS -w '\nstatus %{http_code}\n' "$DELAYMESH_URL/api/v1/messages" \
  -H "Authorization: Bearer $DELAYMESH_TOKEN" \
  -H 'Content-Type: application/json' \
  -H "Idempotency-Key: $key" \
  -d "$(printf '%s' "$body" | jq '.delay_seconds = 61')"
```

## 结果未知时

以下情况无法确定消息是否已经保存：没有响应、连接中断、返回 500，或返回 503 和 `STORAGE_UNAVAILABLE`。

**携带了 key**：用相同的 key 和内容重复请求，直到得到明确的结果：

- 200 或 201：消息已经存在。
- 400 ~ 499：停止重试，相同的请求不会成功。使用 `deliver_at` 时，`INVALID_DELIVER_AT` 也可能表示重试期间投递时间已过。这时 key 没有登记，说明之前的请求没有创建消息。请决定是否仍然需要这个操作，再用新的时间提交。（如果 DelayMesh 前面的网关返回 429，可以继续重试。）

等待时间见 [API](api.zh-CN.md#何时重试请求)。`curl` 7.71 或更高版本可以自动重试，连接中断时也会重试：

```bash
curl -sS --retry 5 --retry-all-errors --max-time 15 "$DELAYMESH_URL/api/v1/messages" \
  -H "Authorization: Bearer $DELAYMESH_TOKEN" \
  -H 'Content-Type: application/json' \
  -H "Idempotency-Key: $key" \
  -d "$body" | jq .
```

如果重试过，最后一个 JSON 对象才是结果。这里不要加 `-f`：它与 `--retry-all-errors` 一起使用时，`curl` 对 400 ~ 499 也会重试。

如果就此放弃，消息仍有可能被投递。不希望这样时，用相同的 key 再提交一次，取得 `message_id` 后取消它。

**没有携带 key**：请求以未知的结果结束时，DelayMesh 会尝试取消对应的消息，但取消也可能失败。如果再次提交，可能有两条 ID 不同的消息，接收方无法通过消息 ID 发现它们重复。这时要比较 payload 中的内容，例如订单号。

## key 保留多久

保留到消息的投递时间之后 7 天，或 `DELAYMESH_STATUS_RETENTION` 设置的时长。例如延时为 30 分钟时，key 的有效期略长于 7 天。之后，相同的 key 会创建新消息。

- **消息取消后，它的 key 仍被占用。** 要重新提交这个操作，请换一个 key，例如在末尾加上序号：`order-timeout:12345:2`。
- Redis 主节点故障时，最后写入的几个 key 可能随之丢失，重复提交会产生第二条消息，见[运行要求](../deploy/requirements.zh-CN.md)。

# 大量投递失败

[English](many-failures.md) | 简体中文

消息的状态为 `failed`，说明目标拒绝了它，或者重试全部失败。DelayMesh 不会再自动投递它。请先消除原因，再重新投递。**7 天内都可以重新投递**，或以 `DELAYMESH_STATUS_RETENTION` 设置的时长为准。

## 现象和告警

- 触发告警 `DelayMeshDeliveriesFailing`：最近 10 分钟结束的消息中，超过 5% 失败。
- 管理台中有大量状态为 `failed` 的消息。
- 日志中有事件 `delivery.failed`，其中的 `error_code` 是错误码。

## 影响

- 目标没有处理这些消息。如果只是响应丢失，其中一部分可能已经处理过。
- 其他消息不受影响。
- 失败的消息在 7 天后删除。

## 怎样确认

以下命令统计最近 24 小时内到期的失败消息，最多 10,000 条，按 Sink、`business_tag` 和错误分组：

```bash
to=$((($(date +%s) + 60) * 1000))
failed=$(
  cursor=
  for _ in $(seq 100); do
    page=$(curl -fsS -H "Authorization: Bearer $DELAYMESH_ADMIN_TOKEN" \
      "$DELAYMESH_ADMIN_URL/admin/v1/messages?status=failed&from=$((to - 86400000))&to=$to&limit=100$cursor")
    echo "$page" | jq -c '.items[]'
    cursor=$(echo "$page" | jq -r 'if .has_more then "&cursor=" + (.next_cursor | @uri) else "" end')
    if [ -z "$cursor" ]; then break; fi
  done
)
echo "$failed" | jq -rs 'group_by([.sink_type, .business_tag, .last_error])[]
  | "\(length)  \(.[0].sink_type)  \(.[0].business_tag // "-")  \(.[0].last_error)  for example \(.[0].message_id)"'
echo "$failed" | jq -es 'length > 10'
```

`true`：失败的消息超过 10 条。前面几行列出各种错误，并各给出一条消息的 ID。

## 处理步骤

**不要这样做：**

- 原因消除之前，不要重新投递。消息会再次失败，目标还会收到更多请求。
- 不要把它们作为新消息重新提交。新消息的 ID 不同，目标无法识别已经处理过的消息。
- 不要拖得太久。7 天后，这些消息就不存在了。

**1. 找到原因。** 错误以错误码开头：

| 错误 | 常见原因 | 处理 |
|---|---|---|
| `HTTP_400: ...`、`HTTP_404: ...`、`HTTP_422: ...` | 目标不能理解请求，或 URL 错误 | 修正目标。消息中的 URL 或 payload 有误时无法修改，见下文 |
| `HTTP_401: ...`、`HTTP_403: ...` | 签名密钥错误、时钟不准，或凭证已过期 | 修正密钥或时钟。`sink_config` 中的凭证无法修改，见下文 |
| `HTTP_301: ...`、`HTTP_308: ...` | URL 已经改变，而 DelayMesh 不跟随重定向 | 让原来的 URL 恢复可用，否则见下文 |
| `HTTP_500: ...`、`HTTP_503: ...`、`HTTP_TIMEOUT: ...`、`HTTP_CONNECT_FAILED: ...` | 目标持续约 16 分钟不可用 | 恢复目标 |
| `HTTP_DNS_FAILED: ...`、`HTTP_TLS_FAILED: ...` | DNS 问题，或证书已过期 | 修正它们 |
| `SINK_TARGET_NOT_ALLOWED: ...` | 目标已不在允许的名单中 | 在所有节点上修正 `DELAYMESH_SINK_HTTP_ALLOWED_HOSTS` 或 `DELAYMESH_SINK_KAFKA_ALLOWED_BOOTSTRAP` |
| `KAFKA_AUTH_FAILED: ...`、`KAFKA_INVALID_RECORD: ...` | 登录信息或权限有误，或超出 topic 的限制 | 在 Kafka 中修正 |
| SINK_NOT_INSTALLED | 某个节点缺少插件 | 在所有节点上安装 |

全部错误码见 [Sink](../guide/sinks.zh-CN.md#投递错误)。管理台显示每条消息的投递记录。

**2. 收集消息。** 请在原因消除之后执行。只处理一部分时，把 `error` 设为错误的开头，例如 `HTTP_503`，或把 `tag` 设为消息的 `business_tag`。两者都留空时，选择最近 24 小时的全部失败消息。处理更早的消息时修改 `from`，最多比 `to` 早 7 天。时间范围的终点在一分钟之后，这样即使时钟略有偏差，也不会漏掉消息。

```bash
error=
tag=
to=$((($(date +%s) + 60) * 1000))
from=$((to - 86400000))
ids=$(mktemp)
cursor=
while :; do
  page=$(curl -fsS -H "Authorization: Bearer $DELAYMESH_ADMIN_TOKEN" \
    "$DELAYMESH_ADMIN_URL/admin/v1/messages?status=failed&from=$from&to=$to&limit=100$cursor")
  echo "$page" | jq -r --arg error "$error" --arg tag "$tag" '.items[]
    | select((.last_error // "" | startswith($error)) and ($tag == "" or .business_tag == $tag))
    | .message_id' >> "$ids"
  cursor=$(echo "$page" | jq -r 'if .has_more then "&cursor=" + (.next_cursor | @uri) else "" end')
  if [ -z "$cursor" ]; then break; fi
done
echo "messages: $(($(wc -l < "$ids")))"
```

如果数量为 0，说明没有需要重新投递的消息。

**3. 先试一条消息。** 以下命令重新投递第一条，最多等待一分钟：

```bash
redeliver() {
  curl -fsS "$DELAYMESH_ADMIN_URL/admin/v1/messages/redeliver" \
    -H "Authorization: Bearer $DELAYMESH_ADMIN_TOKEN" \
    -H 'Content-Type: application/json' -d "$1"
}
first=$(head -n 1 "$ids")
redeliver "$(jq -nc --arg id "$first" '{message_ids: [$id]}')" | jq -c .
for _ in $(seq 30); do
  sleep 2
  message=$(curl -fsS -H "Authorization: Bearer $DELAYMESH_ADMIN_TOKEN" \
    "$DELAYMESH_ADMIN_URL/admin/v1/messages/$first" | jq -c '.message')
  if echo "$message" | jq -e '.status == "delivered" or .status == "failed"' > /dev/null; then break; fi
done
echo "$message" | jq -e '{status, last_error}, .status == "delivered"'
```

**只有最后输出 `true` 时才继续。** 否则说明原因还没有消除，见 `last_error`。

**4. 重新投递其余的消息**，每次 100 条，间隔一秒。目标的处理能力较弱时，请加长间隔。

```bash
tail -n +2 "$ids" |
  jq -Rnc '[inputs] as $all | range(0; $all | length; 100) | {message_ids: $all[. : . + 100]}' |
  while read -r batch; do
    redeliver "$batch" | jq -c '.results | group_by([.result, .error_code])[]
      | {result: .[0].result, error_code: .[0].error_code, count: length}'
    sleep 1
  done
rm "$ids"
```

每条消息都从头开始，重新拥有全部重试次数。如果有消息因为 `LEADER_UNAVAILABLE`、`STORAGE_UNAVAILABLE` 或 `CAPACITY_EXCEEDED` 被拒绝，请一分钟后重复第 2 ~ 4 步。`MESSAGE_STATE_CONFLICT` 表示已经有其他人重新投递了这条消息。

**如果是消息本身有误**，例如 URL、凭证或 payload 错误，它永远不会成功。请让应用用新的 `Idempotency-Key` 提交修正后的消息，失败的消息会在 7 天后删除。

## 怎样确认已经恢复

```bash
to=$((($(date +%s) + 60) * 1000))
cursor=
failed=0
for _ in $(seq 100); do
  page=$(curl -fsS -H "Authorization: Bearer $DELAYMESH_ADMIN_TOKEN" \
    "$DELAYMESH_ADMIN_URL/admin/v1/messages?status=failed&from=$((to - 86400000))&to=$to&limit=100$cursor")
  failed=$((failed + $(echo "$page" | jq '.items | length')))
  cursor=$(echo "$page" | jq -r 'if .has_more then "&cursor=" + (.next_cursor | @uri) else "" end')
  if [ -z "$cursor" ]; then break; fi
done
echo "failed: $failed"
jq -ne --argjson failed "$failed" '$failed == 0'
```

`true`：最近 24 小时内没有失败的消息。如果有一些消息只能保留，结果会一直是 `false`，这时请确认数量不再增长。

重新投递的消息最长约 16 分钟后才会再次失败，请在此之后再检查一次。

## 预防

- 对于会自行恢复的问题，让目标返回 503，而不是 400、401 或 404，见[接收消息](../guide/receiving.zh-CN.md#返回结果)。
- 更换签名密钥和凭证时避免出现空档，见[安全](../deploy/security.zh-CN.md)。
- 使用新的目标之前，先用一条消息测试。
- 如果目标可能停止超过 16 分钟，请事先约定由谁、在多长时间内重新投递失败的消息。

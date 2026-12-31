# 投递积压

[English](delivery-backlog.md) | 简体中文

消息已经到期，但没有送达。消息不会因此丢失。首先要区分三种原因：目标慢或出错、同时到期的消息太多，还是节点的处理能力不足。

## 现象和告警

- 触发告警 `DelayMeshDeliveryLate`：超过 1% 的首次投递晚了 5 秒以上。
- 目标迟迟收不到消息，或完全收不到。
- 指标 `delaymesh_delivery_waiting` 持续增长，不回到 0。

如果同时触发了 `DelayMeshRedisUnavailable` 或 `DelayMeshFrequentFailovers`，请先处理 [Redis 不可用](redis-unavailable.zh-CN.md)或 [Leader 频繁切换](leader-changes.zh-CN.md)，积压只是它们的结果。

## 影响

- 消息会迟到，但仍然至少投递一次。
- 一个目标变慢，对其他目标影响很小：每个节点对同一目标最多同时投递 200 条，全部目标合计 1,000 条。如果有多个目标同时变慢，可能占满这 1,000 条，这时所有消息都会迟到。
- 如果目标持续约 16 分钟不可用，消息会用完全部重试，变为 `failed`，见[大量投递失败](many-failures.zh-CN.md)。

## 怎样确认

以下命令统计在 30 秒 ~ 1 小时前到期、至今没有结束的消息，最多检查 2,000 条。

```bash
now=$(($(date +%s) * 1000))
late=$(
  for status in pending delivering; do
    cursor=
    for _ in $(seq 10); do
      page=$(curl -fsS -H "Authorization: Bearer $DELAYMESH_ADMIN_TOKEN" \
        "$DELAYMESH_ADMIN_URL/admin/v1/messages?status=$status&from=$((now - 3600000))&to=$((now - 30000))&limit=100$cursor")
      echo "$page" | jq -c '.items[]'
      cursor=$(echo "$page" | jq -r 'if .has_more then "&cursor=" + (.next_cursor | @uri) else "" end')
      if [ -z "$cursor" ]; then break; fi
    done
  done
)
echo "$late" | jq -rs --argjson now "$now" '
  group_by([.sink_type, .business_tag, .status, .next_attempt_at > $now, .last_error])[]
  | "\(length)  \(.[0].sink_type)  \(.[0].business_tag // "-")  \(
      if .[0].status == "delivering" then "being delivered"
      elif .[0].next_attempt_at > $now then "waits for a retry"
      else "waits for its turn" end)  \(.[0].last_error // "-")"'
echo "$late" | jq -es 'length > 20'
```

`true`：迟到的消息超过 20 条。前面几行列出数量、Sink、`business_tag`、在等什么（being delivered：正在投递；waits for a retry：等待重试；waits for its turn：排队），以及最近的错误。如果你的集群平时就有一些重试，请与正常时的数量比较。

以下是这个节点上各种 Sink 的投递情况。请逐个节点查看：

```bash
curl -fsS "$DELAYMESH_ADMIN_URL/metrics" |
  awk '/^delaymesh_delivery_(waiting|inflight)[{ ]/ || /^delaymesh_delivery_duration_seconds_(sum|count)[{ ]/'
```

| 情况 | 原因 |
|---|---|
| 大部分消息在等待重试或正在投递，并且常有 `HTTP_TIMEOUT: ...`、`HTTP_503: ...` 等错误 | **目标慢或出错** |
| 大量消息在排队，`delaymesh_delivery_inflight` 接近 200 或 1,000，目标的响应很快，并且从某个时刻开始，例如整点 | **同时到期的消息太多** |
| 大量消息在排队，`delaymesh_delivery_inflight` 很低，节点的 CPU 繁忙 | **节点的处理能力不足** |

投递的平均耗时为 `sum` 除以 `count`，单位为秒。

## 处理步骤

**不要这样做：**

- 不要重启节点。投递不会因此变快，正在进行的投递反而可能重复。
- 目标很慢时不要调大并发限制，它会同时收到更多请求。
- 不要重新提交这些消息，否则目标会收到两次。

**目标慢或出错**：修复目标，或为它扩容。消息会在各自的下一次重试时送达，最多等待约 10 分钟。如果目标的响应时间超过 `timeout_ms`，让它先保存消息、再处理业务，见[接收消息](../guide/receiving.zh-CN.md#返回结果)。

**同时到期的消息太多**：如果数量在减少，等待即可。如果目标能承受更多请求，调大 `DELAYMESH_DELIVERY_MAX_INFLIGHT_PER_DESTINATION`；总数也达到上限时，再调大 `DELAYMESH_DELIVERY_MAX_INFLIGHT`，然后[逐个重启节点](../deploy/operations.zh-CN.md)。

**节点的处理能力不足**：增加 CPU 或节点，见[扩容和缩容](scaling.zh-CN.md)。新节点会接管一部分已有的时间轮，因此对已经积压的消息也有效。

查看各时间轮的待投递消息数，判断负载是否均匀：

```bash
curl -fsS -H "Authorization: Bearer $DELAYMESH_ADMIN_TOKEN" "$DELAYMESH_ADMIN_URL/admin/v1/timewheels" |
  jq -r '.items[] | "time wheel \(.tw_id)  \(.leader // "no Leader")  \(.status)  pending \(.pending // "?")  being delivered \(.inflight // "?")"'
```

没有 Leader 的时间轮不会投递消息，见 [Leader 频繁切换](leader-changes.zh-CN.md)。

## 怎样确认已经恢复

```bash
now=$(($(date +%s) * 1000))
late=0
for status in pending delivering; do
  cursor=
  for _ in $(seq 10); do
    page=$(curl -fsS -H "Authorization: Bearer $DELAYMESH_ADMIN_TOKEN" \
      "$DELAYMESH_ADMIN_URL/admin/v1/messages?status=$status&from=$((now - 3600000))&to=$((now - 30000))&limit=100$cursor")
    late=$((late + $(echo "$page" | jq '.items | length')))
    cursor=$(echo "$page" | jq -r 'if .has_more then "&cursor=" + (.next_cursor | @uri) else "" end')
    if [ -z "$cursor" ]; then break; fi
  done
done
echo "late: $late"
jq -ne --argjson late "$late" '$late <= 20'
```

`true`：迟到的消息不超过 20 条。结果为 `false` 时，每分钟重复一次，数量应当不断减少。最后一些消息要等到下一次重试，所以目标恢复后可能还需要几分钟。

然后检查这段时间是否有消息最终失败：[大量投递失败](many-failures.zh-CN.md)。

## 预防

- 让目标尽快返回，耗时的工作放到之后处理。
- 不要求准时的消息可以错开时间，例如在 `delay_seconds` 上增加几分钟以内的随机值。
- 测量目标和节点每秒能处理多少次投递，并为节点故障留出余量。
- 定期在监控面板中查看 `delaymesh_delivery_lag_seconds` 和 `delaymesh_delivery_waiting`。

# 扩容和缩容

[English](scaling.md) | 简体中文

集群接近上限时增加节点。减少节点时每次只停止一个，全部完成后再减少时间轮。

## 现象和告警

出现以下情况时，需要增加节点：

- 触发告警 `DelayMeshTimeWheelNearlyFull`：某个时间轮的待投递消息连续 10 分钟超过 40 万条。达到 50 万条后，它不再接收消息；
- 提交返回 503 和 `CAPACITY_EXCEEDED`；
- 节点的 CPU 繁忙，并因此导致[投递积压](delivery-backlog.zh-CN.md)。

如果**永久**减少了节点，并且平均每个节点的 `active` 时间轮超过 4 个，或超过 `DELAYMESH_TIMEWHEELS_PER_NODE` 的值，则需要减少时间轮。

## 影响

| | |
|---|---|
| 时间轮已满 | 它拒绝新消息，已有的消息照常投递 |
| 增加节点 | 一部分时间轮更换 Leader，每次两个，不丢失消息。新的时间轮分担**新**消息，等待中的消息留在原处 |
| 减少时间轮 | 多余的时间轮不再接收新消息，但会投递完已有的消息 |
| **不**减少时间轮 | 一切正常，只是每个节点的时间轮比平时多 |

## 怎样确认

以下命令显示所有节点和时间轮，待投递消息最多的时间轮在最前面：

```bash
curl -fsS -H "Authorization: Bearer $DELAYMESH_ADMIN_TOKEN" "$DELAYMESH_ADMIN_URL/admin/v1/cluster" |
  jq -r '"connected: \(.connected), nodes: \(.nodes | length)",
    (.nodes[] | "\(.node_id)  \(.status)  leads \(.leaders), follows \(.followers)")'
curl -fsS -H "Authorization: Bearer $DELAYMESH_ADMIN_TOKEN" "$DELAYMESH_ADMIN_URL/admin/v1/timewheels" |
  jq -r '.items | sort_by(-(.pending // 0))[]
    | "time wheel \(.tw_id)  \(.lifecycle)  \(.status)  \(.leader // "no Leader")  pending \(.pending // "?")"'
```

| `lifecycle` | 含义 |
|---|---|
| `creating` | 新建，还没有接收消息 |
| `active` | 正在使用。默认每个节点 4 个 |
| `retiring` | 不再接收新消息，继续投递已有的消息 |
| `deleting` | 已经清空，正在删除 |

## 处理步骤

**不要这样做：**

- **节点只是暂时离开时不要减少时间轮**，例如故障或升级期间。
- 不要同时停止多个节点，否则它们的消息会迟到。
- ETCD 不可用时，不要增加或减少节点。

### 增加节点

1. 确认 Redis 的内存足够，投递目标也能承受更多请求。
2. 启动新节点，配置和插件与其他节点相同，见[运维](../deploy/operations.zh-CN.md#增加节点)。
3. 等待。最后一个节点启动 30 秒后，集群开始给它分配时间轮，并创建新的时间轮。

如果某个时间轮已经接近上限，新节点的作用来得很慢，因为已有的消息不会移动。节点和 Redis 的内存足够时，请同时在所有节点上调大 `DELAYMESH_TIMEWHEEL_MAX_PENDING`，并修改告警的阈值。

还要检查为什么有这么多消息。投递失败或积压时，消息会一直处于待投递状态，应当先解决这个问题。

### 减少节点

**1. 确认剩下的节点能承担全部负载**，并且其中一个故障时仍然足够：检查 CPU、内存和待投递的消息数，见[运行要求](../deploy/requirements.zh-CN.md#容量估算)。估算每个节点的待投递消息数时，请用**所有**时间轮的待投递消息总数除以剩下的节点数。时间轮不会随节点一起减少：多余的时间轮会保留到其中的消息处理完为止。

**2. 停止节点**，每次一个。每次停止后，等待其他节点全部就绪、每个时间轮的状态都是 `running`，见[运维](../deploy/operations.zh-CN.md#减少节点)。

**3. 核对节点数量**，确认与希望保留的数量一致。所有节点都必须就绪：

```bash
nodes=$(curl -fsS -H "Authorization: Bearer $DELAYMESH_ADMIN_TOKEN" "$DELAYMESH_ADMIN_URL/admin/v1/cluster" |
  jq '[.nodes[] | select(.status == "ready")] | length')
echo "ready nodes: $nodes"
```

**只有与希望保留的节点数量一致时才继续。** 如果只是有节点暂时缺席，请等它回来。

**4. 减少时间轮。** 返回的时间轮从现在起不再接收新消息。如果为空，说明没有需要减少的时间轮。

```bash
curl -sS "$DELAYMESH_ADMIN_URL/admin/v1/timewheels/shrink" \
  -H "Authorization: Bearer $DELAYMESH_ADMIN_TOKEN" \
  -H 'Content-Type: application/json' \
  -d "{\"node_count\": $nodes}" | jq -c 'if .tw_ids then . else ., error("the request was rejected") end'
```

如果返回错误码 `NODE_COUNT_MISMATCH`，说明期间有节点加入或离开，没有做任何修改。请从第 3 步重新开始。

这个操作可以随时重复。以后再增加节点时，会优先重新启用 `retiring` 的时间轮，然后才创建新的。

### 为什么时间轮长时间处于 `retiring`

这是正常的。满足以下条件后，时间轮才会删除：

- 其中的消息全部结束，最长需要 30 天，即最长的延时；
- 消息的状态也已过期，默认还需要 7 天。

因此最长需要 37 天。它几乎不占用资源，不需要任何处理。绝不要删除它在 Redis 中的 key。以下命令显示每个时间轮还有多少消息：

```bash
curl -fsS -H "Authorization: Bearer $DELAYMESH_ADMIN_TOKEN" "$DELAYMESH_ADMIN_URL/admin/v1/timewheels" |
  jq -r '.items[] | select(.lifecycle == "retiring") | "time wheel \(.tw_id)  \(.leader // "no Leader")  pending \(.pending // "?")"'
```

## 怎样确认已经恢复

以下命令最多等待一分钟，直到所有节点就绪，并且每个时间轮都在运行，有 Leader 和 Follower：

```bash
admin() {
  curl -fsS --max-time 15 -H "Authorization: Bearer $DELAYMESH_ADMIN_TOKEN" "$DELAYMESH_ADMIN_URL/admin/v1$1"
}
deadline=$((SECONDS + 60))
result=
while [ "$result" != true ] && [ "$SECONDS" -lt "$deadline" ]; do
  result=
  cluster=$(admin /cluster) || cluster=
  wheels=$(admin /timewheels) || wheels=
  if [ -n "$cluster" ] && [ -n "$wheels" ]; then
    result=$(jq -n --argjson cluster "$cluster" --argjson wheels "$wheels" '
      $cluster.connected and all($cluster.nodes[]; .status == "ready")
      and ($wheels.items | length) > 0
      and all($wheels.items[]; .status == "running" and .leader != null
        and (.follower != null or ($cluster.nodes | length) == 1))') || result=
  fi
  if [ "$result" != true ]; then sleep 2; fi
done
printf '%s' "$cluster" | jq -r '"nodes: \(.nodes | length)"' || true
printf '%s' "$wheels" | jq -r '.items | group_by(.lifecycle)[] | "\(.[0].lifecycle): \(length)"' || true
echo "${result:-unknown}"
[ "$result" = true ]
```

`unknown`：有请求失败，请检查地址和 Token。

`true`：集群已经稳定。`active` 的时间轮应为每个节点 4 个。增加节点后，需要几分钟才能让所有节点都分到时间轮。

如果是因为 `DelayMeshTimeWheelNearlyFull`，请再查看待投递的消息数：它应当减少，至少增长得更慢。

## 预防

- [估算](../deploy/requirements.zh-CN.md#容量估算)会有多少消息等待，并定期与上限比较。延时变长与消息变多的效果相同。
- 在待投递消息达到 40 万条之前增加节点，因为已有的消息不会移动。
- 留出余量，让集群在缺少一个节点时仍能承担负载。

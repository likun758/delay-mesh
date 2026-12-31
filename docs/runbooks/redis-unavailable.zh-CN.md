# Redis 不可用

[English](redis-unavailable.md) | 简体中文

所有消息都保存在 Redis 中。没有 Redis，DelayMesh 既不接收也不投递消息。**请恢复 Redis，让节点继续运行**，之后它们会自动恢复工作。

## 现象和告警

- 提交、查询和取消返回 503，错误码为 `STORAGE_UNAVAILABLE`。
- 所有节点的 `/ready` 返回 503，负载均衡器没有可用的节点。
- 触发告警 `DelayMeshRedisUnavailable`；持续较久时，还会触发 `DelayMeshLoadingBehind`。
- 日志中有事件 `dependency.unavailable`，其中 `dependency` 为 `redis`。

如果只触发了 `DelayMeshLoadingBehind`，Redis 很可能可以访问，但是很慢。请直接从[处理步骤](#处理步骤)开始。

## 影响

| | |
|---|---|
| 新消息 | 被拒绝。返回 `STORAGE_UNAVAILABLE` 时，消息仍有可能已经保存 |
| 等待中的消息 | 仍在 Redis 中。这段时间到期的消息，恢复后才投递 |
| 正在进行的投递 | 结果可能没有保存，这些消息会再次投递 |
| 发生了主从切换 | 最后的几次写入可能丢失：刚接收的消息、取消、投递结果，以及 `Idempotency-Key` 的记录 |

**故障持续超过 7 天时，消息会丢失**，因为 Redis 会在消息到期 7 天后删除它们。

## 怎样确认

```bash
ready=$(curl -sS --max-time 10 "$DELAYMESH_ADMIN_URL/ready") || ready=
printf '%s\n' "$ready"
result=$(printf '%s' "$ready" | jq 'if .status == "ready" or .status == "not_ready"
  then any(.reasons[]?; . == "REDIS_UNAVAILABLE") else empty end') || result=
echo "${result:-unknown}"
[ "$result" = true ]
```

`true`：这个节点无法读取 Redis。请再检查其他节点。如果只有一个节点有问题，检查它的网络和 Redis 配置。

`false`，但提交返回 `STORAGE_UNAVAILABLE`：Redis 可以读取，但很可能拒绝写入，`/ready` 发现不了这种情况。通常是 Redis 内存已满，或者副本数量不满足 `min-replicas-to-write`。直接检查 Redis：

```console
redis-cli -h redis.example.internal ping
redis-cli -h redis.example.internal info memory | grep -E '^(used_memory_human|maxmemory_human|maxmemory_policy):'
redis-cli -h redis.example.internal info replication
```

`unknown`：节点没有正常响应，这不能说明 Redis 的状态。请检查地址，以及节点是否在运行。

## 处理步骤

**不要这样做：**

- 不要重启节点。没有 Redis，它们无法重新就绪。
- 不要为了腾出内存而修改 `maxmemory-policy`，Redis 会因此删除消息。
- 不要执行 `FLUSHALL` 或 `FLUSHDB`，也不要删除以 `delaymesh:` 开头的 key。
- 不要用一个空的 Redis 代替原来的。节点会接收新消息，但原有的消息都不在了。

**1. 恢复 Redis。**

| 情况 | 处理 |
|---|---|
| Redis 没有运行 | 查看它的日志，用原来的数据目录启动 |
| 内存已满 | 调大 `maxmemory`，或增加服务器内存。如果有其他应用共用这个 Redis，清理它们的数据 |
| 主节点故障 | 由 Sentinel 或 Redis 集群提升副本，节点会自动找到新的主节点 |
| Redis 正常，但节点无法访问 | 检查网络、防火墙、密码，以及配置项 `DELAYMESH_REDIS_MODE` 和 `DELAYMESH_REDIS_NODES` |
| Redis 很慢 | 检查 `SLOWLOG`、CPU、AOF 所在的磁盘，以及共用它的其他应用 |

**2. 查看节点是否已经恢复访问。** 以下是这个节点启动以来对 Redis 的请求数，按操作和结果统计。重复执行命令，应当只有 `success` 的数字在增长。

```bash
curl -sS "$DELAYMESH_ADMIN_URL/ready" | jq -c .
curl -fsS "$DELAYMESH_ADMIN_URL/metrics" |
  awk '/^delaymesh_dependency_requests_total[{]/ && /dependency="redis"/'
```

**3. 如果发生了主从切换**，或者 Redis 是从较早的数据启动的，请通知提交消息的应用：用**相同的 `Idempotency-Key`** 重新提交故障前最后几秒的消息。如果 key 的记录还在，不会产生第二条消息。**如果恰好只丢失了这条记录，就会有两条 ID 不同的消息**：在 Redis Cluster 中，记录和消息可能位于不同的主节点。这时接收方需要根据内容识别重复，例如订单号。见[幂等提交](../guide/idempotency.zh-CN.md)。

**4. 如果 Redis 的数据已经丢失，但有备份**，请停止全部节点，恢复备份，再启动节点。备份之后送达的消息会再次投递，备份之后提交的消息则已丢失。

## 怎样确认已经恢复

需要 10 秒：

```bash
failures() {
  curl -fsS --max-time 10 "$DELAYMESH_ADMIN_URL/metrics" |
    awk '/^delaymesh_dependency_requests_total[{]/ && /dependency="redis"/ {
        found = 1
        if (/result="failure"/) sum += $NF
      }
      END { if (found) print sum + 0 }'
}
before=$(failures) || before=
sleep 10
after=$(failures) || after=
ready=$(curl -sS --max-time 10 "$DELAYMESH_ADMIN_URL/ready" | jq -r '.status // empty') || ready=
echo "status: ${ready:-unknown}, failed requests before and after 10 seconds: ${before:-unknown}, ${after:-unknown}"
if [ -z "$ready" ] || [ -z "$before" ] || [ -z "$after" ]; then result=unknown
elif [ "$ready" = ready ] && [ "$before" = "$after" ]; then result=true
else result=false; fi
echo "$result"
[ "$result" = true ]
```

`true`：这个节点可以读取 Redis，并且这段时间没有失败的请求。请再检查其他节点，并确认真实的提交能够成功：如果没有写入，就看不出内存已满。

`unknown`：**这不代表已经恢复。** 节点没有响应，或者它的 `/metrics` 为空。

接下来会集中投递大量已经到期的消息，用[投递积压](delivery-backlog.zh-CN.md)中的方法查看它们是否在减少。

## 预防

- 把 `maxmemory-policy` 设为 `noeviction`，启用 AOF，并使用带副本的 Sentinel 或 Redis 集群，见[运行要求](../deploy/requirements.zh-CN.md)。
- 为 Redis 内存设置告警，例如 70%。DelayMesh 没有提供这项告警。
- 让应用提交时携带 `Idempotency-Key`，并在收到 503 后重试。
- `/ready` 只用来决定请求发往哪里，不能用来决定是否重启节点。

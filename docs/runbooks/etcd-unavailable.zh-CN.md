# ETCD 不可用

[English](etcd-unavailable.md) | 简体中文

节点通过 ETCD 协调各个时间轮由谁担任 Leader。没有 ETCD 时，一切保持现状并继续工作。**请恢复 ETCD，在此之前不要重启任何节点。**

## 现象和告警

- 触发告警 `DelayMeshEtcdDisconnected`，指标 `delaymesh_etcd_connected` 为 0。
- 管理台提示集群状态不是最新的。
- 消息仍然正常接收和投递，`/ready` 仍然返回 200。
- 日志中有事件 `dependency.unavailable`，其中 `dependency` 为 `etcd`。

## 影响

| | |
|---|---|
| 提交、查询、取消和投递 | 照常进行，每个 Leader 继续负责自己的时间轮 |
| 此时有节点故障或停止 | **没有节点接管它的时间轮**，其中的消息要等 ETCD 恢复后才能投递 |
| 此时启动节点 | 节点等待 ETCD，不会就绪 |
| 增加节点、负载均衡、减少时间轮 | 无法进行 |

因此消息暂时不受影响，但集群已经无法承受第二个故障。

## 怎样确认

```bash
admin() {
  curl -fsS --max-time 15 -H "Authorization: Bearer $DELAYMESH_ADMIN_TOKEN" "$DELAYMESH_ADMIN_URL/admin/v1$1"
}
result=$(admin /cluster | jq 'if .connected == null then empty else .connected == false end') || result=
echo "${result:-unknown}"
[ "$result" = true ]
```

`true`：这个节点没有连接到 ETCD。请再检查其他节点：

- **只有一个节点**：ETCD 正常。检查这个节点的网络，以及以 `DELAYMESH_ETCD_` 开头的配置项。其他节点已经接管了它的工作。
- **所有节点**：直接检查 ETCD：

```console
export ETCDCTL_API=3 ETCDCTL_ENDPOINTS=etcd-1.example.internal:2379,etcd-2.example.internal:2379,etcd-3.example.internal:2379
etcdctl endpoint health
etcdctl endpoint status --write-out=table
etcdctl alarm list
```

`unknown`：节点没有正常响应，这不能说明 ETCD 的状态。请检查地址和 Token，或换一个节点再试。

## 处理步骤

**不要这样做：**

- 不要重启或停止节点，也不要开始或继续升级。此时退出的节点没有其他节点接管，没有 ETCD 也无法重新启动。
- 不要为了让 ETCD 重新运行而删除它的数据，除非数据已经无法恢复。

**1. 恢复 ETCD。**

| 情况 | 处理 |
|---|---|
| 故障的成员不到一半 | ETCD 仍可工作，更换故障的成员 |
| 故障的成员达到一半或更多 | 用原来的数据重新启动它们 |
| 出现 `NOSPACE` 告警 | 压缩并整理 ETCD 的数据，或调大配额，然后执行 `etcdctl alarm disarm` |
| 成员都在运行，但自身的 leader 反复切换 | 检查磁盘延迟和成员之间的网络 |
| 拒绝访问 | 检查 `DELAYMESH_ETCD_USERNAME` 和该用户的权限 |

**2. 等待节点重新连接。** 节点会在几秒内自动连接。以下命令最多等待 100 秒：

```bash
admin() {
  curl -fsS --max-time 15 -H "Authorization: Bearer $DELAYMESH_ADMIN_TOKEN" "$DELAYMESH_ADMIN_URL/admin/v1$1"
}
for _ in $(seq 50); do
  connected=$(admin /cluster | jq '.connected') || connected=
  if [ "$connected" = true ]; then break; fi
  sleep 2
done
echo "connected: ${connected:-unknown}"
```

**3. 检查是否缺少节点。** 所有节点约 10 秒内重新注册。之后，仍未出现的节点的时间轮由其他节点接管。

```bash
curl -fsS -H "Authorization: Bearer $DELAYMESH_ADMIN_TOKEN" "$DELAYMESH_ADMIN_URL/admin/v1/cluster" |
  jq -r '.nodes[] | "\(.node_id)  \(.status)  leads \(.leaders), follows \(.followers)"'
```

**4. 检查 ETCD 是否丢失了数据。** 如果在没有多数成员保有原来数据的情况下，用空的数据目录或备份启动了成员，就丢失了数据。Controller 的日志也能说明这一点：ETCD 中缺少的时间轮会带有以下文字，通常紧跟在事件 `controller.elected` 之后：

```console
grep 'missing in ETCD, but not in the storage' delaymesh.log
```

较早的备份可能包含全部时间轮，这时不会出现这段文字。**如果 ETCD 的数据已经丢失，或是从备份恢复的**，请停止**全部**节点，让 ETCD 运行起来，再启动全部节点。消息不会丢失：第一个启动的节点会根据 Redis 恢复时间轮。不能让节点一直运行，因为它们记住的状态比 ETCD 中的更新。节点停止期间不会投递消息。如果之前减少过时间轮，需要[再执行一次](scaling.zh-CN.md)。

## 怎样确认已经恢复

```bash
admin() {
  curl -fsS --max-time 15 -H "Authorization: Bearer $DELAYMESH_ADMIN_TOKEN" "$DELAYMESH_ADMIN_URL/admin/v1$1"
}
cluster=$(admin /cluster) || cluster=
wheels=$(admin /timewheels) || wheels=
printf '%s' "$cluster" | jq -r '"connected: \(.connected), nodes: \(.nodes | length)"' || true
printf '%s' "$wheels" | jq -r '"time wheels: \(.items | length), running: \([.items[] | select(.status == "running")] | length)"' || true
result=
if [ -n "$cluster" ] && [ -n "$wheels" ]; then
  result=$(jq -n --argjson cluster "$cluster" --argjson wheels "$wheels" '
    $cluster.connected and all($cluster.nodes[]; .status == "ready")
    and ($wheels.items | length) > 0
    and all($wheels.items[]; .status == "running" and .leader != null
      and (.follower != null or ($cluster.nodes | length) == 1))') || result=
fi
echo "${result:-unknown}"
[ "$result" = true ]
```

`unknown`：**这不代表已经恢复。** 有请求失败。

`true`：节点已连接到 ETCD，所有已注册的节点都已就绪，每个时间轮都有 Leader 和 Follower。**请核对节点数量是否与预期一致**：已经离开的节点不会出现在这里。刚恢复时结果为 `false` 是正常的，请在一两分钟内重复执行。

## 预防

- 在不同的机器上运行 3 或 5 个 ETCD 成员，使用低延迟的磁盘，见[运行要求](../deploy/requirements.zh-CN.md)。
- 为 ETCD 本身设置告警：成员故障、数据库大小、磁盘延迟。
- 每次升级和增减节点之前，确认 `connected` 为 `true`。
- 如果有其他应用共用 ETCD，请备份它。DelayMesh 本身不需要这份备份。

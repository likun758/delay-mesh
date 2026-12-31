# 运维手册

[English](README.md) | 简体中文

DelayMesh 出现异常时怎么处理。每篇手册的结构相同：现象、影响、怎样确认、处理步骤、怎样确认已经恢复，以及预防。

## 查找手册

| 告警 | 现象 | 手册 |
|---|---|---|
| `DelayMeshRedisUnavailable` | 提交返回 503，不投递任何消息 | [Redis 不可用](redis-unavailable.zh-CN.md) |
| `DelayMeshLoadingBehind` | 节点不能及时从 Redis 加载后面的消息 | [Redis 不可用](redis-unavailable.zh-CN.md) |
| `DelayMeshEtcdDisconnected` | 集群状态不再变化 | [ETCD 不可用](etcd-unavailable.zh-CN.md) |
| `DelayMeshDeliveryLate` | 消息迟到 | [投递积压](delivery-backlog.zh-CN.md) |
| `DelayMeshFrequentFailovers` | 时间轮反复更换 Leader | [Leader 频繁切换](leader-changes.zh-CN.md) |
| `DelayMeshDeliveriesFailing` | 大量消息的状态为 `failed` | [大量投递失败](many-failures.zh-CN.md) |
| `DelayMeshTimeWheelNearlyFull` | 提交返回 `CAPACITY_EXCEEDED`，或即将如此 | [扩容和缩容](scaling.zh-CN.md) |

多个告警同时触发时，先处理表中最靠前的一个：Redis 故障会引起其他大部分告警。

告警规则和监控面板在 [`observability/`](../../observability/README.md) 中。

## 不要让情况变得更糟

以下操作在几乎所有故障中都是错误的：

- **不要只因为节点未就绪或投递在等待就重启节点。** 原因消除后，它们会自动继续。重启会中断正在进行的投递，而且没有 Redis 和 ETCD 时节点无法启动成功。
- **不要删除 Redis 或 ETCD 中的 key。** 消息只保存在 Redis 中。
- 节点只是暂时离开时，**不要减少时间轮**。

## 准备命令

命令需要 Bash、`curl`、`jq` 和 `awk`。先设置变量：

```console
export DELAYMESH_ADMIN_URL=http://node-1.example.internal:8081
export DELAYMESH_ADMIN_TOKEN=replace-with-an-admin-token
```

| 变量 | 含义 |
|---|---|
| `DELAYMESH_ADMIN_URL` | 管理 API 和指标的地址：**某一个节点**的 8081 端口，不是负载均衡器 |
| `DELAYMESH_ADMIN_TOKEN` | 管理 API 的 Token，即 `DELAYMESH_ADMIN_TOKENS` 中的一个。没有设置 Token 时，填任意值即可 |
| `DELAYMESH_URL` | 业务 API 的地址，8080 端口。只有[使用文档](../guide/README.zh-CN.md)需要 |
| `DELAYMESH_TOKEN` | 业务 API 的 Token。只有使用文档需要 |

- 除了[扩容和缩容](scaling.zh-CN.md)只有最后的检查如此，每篇手册中，“怎样确认”和“怎样确认已经恢复”的命令最后都输出 `true`、`false` 或 `unknown`。`true` 分别表示故障存在，或已经恢复。**`unknown` 两者都不表示**：有请求失败，或者没有检查完全部内容，原因见它前面的输出。请检查地址和 Token，或换一个节点再试。
- 请把命令粘贴到 zsh 或较新的 Bash 中。粘贴较长的命令时，macOS 自带的 Bash 3.2 可能会损坏内容，这时请把命令保存为文件，再用 `source <文件>` 执行，这样变量会保留给后面的命令。
- 同一节的命令请在同一个终端里从上到下执行。
- `/ready` 和 `/metrics` 只反映所访问的节点。如果结果与现象不符，请再检查其他节点。`/admin/v1` 下的接口反映整个集群。
- 在 Kubernetes 中，见[怎样访问管理 API](../deploy/kubernetes.zh-CN.md)。

节点的日志每行是一个 JSON 对象，手册中提到的事件是其中 `event` 字段的值。在文件中查找某个事件：

```console
jq -c 'select(.event == "dependency.unavailable")' delaymesh.log
```

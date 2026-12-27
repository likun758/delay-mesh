# 迭代 14：管理 API

> **里程碑**：M3 · **依赖**：13 · **执行方式**：`loop` · **最后更新**：2026-12-26
>
> 接口见[技术方案 §12.3](../../init/03-technical-design.md#123-管理-api)，列表索引见 [§12.4](../../init/03-technical-design.md#124-消息列表索引)。

## 目录

- [1. 目标](#1-目标)
- [2. 设计说明](#2-设计说明)
- [3. 依赖](#3-依赖)
- [4. 功能与流程](#4-功能与流程)
  - [4.1 写入列表索引](#41-写入列表索引)
  - [4.2 查询列表](#42-查询列表)
  - [4.3 重新投递](#43-重新投递)
  - [4.4 减少时间轮](#44-减少时间轮)
  - [4.5 Token](#45-token)
- [5. 接口](#5-接口)
- [6. 数据与规则](#6-数据与规则)
- [7. 验收](#7-验收)
- [8. 边界](#8-边界)
- [9. 附加约束](#9-附加约束)
- [10. 交付物](#10-交付物)

---

## 1. 目标

管理员可以查询消息列表和投递记录，取消和重新投递消息，查看时间轮和集群，减少时间轮。业务 API 和管理 API 可以分别配置 Token。

对应 FR-5.8、FR-7.10、FR-8，以及[需求文档 §5.4](../../init/02-requirements.md#54-安全) 的 Token 和跨域。

---

## 2. 设计说明

![列表索引](images/14-list-index.svg)

| 选择 | 理由 |
|---|---|
| 查询接口与 `StoragePlugin` 分开，可以不实现 | 列表不影响消息的可靠性，第三方存储插件可以先不支持 |
| 索引允许重复，读取时去重 | 写入可以随意重试和补写，不需要记录进度 |
| 写入在后台进行，提交不等待 | 列表故障时不影响提交（FR-8.4） |
| Leader 每小时补写未来 2 小时的待投递消息 | 后台写入丢失后，消息在到期之前仍会进入索引 |
| 游标是最后一条的位置，不是偏移量 | 翻页期间不断有新消息，偏移量会造成重复和遗漏 |

---

## 3. 依赖

使用 11 的 `ClusterAdmin`、08 的 `MessageService` 和提交流程、04 的 `failed` 索引和 `att` 记录。

本迭代修改以下契约，均为新增：

| 位置 | 新增 |
|---|---|
| `spi` | `MessageQueries`，以及 `StoragePlugin.queries()` |
| `common` | `AdminService` |
| `rpc` | `Redeliver`、`Shrink` 两个操作 |
| `openapi` | `/admin/v1` 的全部接口，以及 Token 的定义 |

---

## 4. 功能与流程

### 4.1 写入列表索引

1. 消息创建成功后，执行创建的节点把 `message_id` 和 `deliver_at` 放入内存队列，队列最多 10,000 条，已满时丢弃；
2. 后台每 200 毫秒或满 500 条时批量写入，失败时重试 3 次后丢弃；
3. 时间轮的 Leader 在接管后和每小时，扫描未来 2 小时的待投递消息并重新写入。这个任务位于 `server`，与时间轮的加载分开执行，失败时等待下一次。

### 4.2 查询列表

1. 校验参数。`cursor` 中的筛选条件与请求不一致时，返回 `INVALID_CURSOR`；
2. 按小时从新到旧，合并同一小时的 16 个分片及其各个 part，按 `deliver_at`、`message_id` 从大到小读取候选；
3. 批量读取状态，跳过已经不存在的，按条件筛选；
4. 达到 `limit` 条、检查了 5,000 条候选，或到达 `from` 时停止，返回结果和游标。

`status=failed` 时，第 2 步改为读取全部时间轮的 `failed` 索引，包括 `retiring` 和 `deleting` 的，其余相同。

结果中的状态来自第 3 步的读取，因此列表可能缺少刚提交的消息，但不会显示过期的状态。

### 4.3 重新投递

逐条处理，互不影响，并发最多 10 条：

1. 交给时间轮的 Leader，转发和拒绝的处理与 08 的取消相同；
2. Leader 以 `TimeWheel.epoch()` 调用 `StoragePlugin.redeliver`，成功后登记到时间轮；
3. 返回每条的结果：`redelivered`，或错误码。

结果不明时该条返回 `STORAGE_UNAVAILABLE`。再次请求时，如果上次已经成功，会得到 `MESSAGE_STATE_CONFLICT`，不会重复。

### 4.4 减少时间轮

1. 本节点是 Controller 时，直接调用 `ClusterAdmin.shrink`；
2. 不是时，根据 `NotControllerException` 用 gRPC 转发一次；没有 Controller 或转发失败时返回 `LEADER_UNAVAILABLE`；
3. 节点数不一致时返回 409 `NODE_COUNT_MISMATCH`，说明文字中包含实际的数量。

### 4.5 Token

- 业务接口使用 `DELAYMESH_API_TOKENS`，管理接口使用 `DELAYMESH_ADMIN_TOKENS`。没有配置的一组不校验，启动时告警。
- 校验在读取请求体之前进行。
- 比较时先计算 SHA-256，再用固定时间的方法比较**全部**已配置的 Token，不在第一个匹配时提前结束。
- `/health`、`/ready` 和 `/metrics` 不校验。

---

## 5. 接口

`openapi/delaymesh-v1.yaml` 增加[技术方案 §12.3](../../init/03-technical-design.md#123-管理-api) 的 7 个接口。列表的参数：

| 参数 | 规则 |
|---|---|
| `from`、`to` | Unix 毫秒；默认为当前时间前后各 24 小时；跨度不超过 7 天 |
| `status`、`sink_type`、`business_tag` | 可选，完全匹配 |
| `limit` | 1 ~ 100，默认 20 |
| `cursor` | 上一页返回的值 |

包 `com.delaymesh.spi.storage`：

```java
public interface MessageQueries {
    /** 写入列表索引；重复写入没有影响。 */
    void index(List<IndexEntry> entries);

    MessagePage list(MessageQuery query);

    /** 最近的投递记录，最新的在前，最多 20 条。 */
    List<AttemptRecord> attempts(MessageRef ref);

    record IndexEntry(String messageId, long deliverAt) {}

    record MessageQuery(
            long from,
            long to,
            MessageStatus status,          // 以下三项可空
            String sinkType,
            String businessTag,
            Position before,               // 从这个位置之后继续，第一页为空
            int limit,
            int maxScanned) {}

    record Position(long deliverAt, String messageId) {}

    record MessagePage(List<MessageState> items, Position next) {}    // next 为空表示没有更多

    record AttemptRecord(
            int attempt, Long startedAt, long finishedAt, String result, String errorCode, String errorSummary) {}    // 中断的投递没有 startedAt
}
```

`StoragePlugin` 增加一个默认方法，已有的插件不需要修改：

```java
default Optional<MessageQueries> queries() { return Optional.empty(); }
```

存储插件没有实现时，消息列表返回空的 `items`，详情中的投递记录为空，并附带响应头 `X-DelayMesh-Unsupported: message-queries`；其他管理接口不受影响。

包 `com.delaymesh.common`：

```java
public interface AdminService {
    MessageQueries.MessagePage list(MessageQueries.MessageQuery query);
    Optional<MessageDetail> detail(String messageId);
    List<RedeliverItem> redeliver(List<String> messageIds);
    List<TimeWheelInfo> timeWheels();
    List<String> shrink(int nodeCount);

    record MessageDetail(MessageState state, List<MessageQueries.AttemptRecord> attempts) {}

    record RedeliverItem(String messageId, ErrorCode error) {}        // error 为空表示成功

    record TimeWheelInfo(ClusterSnapshot.TimeWheelView view, TimeWheelStat stat) {}
}
```

`leader.proto` 的 `LeaderService` 增加 `Redeliver`，另外增加 `ControllerService.Shrink`；`LeaderOperations` 增加对应的 `redeliver` 方法。

---

## 6. 数据与规则

- 索引的 key 和过期时间见[技术方案 §12.4](../../init/03-technical-design.md#124-消息列表索引)。分片的计算与时间桶相同。写入前检查当前 part 的数量，达到 10,000 条后使用下一个。并发写入时允许少量超出。
- 不同 part 中可能有相同的 `message_id`，它们的分数相同，合并时相邻，直接去重。
- 游标为 Base64URL 编码的 JSON，包含格式版本、位置和筛选条件的摘要。不需要签名，它不包含权限信息。
- **管理查询使用单独的 Redis 连接**，同时执行的最多 4 个，超出时等待；单次时限 5 秒，超时返回 503。
- 响应不包含 `destination`、`idempotency_hash`、`trace_parent` 等内部字段。
- 取消、重新投递和减少时间轮输出日志，包含 `request_id`、操作对象和结果。
- `DELAYMESH_ADMIN_CORS_ORIGINS` 包含 `*` 时启动失败。只有管理接口支持跨域，不允许携带 Cookie。

---

## 7. 验收

**最可能出错的情况**：

- 大量消息的 `deliver_at` 相同，翻页时遗漏或重复；
- 筛选条件很少匹配，一次请求扫描了整个索引；
- 时间轮删除后，失败消息的列表报错；
- 查询列表占用了投递使用的连接，投递延迟上升；
- 转发减少时间轮的请求时，Controller 恰好更换；
- Token 正确，但空白或大小写处理不一致；校验失败时在日志中输出了 Token。

运行 `./scripts/verify.sh 14`：

| 编号 | 验收项 | 判定方式 |
|---|---|---|
| 1 | 全部接口的成功和错误响应符合 OpenAPI 文件 | 启动进程，逐项请求 |
| 2 | 10 万条消息，其中 3,000 条的 `deliver_at` 相同，翻完所有页没有遗漏和重复，翻页期间持续提交新消息 | 与提交记录比较 |
| 3 | 筛选条件没有匹配时，单次请求最多检查 5,000 条，`has_more` 为真且可以继续 | 统计 Redis 命令 |
| 4 | 失败消息的列表与状态完全一致，没有延迟；重新投递后立即消失 | 并发测试 |
| 5 | 后台写入全部失败后，消息在到期前仍出现在列表中 | 注入故障，推进时钟 |
| 6 | 列表索引不可用、查询持续超时时，提交和投递不受影响 | 对比吞吐和延迟 |
| 7 | 批量重新投递 100 条，其中部分不存在或状态不符，其余全部送达，`attempt` 继续累加 | 双节点 |
| 8 | 向任意节点请求减少时间轮，结果相同；节点数不一致时返回 409，没有任何修改 | 三节点 |
| 9 | ETCD 断开时，时间轮和集群接口返回最近的数据和更新时间 | 集成测试 |
| 10 | 两种 Token 不能互换；多个 Token 都有效；缺少或错误时返回 401，响应和日志中没有 Token | 参数化测试 |
| 11 | 响应中没有 payload、`sink_config` 和内部字段 | 检查全部响应 |
| 12 | 新的契约测试在内存实现和 Redis 上都通过，已有的测试没有修改 | 运行 04 的全部验收 |

---

## 8. 边界

**不做**：管理台（15）；按时间轮筛选、全文搜索和总数统计；用户体系；修改消息内容；手动移动 Leader。

**允许修改的路径**：

```text
delaymesh-spi/**
delaymesh-common/**
delaymesh-test-support/**
delaymesh-storage-redis/**
delaymesh-router/**
delaymesh-rpc/**
delaymesh-api/**
delaymesh-server/**
openapi/**
```

**需要停止并由维护者决定的情况**：需要修改 `StoragePlugin` 中已有的方法；需要在创建消息的脚本中写入列表索引。

---

## 9. 附加约束

- 管理接口的写操作不直接访问存储，必须经过 Leader 或 Controller。
- 内存存储同样实现 `MessageQueries`，两者使用同一套契约测试。
- OpenAPI 的修改通过兼容性检查，不改变已有的业务接口。

---

## 10. 交付物

- [ ] `MessageQueries` 及其内存和 Redis 实现、契约测试；
- [ ] 索引的写入和补写；
- [ ] `AdminService`、管理控制器、Token 和跨域；
- [ ] gRPC 的两个新操作；
- [ ] OpenAPI 文件；
- [ ] `CHANGELOG.md` 中的变更说明。

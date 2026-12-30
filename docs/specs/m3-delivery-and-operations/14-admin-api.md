# 迭代 14：管理 API

> **里程碑**：M3 · **依赖**：13 · **执行方式**：`loop` · **最后更新**：2026-12-30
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
| 重复写入没有影响 | 写入可以随意重试和补写，不需要记录进度 |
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

1. 消息创建成功或结果不明时，执行创建的节点把 `message_id` 和 `deliver_at` 放入内存队列。幂等键重复（`DUPLICATE`）时也放入，使用已有消息的 ID 和到期时间，可以补上丢失的条目；`ID_CONFLICT` 不放入。队列最多 10,000 条，已满时丢弃；
2. 后台每 200 毫秒或满 500 条时批量写入，失败时重试 3 次后丢弃；
3. 时间轮的 Leader 在接管后和每小时，扫描未来 2 小时的待投递消息并重新写入。本节点丢弃过消息，或上一次补写失败时，下一次改为 1 分钟之后，直到成功。

   扫描得到的是 `next_attempt_at`，重试或重新投递过的消息会因此写在错误的时间上。读取时忽略它们（§4.2），不需要为此逐条读取状态。写入时不更新已存在的条目（`ZADD NX`）：同一个 key 中一条消息只有一个分数，否则补写会覆盖正确的时间，消息从列表中消失。

补写直接分批写入，不经过第 1 步的队列，否则大量补写会占满队列，被当作丢失而反复执行。结果不明的消息如果实际不存在，读取时会跳过。

三步都位于 `server`：它包装 `StoragePlugin.create`，并作为 `LeadershipListener` 得知本节点领导哪些时间轮，其他模块不需要修改。它们使用自己的线程，与时间轮的加载分开；`onAcquired` 只记录需要补写，立即返回且不抛出异常，否则会影响接管。关闭时不等待队列写完。

转发时由 Leader 创建，丢弃消息的节点就是负责补写的节点；Leader 更换后，新的 Leader 在接管时补写。因此丢失的写入通常在 1 分钟内补上，到期时间在 2 小时以后的，最迟在到期前 1 小时出现。到期不足 1 分钟就丢失的不再补写，只影响列表；失败的消息仍在失败列表中。

### 4.2 查询列表

1. 有 `cursor` 时先解析并比较，无法解析，或请求的筛选条件与它不一致时，返回 `INVALID_CURSOR`。只有 `from` 和 `to` 可以省略，省略时取自游标；`status`、`sink_type` 和 `business_tag` 必须与第一页相同，第一页有而现在省略也算不一致。然后校验参数；
2. 按小时从新到旧，合并同一小时的 16 个分片及其各个 part，按 `deliver_at`、`message_id`（按字节比较）从大到小读取候选；
3. 批量读取状态，跳过已经不存在的，以及 `deliver_at` 与索引中的时间不同的，按条件筛选；
4. 达到 `limit` 条、检查了 5,000 条候选，或到达 `from` 时停止，返回结果和游标。候选的数量包括被跳过的。

从游标继续时，在每个 part 中按排名直接定位（对相同分数的一段二分查找），不逐条跳过：同一毫秒到期的消息可能有几十万条，逐条跳过会使每一页都超时。查找期间索引可能增长，找到的位置可能偏前，因此仍要忽略不在游标之后的条目。

游标指向最后**检查**的候选，而不是最后返回的消息，否则没有匹配时无法继续。到达 `from` 后没有游标。`limit` 条恰好是最后几条时，允许再返回一个指向空页的游标。

`status=failed` 时，第 2 步改为读取全部时间轮的 `failed` 索引，包括 `retiring` 和 `deleting` 的，其余相同。

结果中的状态来自第 3 步的读取，因此列表可能缺少刚提交的消息，但不会显示过期的状态。

### 4.3 重新投递

逐条处理，互不影响，并发最多 10 条：

1. 交给时间轮的 Leader，转发和拒绝的处理与 08 的取消相同；时间轮达到待投递上限时返回 `CAPACITY_EXCEEDED`，与提交相同。`retiring` 的时间轮可以重新投递；`deleting` 的也可以，与取消相同，不检查生命周期：未过期的失败消息会阻止它关闭；已永久关闭或删除的返回 `MESSAGE_NOT_FOUND`；
2. Leader 以 `TimeWheel.epoch()` 调用 `StoragePlugin.redeliver`，成功后登记到时间轮。结果不明时也以当前时间登记：否则消息在存储中已经是 `pending`，却要等到约 1 分钟后的定期核对才会投递；如果实际没有执行，登记没有影响；
3. 返回每条的结果：`redelivered`，或错误码。

整个请求开始 10 秒后，不再处理尚未开始的消息，它们返回 `LEADER_UNAVAILABLE`，因此请求在约 20 秒内结束。滚动升级期间，旧版本的 Leader 返回 `UNIMPLEMENTED`；它没有“未执行”的标记，按迭代 03 的规则视为结果不明。

结果不明时该条返回 `STORAGE_UNAVAILABLE`。再次请求时，如果上次已经成功，会得到 `MESSAGE_STATE_CONFLICT`，不会重复。

### 4.4 减少时间轮

1. 本节点是 Controller 时，直接调用 `ClusterAdmin.shrink`；
2. 不是时，根据 `NotControllerException` 用 gRPC 转发一次，时限 12 秒，长于 `ClusterAdmin.shrink` 自己的 10 秒；没有 Controller、转发失败或结果不明时返回 `LEADER_UNAVAILABLE`。可能已经执行，但重复请求总是安全的；
3. 节点数不一致时返回 409 `NODE_COUNT_MISMATCH`，说明文字中包含实际的数量。

### 4.5 Token

- 业务接口使用 `DELAYMESH_API_TOKENS`，管理接口使用 `DELAYMESH_ADMIN_TOKENS`。没有配置的一组不校验，启动时输出一条 WARN，包含变量名。08 中“`DELAYMESH_API_TOKENS` 没有效果”的警告随之删除。
- 请求携带 `Authorization: Bearer <token>`，`Bearer` 不区分大小写，Token 区分。
- 配置中多个 Token 用逗号分隔，去掉两端的空白。每个 Token 为 16 ~ 256 个可见的 ASCII 字符，不含逗号；不符合或有空项时启动失败，错误信息只包含变量名。
- 校验在读取请求体之前进行。
- 管理接口的请求体最大 16 KB，超出时返回 413 `PAYLOAD_TOO_LARGE`；不是 `application/json` 时返回 415，与业务接口相同。
- 比较时先计算 SHA-256，再用固定时间的方法比较**全部**已配置的 Token，不在第一个匹配时提前结束。
- 缺少或错误时返回 401 `UNAUTHORIZED` 和 `WWW-Authenticate: Bearer`，两种情况的响应相同。不存在的路径也先校验。
- `/health`、`/ready` 和 `/metrics` 不校验；跨域的预检请求（`OPTIONS`）不带 Token，也不校验。

---

## 5. 接口

`openapi/delaymesh-v1.yaml` 增加[技术方案 §12.3](../../init/03-technical-design.md#123-管理-api) 的 7 个接口。列表的参数：

| 参数 | 规则 |
|---|---|
| `from`、`to` | Unix 毫秒；默认为当前时间前后各 24 小时；跨度不超过 7 天 |
| `status`、`sink_type`、`business_tag` | 可选，完全匹配 |
| `limit` | 1 ~ 100，默认 20；翻页时可以改变 |
| `cursor` | 上一页返回的值。`from` 和 `to` 可以省略，`limit` 可以改变，其他参数必须与第一页相同 |

- `from` 包含，`to` 不包含，都按 `deliver_at` 比较；`from` 必须小于 `to`。
- 默认的 `from` 和 `to` 随当前时间变化，因此游标包含第一页实际使用的值。带游标的请求可以不传这两个参数；传了就必须与游标中的一致。
- 参数错误返回 400 `INVALID_ARGUMENT`。

响应的内容，字段名和时间格式与业务 API 一致，没有值的字段为 `null`：

| 接口 | 响应 |
|---|---|
| 消息列表 | `items`（业务 API 的 `Message`）、`next_cursor`、`has_more` |
| 消息详情 | `message`（同上）、`attempts`：`attempt`、`started_at`、`finished_at`、`result`、`error_code`、`error_summary`，最新的在前 |
| 取消 | 与业务 API 相同 |
| 重新投递 | `results`，与请求的顺序相同：`message_id`、`result`（`redelivered` 或 `rejected`）、`error_code` |
| 时间轮 | `updated_at`、`connected`、`items`：`tw_id`、`leader`、`follower`、`epoch`、`status`、`lifecycle`、`pending`、`inflight` |
| 减少时间轮 | `tw_ids`，没有多余的时间轮时为空 |
| 集群 | `updated_at`、`connected`、`controller`、`nodes`：`node_id`、`host`、`status`、`started_at`、`leaders`、`followers` |

- `node_count` 必须是不小于 1 的整数，否则返回 400。
- `message_ids` 中有重复，或数量不在 1 ~ 100 之间时返回 400；格式错误的 ID 与不存在的相同，只影响那一条。
- 时间轮的消息数同时读取，总时限 5 秒。读不到时该时间轮的 `pending` 和 `inflight` 为 `null`，仍返回 200：Redis 故障时，管理员更需要看到分布。
- `connected` 为 `false` 时，`updated_at` 是与 ETCD 断开的时间。

包 `com.delaymesh.spi.storage`：

```java
public interface MessageQueries {
    /** 写入列表索引；重复写入没有影响。时间与消息的 deliver_at 不同的条目不会出现在列表中。 */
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
    /** 存储插件是否支持列表和投递记录；不支持时它们为空。 */
    boolean supportsQueries();
    MessageQueries.MessagePage list(MessageQueries.MessageQuery query);
    Optional<MessageDetail> detail(String messageId);
    List<RedeliverItem> redeliver(List<String> messageIds);
    TimeWheelList timeWheels();
    ClusterSnapshot cluster();
    List<String> shrink(int nodeCount);

    record MessageDetail(MessageState state, List<MessageQueries.AttemptRecord> attempts) {}

    record RedeliverItem(String messageId, ErrorCode error) {}        // error 为空表示成功

    record TimeWheelList(long updatedAt, boolean connected, List<TimeWheelInfo> items) {}

    record TimeWheelInfo(ClusterSnapshot.TimeWheelView view, Optional<TimeWheelStat> stat) {}    // 读不到时为空
}
```

失败时抛出 `DelayMeshException`。`AdminService` 由 `router` 实现，它已有访问 Leader 的全部逻辑。

`leader.proto` 的 `LeaderService` 增加 `Redeliver`，另外增加 `ControllerService.Shrink`。已有的方法和工厂方法都保留，较早的验收仍在使用它们；新增：

```java
// com.delaymesh.rpc.LeaderOperations，RedeliverResult 属于 spi
RedeliverResult redeliver(MessageRef ref);

// com.delaymesh.rpc.LeaderClients：请求 controller 节点减少时间轮
List<String> shrink(NodeEndpoint controller, int nodeCount)
        throws NotControllerException, NodeCountMismatchException;

// com.delaymesh.rpc.RpcServer：另外提供 ControllerService
static RpcServer create(int port, LeaderOperations operations, ClusterAdmin admin);

// com.delaymesh.router.RouterModule
AdminService adminService(ClusterAdmin admin);
```

---

## 6. 数据与规则

- 索引的 key 见[技术方案 §12.4](../../init/03-technical-design.md#124-消息列表索引)，在该小时结束后，再过 7 天与 `status-retention` 中较长的一个加 1 天过期。更晚过期的消息可以不在列表中，按 `message_id` 仍能查询。分片的计算与时间桶相同。part 从 0 开始，没有间断，读取时遇到第一个不存在的即结束。
- 写入用一个脚本完成，一次最多 500 条。它同时接收该分片已有的全部 part 和下一个还不存在的 part（它们的 hash tag 相同）。如果执行时下一个 part 已经存在，说明其他节点刚刚写入，或调用方缓存的 part 数已过时：脚本不写入任何内容，并告知调用方，由它增加 part 后重试。这一检查和写入是原子的，所以多个节点同时写入也不会产生重复。
- 脚本跳过已在任意一个 part 中的消息，其余写入实际存在的最后一个，都不存在时写入 part 0（缓存的 part 数可能因 Redis 故障切换丢失数据而偏大，写入更后面的会留下间断，读取不到）；最后一个达到 10,000 条时使用下一个，允许超出一批的数量。只检查正在写入的 part 是不够的：超过 10,000 条后，每次补写都会再增加一份副本，Redis 的内存会持续增长，最终影响提交和投递。
- 游标为 Base64URL 编码的 JSON，不含填充字符，包含格式版本、位置和筛选条件的摘要。不需要签名，它不包含权限信息。
- **管理查询和列表索引的写入使用单独的 Redis 连接**。每个节点同时执行的查询最多 4 个，超出时等待；单次时限 5 秒，包括等待，超时返回 503 `STORAGE_UNAVAILABLE`。
- `StoragePlugin.queries()` 返回的对象也经过 13 的依赖包装，操作名为 `index`、`list` 和 `attempts`。
- 响应不包含 `destination`、`idempotency_hash`、`trace_parent` 等内部字段。
- 取消、重新投递和减少时间轮各输出一条 INFO 日志，`event` 为 `admin.cancelled`、`admin.redelivered`、`admin.shrunk`，包含 `request_id`、`result`，以及 `message_id` 或 `tw_ids`。重新投递每条消息一条，失败的也输出。成功时 `result` 分别为 `cancelled`、`redelivered`、`shrunk`，失败时为错误码。
- `DELAYMESH_ADMIN_CORS_ORIGINS` 包含 `*` 时启动失败。只有 `/admin/v1` 支持跨域，允许的请求头为 `Authorization`、`Content-Type` 和 `X-Request-Id`，不允许携带 Cookie，页面可以读取 `X-Request-Id` 和 `X-DelayMesh-Unsupported`。401 等错误响应同样带有跨域的响应头，否则页面无法得知原因。不在名单中的来源不拒绝，正常处理，只是没有跨域的响应头：同源的 POST 和 DELETE 也会携带 `Origin`，而反向代理后的服务端无法判断是否同源。预检请求返回 204，没有响应体。每一项必须是 `http` 或 `https` 的来源，不含路径。

---

## 7. 验收

**最可能出错的情况**：

- 大量消息的 `deliver_at` 相同，翻页时遗漏或重复；
- 一个分片超过 10,000 条后，每次补写都增加一份副本；多个节点同时写入，或缓存的 part 数过时时，写入了副本；
- 重试过的消息被补写到另一个时间，在列表中出现两次，或原来正确的条目被覆盖；
- 一次查询内分多批读取时，新写入的消息使偏移量移动，同一条被读到两次；
- 重新投递已经执行，但响应丢失，消息没有登记到时间轮；
- 筛选条件很少匹配，一次请求扫描了整个索引；
- 时间轮删除后，失败消息的列表报错；
- 查询列表占用了投递使用的连接，投递延迟上升；
- 转发减少时间轮的请求时，Controller 恰好更换；
- 默认的时间范围每次请求都不同，第二页的游标因此被拒绝；
- Token 正确，但空白或大小写处理不一致；校验失败时在日志中输出了 Token。

运行 `./scripts/verify.sh 14`：

| 编号 | 验收项 | 判定方式 |
|---|---|---|
| 1 | 全部接口的成功和错误响应符合 OpenAPI 文件 | 启动进程，逐项请求 |
| 2 | 10 万条消息，其中 3,000 条的 `deliver_at` 相同，翻完所有页没有遗漏和重复，翻页期间持续提交新消息 | 与提交记录比较 |
| 3 | 筛选条件没有匹配时，单次请求最多检查 5,000 条，`has_more` 为真且可以继续 | 7,000 条都不匹配，第二页才到达末尾 |
| 4 | 失败消息的列表与状态完全一致，没有延迟；重新投递后立即消失 | 同时投递 100 条，在它们失败的过程中反复比较 |
| 5 | 后台写入全部失败，恢复后不重启，2 小时内到期的消息在 2 分钟内出现在列表中 | 使列表索引的 key 无法写入，之后恢复 |
| 6 | 列表索引不可用、查询持续超时时，提交和投递不受影响 | 40 个并发查询期间，提交 1,000 条消息，95% 在 1 秒内返回，95% 在到期后 1 秒内开始投递，全部不超过 3 秒 |
| 7 | 批量重新投递 100 条，其中部分不存在或状态不符，其余全部送达，`attempt` 继续累加；结果不明的也会送达 | 双节点；内存存储注入故障 |
| 8 | 向任意节点请求减少时间轮，结果相同；节点数不一致时返回 409，没有任何修改 | 三节点 |
| 9 | ETCD 断开时，时间轮和集群接口返回最近的数据和更新时间；Redis 断开时，时间轮接口仍返回分布 | 进程测试 |
| 10 | 两种 Token 不能互换；多个 Token 都有效；缺少或错误时返回 401，响应和日志中没有 Token | 参数化测试 |
| 11 | 响应中没有 payload、`sink_config` 和内部字段 | 检查全部响应 |
| 12 | `MessageQueries` 的内存实现和 Redis 实现行为相同 | 同一组测试在两者上运行 |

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
- 内存存储同样实现 `MessageQueries`，两者使用同一套契约测试：`delaymesh-test-support` 中新的 `MessageQueriesContract`，不修改 `StoragePluginContract`。Redis 的实现另外在 Redis Cluster 上运行它：索引和消息状态不在同一个 slot。
- 存储插件不支持查询时的响应头，由 `delaymesh-api` 的模块测试检查；验收无法从进程外产生这种情况。
- OpenAPI 的修改通过兼容性检查，不改变已有的业务接口。

---

## 10. 交付物

- [ ] `MessageQueries` 及其内存和 Redis 实现、契约测试；
- [ ] 索引的写入和补写；
- [ ] `AdminService`、管理控制器、Token 和跨域；
- [ ] gRPC 的两个新操作；
- [ ] OpenAPI 文件；
- [ ] `CHANGELOG.md` 中的变更说明。

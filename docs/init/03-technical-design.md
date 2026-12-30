# DelayMesh 技术方案

> **状态**：Draft · **适用版本**：1.0 · **最后更新**：2026-12-26
>
> 本文说明 DelayMesh 1.0 如何实现。要做什么、如何验收以[需求文档](02-requirements.md)为准，文中的 FR、AC 编号均指该文档；各项需求在本文的位置见 [§16](#16-需求对照)。
>
> 本文给出跨模块的设计和约束。单个模块的完整接口、字段和测试，由对应的迭代规格定义。

## 目录

- [1. 设计要点](#1-设计要点)
- [2. 关键决策](#2-关键决策)
- [3. 整体架构](#3-整体架构)
  - [3.1 系统组成](#31-系统组成)
  - [3.2 一条消息的完整过程](#32-一条消息的完整过程)
  - [3.3 节点内部](#33-节点内部)
  - [3.4 集群规模](#34-集群规模)
- [4. 领域模型与模块契约](#4-领域模型与模块契约)
  - [4.1 领域模型](#41-领域模型)
  - [4.2 模块划分](#42-模块划分)
  - [4.3 模块间接口](#43-模块间接口)
  - [4.4 契约来源](#44-契约来源)
- [5. 存储](#5-存储)
  - [5.1 Redis key](#51-redis-key)
  - [5.2 原子操作](#52-原子操作)
  - [5.3 故障处理](#53-故障处理)
- [6. 集群协调](#6-集群协调)
  - [6.1 节点注册](#61-节点注册)
  - [6.2 Controller 选举](#62-controller-选举)
  - [6.3 ETCD 数据](#63-etcd-数据)
  - [6.4 集群初始化](#64-集群初始化)
- [7. 时间轮](#7-时间轮)
  - [7.1 调度](#71-调度)
  - [7.2 加载与对账](#72-加载与对账)
- [8. 故障切换](#8-故障切换)
  - [8.1 Leader 与 Follower](#81-leader-与-follower)
  - [8.2 接管时的加载](#82-接管时的加载)
  - [8.3 切换过程与耗时](#83-切换过程与耗时)
  - [8.4 计划内交接](#84-计划内交接)
  - [8.5 与 ETCD 断开](#85-与-etcd-断开)
- [9. Controller 与负载均衡](#9-controller-与负载均衡)
  - [9.1 事件处理](#91-事件处理)
  - [9.2 分配规则](#92-分配规则)
  - [9.3 调整分布](#93-调整分布)
  - [9.4 增减时间轮](#94-增减时间轮)
- [10. 消息流程](#10-消息流程)
  - [10.1 消息路由](#101-消息路由)
  - [10.2 提交](#102-提交)
  - [10.3 幂等提交](#103-幂等提交)
  - [10.4 投递](#104-投递)
  - [10.5 下游隔离](#105-下游隔离)
  - [10.6 查询与取消](#106-查询与取消)
- [11. Sink 与重试](#11-sink-与重试)
  - [11.1 插件接口](#111-插件接口)
  - [11.2 HTTP Sink](#112-http-sink)
  - [11.3 Kafka Sink](#113-kafka-sink)
  - [11.4 重试](#114-重试)
  - [11.5 目标限制](#115-目标限制)
- [12. HTTP API 与管理台](#12-http-api-与管理台)
  - [12.1 通用约定](#121-通用约定)
  - [12.2 业务 API](#122-业务-api)
  - [12.3 管理 API](#123-管理-api)
  - [12.4 消息列表索引](#124-消息列表索引)
  - [12.5 管理台](#125-管理台)
- [13. 可观测](#13-可观测)
  - [13.1 指标](#131-指标)
  - [13.2 日志与链路追踪](#132-日志与链路追踪)
  - [13.3 健康检查](#133-健康检查)
- [14. 部署与运行](#14-部署与运行)
  - [14.1 发布产物](#141-发布产物)
  - [14.2 Kubernetes](#142-kubernetes)
  - [14.3 配置](#143-配置)
  - [14.4 运行要求](#144-运行要求)
  - [14.5 升级](#145-升级)
  - [14.6 容量估算与扩缩容](#146-容量估算与扩缩容)
- [15. 风险与待定事项](#15-风险与待定事项)
  - [15.1 风险](#151-风险)
  - [15.2 当前参数](#152-当前参数)
  - [15.3 待定](#153-待定)
- [16. 需求对照](#16-需求对照)

---

## 1. 设计要点

DelayMesh 由一组对等的节点组成。消息在提交时选定一个时间轮，此后归属不变；时间轮的 Leader 负责它的写入、调度和投递。内存中只保存近期到期的索引。整个方案建立在四条规则上：

1. **Redis 是消息的唯一依据。** 内存中的时间轮只负责准时触发，随时可以从 Redis 重建。
2. **投递权以 Redis 中的状态转换为准。** 内存索引多出一条消息没有影响，因为它抢不到投递权；少了一条，由对账补上。
3. **每次更换 Leader 都会增加任期号（`epoch`）。** Redis 拒绝旧任期的写入，旧 Leader 只能写回自己已经发出的投递的结果。因此 ETCD 只决定由谁担任 Leader，不影响已有 Leader 的工作。
4. **协调和存储不自己实现。** 分别交给 ETCD 和 Redis，DelayMesh 专注调度和投递。

---

## 2. 关键决策

| 编号 | 决策 | 备选 | 理由 |
|---|---|---|---|
| D1 | ETCD 做集群协调 | ZooKeeper、Consul | 事务、Watch 和 Lease 正好对应选举、感知和保活三个需求；云原生环境中部署方案成熟 |
| D2 | Redis 做持久化，以插件接入 | MySQL、RocksDB | 写入快，支持脚本原子更新和 TTL，企业普遍已有部署。RocksDB 是嵌入式存储，多节点共享需要另做复制 |
| D3 | 内存时间轮，1.0 使用 Netty `HashedWheelTimer` | 自研多层时间轮、`DelayQueue`、Redis ZSet 轮询 | 插入和取消为 O(1)，实现成熟。它被封装在 `TimeWheel` 接口之后，可以替换。只加载近期到期的消息，内存占用与总积压量无关（§7.2）。ZSet 轮询的取舍见[行业调研](01-industry-research.md) |
| D4 | Follower 只是预先指定的接替者，接管时从 Redis 加载 | Follower 实时同步索引、Raft | 只加载近期消息，读取耗时不到 1 秒，不值得为此维护一套同步协议（§8.1） |
| D5 | 对外 HTTP，节点之间 gRPC | 全部 HTTP 或全部 gRPC | HTTP 接入门槛低；内部调用频繁，用 gRPC 获得强类型契约和更低的开销 |
| D6 | 提交时用一致性哈希选择时间轮，并把时间轮编号写进 `message_id` | 直接哈希到节点；每次按 `message_id` 重新计算 | 节点故障和重启不影响消息的归属；增减时间轮时，已有的消息不需要搬动（§10.1） |
| D7 | Java 21 + Spring Boot 4.1 或更新版本（Spring MVC） | Go、Rust | 目标用户以 Java 技术栈为主，插件开发门槛低；虚拟线程适合大量并发的下游调用 |

依赖只使用仍有开源支持的版本，发布时逐项核对；Spring Boot 4.0 及更早版本的开源支持在 2026 年底前结束。

---

## 3. 整体架构

### 3.1 系统组成

![整体架构](images/tech-architecture.svg)

- **节点对等**：每个节点都能接收请求、运行时间轮和投递消息。
- **Controller 是角色**：由某个普通节点经选举兼任，不需要单独部署。它只决定时间轮的分布，不参与消息的提交和投递。
- **外部依赖**：ETCD 保存成员、选举和时间轮分布；Redis 保存消息。

### 3.2 一条消息的完整过程

1. **提交**：任意节点收到请求，为消息选择一个时间轮，生成 `message_id`，再转发给该时间轮的 Leader（§10.1 ~ §10.3）。
2. **持久化**：Leader 把消息写入 Redis，成功后才返回（§5）。
3. **等待**：近期到期的消息登记到内存中的时间轮，其余留在 Redis，临近到期时再加载（§7）。
4. **投递**：到期后，Leader 先在 Redis 中取得投递权，再调用 Sink（§10.4、§11）。
5. **结束或重试**：成功后进入终态；可重试的失败重新安排时间，回到第 3 步。

如果 Leader 所在的节点在途中故障，另一个节点接管它的时间轮，从 Redis 加载后继续（§8）。增加节点时，一部分时间轮交给新节点，消息本身不搬动（§9.4）。

### 3.3 节点内部

![节点内部模块](images/tech-node-modules.svg)

### 3.4 集群规模

- 生产环境从三个节点起步：一个节点故障后，每个时间轮仍有 Leader 和 Follower。
- 节点数不要求是奇数。选举由 ETCD 保证，奇数要求只针对 ETCD 集群自身。
- **时间轮的数量随节点增加**，默认每个节点 4 个：3 个节点有 12 个，10 个节点有 40 个。新节点因此能分担写入、触发和投递，而单个节点的线程数基本不变（§9.4）。
- 节点增加到一定规模后，瓶颈会转移到 Redis 和下游系统，需要同时扩容。
- 单节点也能运行，此时时间轮只有 Leader，没有 Follower。

---

## 4. 领域模型与模块契约

### 4.1 领域模型

消息分为两部分存放：**内容**创建后不变，**状态**随投递更新。这样查询只读状态，不会接触 payload 和 Sink 配置。

| 部分 | 字段 |
|---|---|
| 内容 | `message_id`、`sink_type`、`sink_config`、`payload` |
| 状态 | `status`、`created_at`、`deliver_at`、`next_attempt_at`、`delivered_at`、`retry_count`、`last_error`、`sink_type`、`business_tag`、`idempotency_hash`（§10.3） |
| 内部状态 | `destination`（下游标识，§10.5）、`attempt`、`attempt_id`、`attempt_epoch`、`lease_until`（§10.4）、`trace_parent`（§13.2） |

- `deliver_at` 是业务指定的到期时间，创建后不变；`next_attempt_at` 是时间轮实际使用的时间，重试时更新。
- `retry_count` 只统计因下游失败安排的重试；`attempt` 统计所有投递，包括故障恢复后的重新投递。
- `tw_id` 是时间轮的编号，从 `message_id` 的前缀读出，不单独保存。**消息所属的时间轮在创建后不变。**

**`message_id`** 的格式是 `<时间轮编号>-<Snowflake>`，例如 `12-7312094817263616`。Snowflake 部分包含 41 位毫秒时间戳、10 位 `worker_id` 和 12 位序号，`worker_id` 由 ETCD 分配（§6.1）。写入时如果发现 ID 已存在，重新生成。对调用方来说，它是一个不透明的字符串，不应解析其中的内容。

### 4.2 模块划分

| 模块 | 职责 | 里程碑 |
|---|---|---|
| `delaymesh-spi` | Sink 和存储插件接口，以及插件用到的模型；对插件开发者公开 | M1 |
| `delaymesh-common` | 内部领域模型、模块间接口 | M1 |
| `delaymesh-rpc` | 内部 proto、gRPC 服务端和客户端 | M1 |
| `delaymesh-storage-redis` | Redis 存储插件 | M1 |
| `delaymesh-cluster` | ETCD 访问、成员、选举、故障切换、Controller | M1、M2 |
| `delaymesh-timewheel` | 时间轮调度、索引的加载与对账 | M1 |
| `delaymesh-router` | 提交、查询、取消的应用逻辑和路由 | M1 |
| `delaymesh-delivery` | 投递权、重试、下游隔离 | M1 |
| `delaymesh-sink-http`、`delaymesh-sink-kafka` | 内置 Sink | M3 |
| `delaymesh-observability` | 指标、日志、链路追踪、健康检查 | M1（接口）、M3 |
| `delaymesh-api` | 业务和管理 HTTP API | M1（业务）、M3（管理） |
| `delaymesh-admin-web` | 管理台前端 | M3 |
| `delaymesh-server` | 组装所有模块并启动 | M1 起 |
| `delaymesh-test-support` | 内存存储、测试 Sink、可控时钟和最小链路测试；不进入发布包 | M1 |

依赖规则：

- 功能模块只依赖 `spi`、`common` 和 `observability` 中的接口，**不依赖其他功能模块的实现**；需要远程调用时可依赖 `rpc`。
- 只有 `delaymesh-server` 可以同时依赖多个实现，由它完成组装。
- 规则由 CI 中的架构测试检查，违反则构建失败。

### 4.3 模块间接口

| 接口 | 作用 | 实现 | 使用者 |
|---|---|---|---|
| `StoragePlugin` | 保存消息，原子更新状态 | `storage-redis` | `router`、`delivery`、`timewheel`、`cluster` |
| `Sink` | 投递到下游 | `sink-http`、`sink-kafka`、第三方插件 | `server`（通过 `SinkRegistry`） |
| `SinkRegistry` | 按 `sink_type` 找到插件，转换并校验配置 | `server` | `router`、`delivery` |
| `TimeWheel` | 登记和移除待触发的消息 | `timewheel` | `router`、`delivery` |
| `TimeWheelRegistry` | 按 `tw_id` 取得本节点的时间轮 | `timewheel` | `router`、`delivery` |
| `MessageService` | 提交、查询和取消的入口 | `router` | `api` |
| `Router` | 为新消息选择时间轮；从 `message_id` 读出 `tw_id` | `router` | `router`、`api` |
| `ClusterView` | 查询本节点的信息（含 `worker_id`）、某个时间轮的 Leader 及其 `epoch`，以及当前的哈希环 | `cluster` | `router`、`server` |
| `LeadershipListener` | 本节点成为 Leader 或不再是 Leader 时得到通知 | `timewheel`、`delivery` | `cluster` |
| `DueMessageHandler` | 接收到期通知 | `delivery` | `timewheel` |

```java
public interface TimeWheel {
    String id();
    long epoch();                         // 本节点接管时的任期，写入存储时使用
    boolean hasCapacity();                // 是否还能接受新消息（§7.1）
    boolean add(ScheduleEntry entry);     // messageId + nextAttemptAt；重复登记时覆盖，超出加载边界时返回 false
    void remove(String messageId);
    void start();
    void stop();
}

public interface ClusterView {
    Optional<LocalNode> localNode();              // 本节点的地址、instance_id 和 worker_id；尚未注册成功时为空
    Optional<Leadership> leaderOf(String twId);   // 节点地址 + epoch + 生命周期；没有可用的 Leader 时为空
    HashRing ring();                              // 当前的哈希环，只包含 active 的时间轮
    void learn(Leadership leadership);            // 记录其他节点告知的 Leader，只接受更新的（§8.5）
    void learn(HashRing ring);
}

public interface DueMessageHandler {
    boolean onDue(ScheduleEntry entry);   // 必须立即返回，不能执行 IO；已在等待或投递中时返回 false
}

public interface LeadershipListener {
    void onAcquired(Leadership leadership, SwitchReason reason);   // 抛出异常表示接管失败
    void onLost(String twId, long epoch);                          // 可能重复调用
}

public interface SinkRegistry {
    PreparedSink prepare(String sinkType, String sinkConfig) throws InvalidConfigException;  // 提交和投递时都调用
}
```

**`LeadershipListener` 按固定顺序通知**：先 `timewheel`，完成 §8.2 的第 1 ~ 3 步；再 `delivery`，完成第 4 步。全部成功后，`cluster` 才把时间轮改为 `running`。不再是 Leader 时顺序相同：`timewheel` 停止调度，`delivery` 清空等待队列。

`StoragePlugin` 按业务动作定义方法，不提供通用的"读取后修改"，由插件保证每个动作的原子性：

```java
public interface StoragePlugin extends AutoCloseable {
    String type();
    void init(PluginContext context);

    CreateResult create(CreateCommand command, long epoch);        // 已创建 / 重复提交 / ID 已被占用
    IdempotencyRecord reserve(IdempotencyRecord record);           // 登记幂等键；已存在时返回原记录
    Optional<IdempotencyRecord> findIdempotency(String keyHash);
    boolean replace(IdempotencyRecord expected, IdempotencyRecord updated);
    Optional<MessageState> findState(MessageRef ref);
    CancelResult cancel(MessageRef ref, long epoch);

    void takeOver(String twId, long epoch);                                           // 更新任期，此后拒绝旧任期的写入
    long currentEpoch(String twId);                                                   // 当前任期，供 Controller 核对
    Optional<ClaimedMessage> claim(MessageRef ref, DeliveryLease lease, long epoch);  // pending → delivering
    boolean complete(DeliveryOutcome outcome);                                        // delivering → 其他状态，只核对 attempt_id
    boolean recover(MessageRef ref, String attemptId, long epoch);                    // 中断的投递：delivering → pending
    RedeliverResult redeliver(MessageRef ref, long epoch);                            // failed → pending

    void scanPending(String twId, TimeRange range, Consumer<ScheduleEntry> consumer);
    List<InflightEntry> findInterrupted(String twId, long now, long epochBefore, int limit);  // 租约已过期，或任期小于 epochBefore

    TimeWheelStat stat(String twId);                               // 待投递数、投递中数、最晚的状态过期时间
    long recount(String twId, long epoch);                         // 根据时间桶重新统计待投递数，并校正 stat
    ClusterMeta loadMeta();                                        // 全部时间轮的编号和 hash_tag，以及下一个编号
    void saveTimeWheel(TimeWheelMeta meta, long nextTwId);         // 已存在时不覆盖；下一个编号只增不减
    void deleteTimeWheel(String twId);
}
```

`MessageRef` 由 `tw_id` 和 `message_id` 组成。写入使用的 `epoch` 来自 `TimeWheel.epoch()`。它已过期时，所有带 `epoch` 参数的写方法抛出 `StaleEpochException`，调用方随即停止该时间轮。元数据中没有的时间轮按已永久关闭处理。调用方只使用 `tw_id`，对应的 `hash_tag` 由插件从元数据中读取并缓存。投递记录和列表索引的查询接口由管理 API 迭代定义。

### 4.4 契约来源

| 契约 | 唯一来源 |
|---|---|
| 业务和管理 HTTP API | `openapi/delaymesh-v1.yaml`，服务端接口和前端客户端由它生成 |
| 节点间 gRPC | `delaymesh-rpc` 中的 `.proto` 文件 |
| 插件接口 | `delaymesh-spi` 中的 Java 接口 |

---

## 5. 存储

### 5.1 Redis key

以 12 号时间轮为例，它的 key 都以 `delaymesh:<cluster>:{tw12-5}:` 开头。`<cluster>` 是集群名（见下），花括号中是该时间轮的 hash tag，在创建时间轮时选定（§6.4）：

| 后缀 | 类型 | 内容 | 过期时间 |
|---|---|---|---|
| `msg:<message_id>` | STRING | 消息内容（JSON） | `next_attempt_at` + 7 天；`delivered`、`cancelled` 时立即删除，`failed` 时保留到状态过期 |
| `st:<message_id>` | HASH | 消息状态 | 未完成：`next_attempt_at` + 7 天；终态：默认再保留 7 天，可配置；带幂等键的消息至少保留到幂等记录过期后 1 小时（§10.3） |
| `att:<message_id>` | LIST | 最近 20 次投递记录 | 与 `st` 相同 |
| `bkt:<yyyyMMddHH>:<shard>` | ZSET | 待投递索引（时间桶），成员为 `message_id`，分数为 `next_attempt_at` | 该小时结束 + 7 天 |
| `failed:<yyyyMMddHH>` | ZSET | 失败消息的索引，按 `deliver_at` 所在的小时划分，成员为 `message_id`，分数为 `deliver_at` | 其中最后一条消息的状态过期时间 |
| `inflight` | ZSET | 投递中的消息，分数为 `lease_until` | 无 |
| `epoch` | STRING | 当前 Leader 的任期号 | 无 |
| `stat` | HASH | 待投递消息数，以及最晚的状态过期时间；由各脚本在改变状态时一并更新，并定期校正 | 无 |

不属于某个时间轮的 key：

| key | 类型 | 内容 | 过期时间 |
|---|---|---|---|
| `delaymesh:<cluster>:idem:<key_hash>` | HASH | 幂等记录：`message_id`、`deliver_at`、请求指纹（§10.3） | `deliver_at` + 状态保留时间 |
| `delaymesh:<cluster>:meta` | HASH | 每个时间轮的编号和 `hash_tag`，以及下一个编号（§6.4） | 无 |

- **集群名把不同的集群分开**，由 `DELAYMESH_CLUSTER_NAME` 指定，同时用于 Redis 和 ETCD 的 key。多个集群共用一个 Redis 或 ETCD 时，名称必须不同，否则后启动的集群会按 `meta` 接管另一个集群的时间轮。集群开始使用后不能改名，否则找不到已有的消息。
- **hash tag 决定 Redis Cluster 中的槽位**：同一时间轮的 key 落在同一个槽位，一个 Lua 脚本就能原子更新内容、状态和索引。代价是一个时间轮的数据不能跨 Redis 分片，数据最多分散到与时间轮数量相同的分片。
- **hash tag 不直接使用 `tw_id`**，而是附加一个后缀，使各时间轮的槽位尽量分散。时间轮逐步增加，因此不能做到完全平均：模拟 3 个分片时，12 个时间轮为 4 / 4 / 4，24 个为 9 / 6 / 9，时间轮越多越接近平均。这以槽位在各分片上平均、连续分配为前提，也是 Redis 创建集群时的默认方式。
- **时间桶按 UTC 小时划分**，每小时再分 16 片，`shard = murmur3_32(message_id) % 16`。时间桶只用于加载和对账，触发消息时不读取。
- **没有大 Key**：`inflight` 的大小受投递并发数限制；时间桶按小时和分片拆开，失败索引按小时拆开；其余 key 每条消息一个。
- **消息内容以明文保存**，其中可能包含下游的认证 Header，因此 Redis 必须限制访问。

7 天的过期时间用于兜底清理。它也意味着：整个集群停机超过 7 天，停机期间到期的消息会丢失。

### 5.2 原子操作

每个状态转换对应一个 Lua 脚本：

| 操作 | 前置条件 | 脚本内完成的更新 |
|---|---|---|
| 登记幂等键 | `idem` 不存在 | 写入 `idem`；已存在时返回原记录 |
| 创建 | `message_id` 不存在 | 写入 `msg` 和 `st`，加入时间桶；已存在时，用 `idempotency_hash` 区分重复提交和 ID 冲突 |
| 取得投递权 | 状态为 `pending` | 改为 `delivering`，`attempt` 加一，写入 `attempt_id`、当前任期和 `lease_until`；从时间桶移到 `inflight`；返回消息内容 |
| 投递成功 | `delivering` 且 `attempt_id` 相同，不检查任期 | 改为 `delivered`，移出 `inflight`，追加投递记录，删除 `msg` |
| 安排重试 | 同上 | 改为 `pending`，更新 `retry_count`、`next_attempt_at` 和错误信息；移出 `inflight`，加入新的时间桶，追加投递记录 |
| 投递失败 | 同上 | 改为 `failed`，移出 `inflight`，加入失败索引，追加投递记录 |
| 恢复中断的投递 | `delivering` 且 `attempt_id` 相同，并且租约已过期，或故障切换时 `attempt_epoch` 小于当前任期（§8.2、§10.4） | 改为 `pending`，`next_attempt_at` 设为当前时间；移出 `inflight`，加入时间桶，追加一条"中断"记录；不增加 `retry_count` |
| 取消 | 状态为 `pending` | 改为 `cancelled`，移出时间桶，删除 `msg`，更新状态的过期时间 |
| 重新投递 | 状态为 `failed`，且 `msg` 仍存在 | 改为 `pending`，`retry_count` 归零，`next_attempt_at` 设为当前时间，移出失败索引，加入时间桶，更新过期时间；`attempt` 继续累加，保留投递记录 |

**脚本先检查任期**：请求的 `epoch` 小于 Redis 中的值时拒绝；大于时先更新再继续。只有两类操作例外：

- **幂等键的登记和替换**不属于任何时间轮，不涉及任期。
- **写回投递结果**（成功、重试、失败）只核对 `attempt_id`。更换 Leader 后，旧 Leader 仍可以写回已经发出的投递的结果，减少重复；消息一旦被恢复或重新投递，`attempt_id` 就不再匹配，迟到的结果会被拒绝。

**待投递消息数会产生偏差**：消息因过期被 Redis 自动清理时，计数不会减少。因此 Leader 在接管后和每天各校正一次，用所有时间桶的成员数之和代替原值。校正期间如果有写入，允许少量误差。

脚本访问的 key 必须由调用方全部传入。取消时先读取 `next_attempt_at` 算出时间桶，脚本再核对该值，不一致则重新读取。

### 5.3 故障处理

| 情况 | 处理 |
|---|---|
| Redis 不可用 | 拒绝提交和取消，`/ready` 返回 503；已到期的消息留在内存中，每隔 1 ~ 5 秒重试一次，恢复后自动继续 |
| 创建请求超时 | 结果不确定：消息可能已经写入。DelayMesh 返回 503，并照常登记到时间轮；如果消息实际没有写入，触发时会被忽略。不带幂等键的请求还会在后台尝试取消，取消失败时消息仍可能被投递；带幂等键的不取消，等待调用方重试（§10.3） |
| 索引存在但内容已过期 | 删除索引，记录告警和指标 |

Redis 的配置要求见 §14.4。

---

## 6. 集群协调

![集群协调](images/tech-cluster-coordination.svg)

### 6.1 节点注册

节点启动后创建一个 6 秒的 Lease，并在同一个 ETCD 事务中写入两个 key：

- `nodes/{node_id}`：其中的 `instance_id` 在进程启动时随机生成。如果 key 已存在且不属于本进程，说明有同名节点在运行，等待它过期后重试；超过 30 秒则启动失败；
- `workers/{worker_id}`：从 0 ~ 1023 中选一个空闲编号，冲突时换一个重试。

续约每 2 秒一次，使用独立的线程和连接，避免业务繁忙时误下线。

**每次重启都视为一次新的加入**：旧注册消失后，它原来负责的时间轮由 Controller 重新分配，节点不沿用本地记录的角色。

**只是 Lease 过期而进程没有重启时**，节点用原来的 `instance_id` 重新注册，优先使用原来的 `worker_id`。如果时间轮的 Leader 和 `epoch` 没有改变，它继续担任 Leader，不需要切换。`worker_id` 在此期间可能被其他节点取得，偶然产生的重复 ID 会在创建时被发现并重新生成（§4.1）。

### 6.2 Controller 选举

节点用事务竞争创建 `controller`，成功者当选。该 key 绑定节点的 Lease，节点故障后自动删除，其他节点通过 Watch 得知并重新竞争。

- key 的创建版本号作为 Controller 的**任期**。Controller 的每次写入都在事务中检查该 key 仍属于自己，旧 Controller 恢复后的写入会失败。
- 新 Controller 先读取一份完整的节点和时间轮快照，再从快照的版本号开始 Watch，两步之间不会漏掉事件。历史版本已被压缩时，重新读取快照。

### 6.3 ETCD 数据

所有 key 以 `/delaymesh/<cluster>/` 开头，集群名的作用见 §5.1：

| key | 内容 | 写入者 | 生命周期 |
|---|---|---|---|
| `nodes/{node_id}` | `instance_id`、地址、端口、启动时间、状态（`starting` / `ready` / `not_ready` / `draining`） | 节点自己 | Lease |
| `workers/{worker_id}` | `node_id` | 节点自己 | Lease |
| `controller` | `node_id` | 当选的节点 | Lease |
| `timewheels/{tw_id}` | 时间轮分布，见下 | Controller；Leader 只更新运行状态 | 持久 |
| `ring` | 哈希环：版本号和所有 `active` 的时间轮编号 | Controller | 持久 |
| `config/next_tw_id` | 下一个时间轮编号 | Controller | 持久 |

```json
{
  "leader": "node-1",
  "leader_instance": "a3f9c2e1",
  "follower": "node-2",
  "hash_tag": "tw12-5",
  "epoch": 7,
  "status": "running",
  "switch_reason": "planned",
  "lifecycle": "active"
}
```

| 字段 | 取值 |
|---|---|
| `leader_instance` | Leader 进程的 `instance_id`。节点重启后与它不一致，由此区分"重启"和"Lease 过期后重新注册" |
| `status` | `running`：正常；`switching`：已指定新 Leader，尚未开始调度；`unassigned`：没有可用节点 |
| `switch_reason` | 最近一次更换 Leader 的原因：`failover`（故障切换）或 `planned`（计划内交接），决定怎样处理投递中的消息（§8.2） |
| `lifecycle` | `creating`：创建中；`active`：在哈希环中，接收新消息；`retiring`：已退出哈希环，只处理已有的消息；`deleting`：正在删除，不能再恢复（§9.4）。它与 `status` 相互独立，`retiring` 的时间轮同样可以切换和交接 |
| `hash_tag` | 该时间轮在 Redis 中的 hash tag，创建后不变（§6.4） |

所有更新都通过事务比较版本号，避免互相覆盖。

### 6.4 集群初始化

第一个节点就绪后，Controller 为它创建 4 个时间轮（`DELAYMESH_TIMEWHEELS_PER_NODE`），集群即可工作。其他节点加入后，按 §9.4 增加时间轮。

**`hash_tag` 在创建时间轮时选定。** 直接使用编号会使槽位分布不均，因此在已有时间轮的槽位之间找到最大的空隙，依次尝试 `tw12-0`、`tw12-1`……，取第一个落在空隙 3/8 ~ 5/8 之间的值。

**时间轮的编号和 `hash_tag` 同时保存在 Redis 的 `meta` 中**（§5.1），用于 ETCD 数据丢失后的恢复：

- **以 ETCD 为准，Redis 是副本。** 任何改变都先通过 ETCD 事务，再写入 Redis。ETCD 会拒绝已失效的 Controller，Redis 无法判断这一点，顺序相反时，旧 Controller 可能写入错误的数据。
- **`hash_tag` 写入后不变，下一个编号只增不减**，因此迟到的写入也不会破坏数据。生命周期会变化，只保存在 ETCD 中。
- 时间轮在两边都写入之后才成为 `active`（§9.4），在此之前没有消息，中途中断不会造成损失。
- 新 Controller 上任时比对两边：Redis 中缺少的补写；ETCD 中缺少的按 Redis 补回为 `active`，`epoch` 从 Redis 中的值加一开始；`epoch` 已是最大值的不补回，继续完成删除。ETCD 从旧备份恢复时，其中的 `epoch` 可能小于 Redis 中的值，此时同样提高到后者加一。补回后，原来正在退出的时间轮需要管理员重新减少。下一个编号取两边的较大值，避免重复使用。
- **ETCD 数据丢失或从备份恢复后，必须重启所有节点。** 此时哈希环的版本会变小，仍在运行的节点可能记得更大的版本，从而一直使用旧的哈希环。

---

## 7. 时间轮

![时间轮](images/tech-timewheel.svg)

### 7.1 调度

每个 Leader 时间轮拥有一个 `HashedWheelTimer`，默认刻度 100 毫秒、512 个槽位；超过一圈的消息用剩余圈数表示。内存中每条消息只保存 `message_id` 和 `next_attempt_at`，不保存 payload。

- **定时回调不执行 IO**，只把到期消息交给 `DueMessageHandler`。
- **以系统时间为准**：单次登记的延时最长 1 小时，到时重新计算剩余时间。长延时消息因此不会累积误差，也能适应系统时钟的校正。
- **不会提前触发**：回调时如果尚未到期，重新登记。
- **覆盖登记**：同一条消息重复登记时，旧的登记失效。
- **容量上限**：单节点内存中默认最多 200 万条，每个时间轮的待投递总数默认最多 50 万条。达到任一上限后拒绝新的提交，由转发方换一个时间轮（§10.2）；从 Redis 加载的消息不受限制，但会告警。

第一个上限保护节点内存，第二个保护 Redis 内存。每条消息在节点内存中约占 300 字节，200 万条约 600 MB。这是估算值，以压测结果为准。怎样估算所需的容量见 §14.6。

### 7.2 加载与对账

| 场景 | 做法 |
|---|---|
| 成为 Leader | 从 Redis 加载过去 7 天到下一个小时结束的索引（§8.2） |
| 每小时 | 加载下一个小时的索引。各时间轮在每小时的前 10 分钟内错开执行，此时距离这些消息到期至少还有 50 分钟 |
| 每分钟 | 对账：查询过去 2 小时的时间桶中，到期超过 10 秒仍未处理的消息，立即触发 |
| 每小时 | 对过去 7 天的时间桶执行同样的检查 |

**对账让内存中遗漏的消息在约 1 分钟内补上。** 时间桶按到期时间排序，每次只读取已到期的部分，不需要遍历整个桶。正在排队等待投递的消息也会被查到，它们已经在内存中，直接跳过。

**只加载近期的消息。** 每个时间轮有一个加载边界，通常在未来 1 ~ 2 小时之间，与时间桶的整点对齐。到期时间在边界之后的消息只保存在 Redis 中，提交时不登记到内存。

**提交与加载同时发生时不会遗漏**，依靠固定的先后顺序：

- 加载：先推进边界，再扫描时间桶；
- 提交和重试：先写入 Redis，再检查边界，在边界之内就登记到内存。

写入早于扫描的消息会被扫描到；写入更晚的消息会看到推进后的边界，由提交方登记。两边都登记时，加载不覆盖已有的登记，因为后者来自更晚的写入，例如刚刚安排的重试。

加载失败时持续重试并告警。边界已经推进，新提交的消息不受影响；只有在 50 分钟内一直未能加载成功时，消息才会延迟，但不会丢失。

---

## 8. 故障切换

### 8.1 Leader 与 Follower

- 每个时间轮有一个 Leader 和一个 Follower，位于不同节点。只有 Leader 处理写入、调度和投递。
- **Follower 是预先指定的接替者，不保存消息，也不同步索引。** Leader 故障后由谁接管事先已经确定，不需要临时选择。
- 它的作用是分散负载：同一节点上各个 Leader 的 Follower 分布在不同节点，节点故障后，它的工作由多个节点分担（§9.2）。

**没有让 Follower 实时维护索引**，因为收益很小。内存中只有近期的消息，直接从 Redis 加载已经足够快。单机实测（Redis 7，不含网络和 Java 端的处理）如下：

| 单个时间轮的近期消息数 | 读取全部索引 |
|---|---|
| 2 万 | 约 0.01 秒 |
| 25 万 | 约 0.1 秒 |
| 100 万 | 约 0.4 秒 |

实时同步则需要操作队列、序号、失步检测和重建，还会占用节点间的带宽。

### 8.2 接管时的加载

新 Leader 按以下顺序接管：

1. 把 Redis 中的 `epoch` 更新为新的值，此后旧 Leader 不能再提交、取消或取得投递权；
2. 确定加载边界，开始接受写入；
3. 按到期时间从早到晚分批加载索引，每批加载后立即开始调度，不等待全部完成；
4. 处理旧 Leader 投递中的消息：
   - **故障切换**：立即恢复 `attempt_epoch` 小于当前任期的消息，重新投递。此时新 Leader 已经开始调度，它自己发出的投递属于当前任期，不受影响；
   - **计划内交接**：旧 Leader 仍在运行，由它写回结果；只有租约过期后仍未完成的才恢复。

第 1 步必须在加载之前完成，否则加载期间旧 Leader 写入的消息可能遗漏。

### 8.3 切换过程与耗时

![故障切换](images/tech-failover.svg)

| 阶段 | 时间 |
|---|---|
| 故障节点的 Lease 过期 | ≤ 6 秒 |
| 重新选举 Controller（仅当它也在故障节点上） | ≤ 1 秒 |
| Controller 指定新 Leader，`epoch` 加一 | ≤ 1 秒 |
| 新 Leader 更新 Redis 中的 `epoch`，加载第一批索引并开始调度 | ≤ 1 秒 |
| **合计** | **≤ 9 秒**，满足 FR-7.4 的 10 秒要求 |

- **旧 Leader 投递中的消息立即恢复**，新 Leader 不需要等待租约过期。
- **新 Leader 未能接管时**，10 秒后换一个节点（§9.1）。
- **Follower 也不可用时**，Controller 选择任一就绪节点作为 Leader，接管过程和耗时相同。

以上时间以 ETCD 正常、只有一个节点故障为前提。ETCD 自身切换主节点时会延长已有的 Lease，检测时间也随之增加。

### 8.4 计划内交接

滚动升级和负载均衡需要主动更换 Leader。旧 Leader 仍在正常运行，因此**先切换，再收尾**，不必等待投递中的消息完成，否则一个慢下游就会让整个时间轮停止投递：

1. Controller 指定新 Leader，`epoch` 加一，`switch_reason` 为 `planned`；
2. 新 Leader 按 §8.2 接管，立即开始调度；
3. 旧 Leader 得知变化后停止该时间轮，清空等待队列，不再取得新的投递权；
4. 旧 Leader 已经发出的投递继续完成，结果照常写回（§5.2）。

**新 Leader 接管失败时**，由 Controller 更换节点（§9.1）。

提交、取消和投递只在第 1、2 步之间短暂中断，目标是 1 秒以内，与投递中的消息耗时无关。旧 Leader 如果在收尾时故障，未完成的消息在租约过期后恢复。

**旧 Leader 写回的结果是"重试"时**，新 Leader 不会收到通知，由每小时的加载或每分钟的对账发现（§7.2）。

**节点收到 SIGTERM 后**：`/ready` 返回 503，节点状态改为 `draining`，**所有时间轮同时交接**，不受 §9.3 的并发限制。随后等待投递中的消息完成，最多 30 秒，再注销并退出。这样无论节点有多少 Leader，都能在 Kubernetes 的 60 秒退出时限内完成。ETCD 不可用时无法交接，节点等待投递中的消息完成后直接退出，它的时间轮在 ETCD 恢复后才能被接管。

### 8.5 与 ETCD 断开

节点与 ETCD 断开后**继续工作**，不主动停止。安全由 Redis 中的任期检查保证：新 Leader 接管时先更新 `epoch`，此后旧 Leader 的提交、取消和取得投递权都会被拒绝，因此不会再开始新的投递。

| 情况 | 表现 |
|---|---|
| 单个节点断开 | Controller 在 Lease 过期后指定新 Leader。旧 Leader 在下一次写入时收到 `StaleEpochException`，立即停止该时间轮 |
| ETCD 整体不可用 | 没有节点能更换 Leader，现有的 Leader 继续提交、调度和投递，各节点使用缓存的哈希环和分布。故障切换、负载均衡、节点加入和时间轮的增减暂停 |
| 进程长时间暂停后恢复 | 与单个节点断开相同 |

- **转发**：断开的节点只有旧的分布信息。目标节点拒绝请求时，在响应中附带它所知的 Leader 和 `epoch`，转发方据此更新后重试（§10.2）。断开的节点自己就是旧 Leader 时，写入被拒绝后把请求转发给已知的另一个节点，同样由此得知新的 Leader。
- **重复投递**：切换前旧 Leader 已经发出的请求无法收回，新 Leader 会重新投递这些消息，这是至少一次语义允许的。

**ETCD 恢复后不能立即重新分配。** 长时间中断后，所有节点的注册可能都已过期，如果把它们当作故障，最先重新注册的节点会接管全部时间轮。因此 Controller 统计时间轮记录所引用的和当前已注册的全部节点，其中超过一半未注册时，最多等待 10 秒，让它们重新注册；期满后只处理仍未出现的节点。Controller 自己刚刚与 ETCD 恢复连接或重新注册时，即使未注册的不到一半，也等待 10 秒。代价是多数节点真正同时故障时，接管会晚 10 秒。

---

## 9. Controller 与负载均衡

### 9.1 事件处理

| 事件 | 处理 |
|---|---|
| 节点故障 | 立即由 Follower 接管它的 Leader 时间轮，并补上缺少的 Follower |
| 节点准备退出 | 交接它的全部 Leader（§8.4），并立即把它担任的 Follower 改派给其他节点 |
| 节点加入 | 立即分配没有 Leader 的时间轮，并补上缺少的 Follower；节点集合稳定 30 秒后重新均衡，时间轮不足时增加（§9.4） |
| 时间轮处于 `switching` 超过 10 秒 | 新 Leader 未能接管，换一个就绪节点，`epoch` 再加一；计划内交接优先换回原来的 Leader。没有其他就绪节点时保持不变，等待它恢复 |
| 超过一半的节点未注册，或 Controller 自己刚刚恢复连接或重新注册 | 最多等待 10 秒再处理（§8.5） |
| 每 5 秒 | 检查分布和时间轮数量，必要时均衡或增加 |
| 每 1 分钟 | 检查 `retiring` 的时间轮能否删除 |
| 管理员减少时间轮 | 选出多余的时间轮，退出哈希环（§9.4） |

事件在单线程中按版本号顺序处理，重复的事件不会产生重复操作。

节点加入或离开后等待 30 秒，是为了避免滚动升级时反复调整 Leader。有节点未就绪或正在退出时，也不均衡。

### 9.2 分配规则

必须满足：

- 每个时间轮有且只有一个 Leader；Leader 与 Follower 不在同一节点；
- 只有状态为 `ready` 的节点可以担任 Leader 或 Follower。

在此基础上依次达到：

1. 各节点的 Leader 数相差不超过 1；
2. 各节点中 `active` 的 Leader 数相差不超过 1，避免新消息集中到少数节点；
3. 同一节点上各个 Leader 的 Follower，尽量平均分布在其他节点；
4. 改动最少，不移动已经满足以上条件的时间轮。

计算过程没有副作用，相同的输入得到相同的结果，便于测试。

### 9.3 调整分布

- **调整 Follower** 只修改 ETCD 中的记录，立即生效。
- **调整 Leader** 使用 §8.4 的交接流程。为避免影响正常业务，最多同时交接 2 个时间轮；同一时间轮 60 秒内不重复交接。

交接进度记录在 ETCD 中。Controller 故障后，新 Controller 根据 `status` 继续未完成的操作。

### 9.4 增减时间轮

![增减时间轮](images/tech-timewheel-scaling.svg)

`active` 时间轮的目标数量是"就绪节点数 × 每节点的时间轮数"。**增加是自动的，减少由管理员触发。** 节点故障或临时下线时，数量保持不变，由 Follower 接管。

**增加**，以 3 个节点扩容到 4 个为例：

1. 新节点稳定 30 秒后，先按 §9.3 把 12 个时间轮中的 3 个交接给它。已有消息的负载由此立即分担，新节点只需从 Redis 加载近期的索引；
2. 数量少于目标 16 个，新建 4 个，每个节点分到 1 个。先在 ETCD 中写入 `creating` 的记录，再写入 Redis（§6.4）。如果有 `retiring` 的时间轮，优先恢复它们，不足时再新建；
3. 新时间轮全部开始运行后，在同一个事务中改为 `active`，并发布新的哈希环。此后约 25% 的新消息进入新时间轮。

已有的消息留在原来的时间轮，直到处理完成。

**减少**，在节点确定不再恢复之后进行：

1. 管理员调用 `POST /admin/v1/timewheels/shrink`，请求中必须填写预期的节点数。它与当前就绪的节点数不一致时拒绝，避免在有节点故障时误操作；
2. Controller 选出多余的时间轮，优先选待投递消息少的，在同一个事务中改为 `retiring`，并从哈希环移除；
3. `retiring` 的时间轮仍有 Leader 和 Follower，已有的消息照常触发、重试、查询和取消，只是不再接收新消息（缓存过期的节点转来的幂等请求除外，见 §10.1）；
4. 重新统计后，待投递和投递中的消息数都为零，并且最晚的状态过期时间已过，才能删除。

**删除**按以下顺序进行，保证不会遗漏最后一刻写入的消息：

1. Controller 在 ETCD 中改为 `deleting`，此后不能再恢复为 `active`；
2. Leader 得知后不再创建消息，等待 10 秒使正在处理的请求结束，再次确认没有消息。如果仍有消息，照常处理，等它们结束并过了保留期；
3. Leader 把 Redis 中的 `epoch` 设为最大值并永久保留，此后任何写入都会被拒绝；
4. Controller 依次删除 ETCD 和 Redis 中的记录。

从退出到删除最长约 37 天，即最大延时 30 天加上保留期 7 天。**节点下线不需要等待**：交接完成后即可停止，剩余的时间轮由其他节点继续运行。

每次最多增加或减少 64 个时间轮，以符合 ETCD 单个事务的操作数限制；超出时分批进行。Controller 在途中故障时，新 Controller 根据 `lifecycle` 继续。

**增减时间轮时必须始终满足**：

- 时间轮编号递增，删除后不重复使用；
- 先就绪，再加入哈希环；
- 先退出哈希环，等到没有任何消息依赖它，才能删除；
- 不搬动 Redis 中的消息。

---

## 10. 消息流程

### 10.1 消息路由

![消息路由](images/tech-message-routing.svg)

路由分为两层，消息的归属固定，时间轮的位置可变：

| 层次 | 怎样确定 | 是否变化 |
|---|---|---|
| 消息 → 时间轮 | 提交时用哈希环选择一次，写进 `message_id` | 不变 |
| 时间轮 → 节点 | Controller 分配，保存在 ETCD，各节点缓存 | 扩容、故障和交接时变化 |

- **提交**：生成 Snowflake，用哈希环选出时间轮，两者组成 `message_id`，再交给该时间轮的 Leader。
- **查询、取消、触发和重试**：直接从 `message_id` 读出时间轮，**不再使用哈希环**。

**哈希环**包含所有 `active` 的时间轮，每个有 512 个虚拟节点，位置由 64 位哈希值决定。各节点根据 Controller 发布的同一份列表（§6.3）算出相同的环。

**节点缓存的信息可能过期**，按以下方式处理：

| 情况 | 处理 |
|---|---|
| 请求发给了旧 Leader | 旧 Leader 拒绝，并告知当前的 Leader，转发方更新后重试（§10.2） |
| 各节点的哈希环版本不同 | 选出的时间轮只要仍是 `active` 就有效，不需要一致 |
| 新消息发给了正在退出的时间轮 | Leader 拒绝并附带当前的哈希环，转发方更新后重新选择；带幂等键的请求 ID 可能已经登记，仍然接受 |
| 缓存中没有这个时间轮 | 从 Redis 的 `meta` 读取它的 `hash_tag`，查询因此不依赖 ETCD；其中也没有时返回 404。取消还需要知道 Leader，暂时没有这项信息时返回 503 |

**没有采用的做法**：

- **直接哈希到节点**：节点每次故障、重启或扩容，都会改变一部分消息的归属。
- **按时间轮总数取模**：分布更均匀，但总数变化时，绝大多数新消息的去向都会改变；使用哈希环时只改变一小部分。
- **每次重新计算归属**：时间轮增减后，一部分已有消息会算到别的时间轮，必须搬动。跨 Redis 槽位搬动无法原子完成，可能造成丢失或重复。

代价是哈希环不完全均匀。按 20 万条消息模拟，12 ~ 40 个时间轮时，最忙的比平均值高约 7% ~ 13%。

### 10.2 提交

![提交流程](images/tech-write-flow.svg)

- 接收请求的节点负责校验、选择时间轮和生成 `message_id`（§10.1），再交给 Leader 写入。带幂等键的请求先登记幂等键（§10.3）。
- **Redis 写入成功前，不返回成功，也不登记到内存。** 唯一的例外是写入超时、结果不明：此时返回错误，但仍登记到内存（§5.3）。
- 转发的目标如果已不是 Leader，会明确拒绝且不做任何写入，并告知当前的 Leader；转发方更新后重试一次。收到转发的节点不会再次转发，避免在节点之间循环。
- **时间轮没有可用的 Leader 或已达到容量上限时，换一个时间轮。** 不带幂等键的请求沿哈希环取下一个，生成新的 `message_id` 再提交，最多换 2 次，仍失败则返回 503。前提是能确认消息没有写入，例如没有 Leader、连接失败或被明确拒绝（包括容量已满）；请求超时的不能更换，否则可能产生两条消息。因此故障切换期间，新消息通常仍能提交成功。
- **节点记住已满的时间轮 10 秒**，期间为新消息选择时直接跳过，带幂等键的请求也一样。扩容后旧的时间轮如果仍是满的，新消息会很快集中到新时间轮，而不是反复被拒绝。全部已满时返回 503 `CAPACITY_EXCEEDED`。
- 带幂等键的请求不更换，因为它的 ID 已经登记，更换可能与并发的重试产生两条消息；此时返回 503，由调用方重试。
- 到期时间在加载边界之后的消息，写入 Redis 后直接返回，由后续的每小时加载登记到内存（§7.2）。

### 10.3 幂等提交

请求头 `Idempotency-Key` 可选，长度 1 ~ 128，只允许可见的 ASCII 字符。

哈希环会随时间轮的增减而变化，同一个键在重试时可能选到另一个时间轮。因此带幂等键的提交分为两步，**先确定 ID，再创建消息**：

1. **登记幂等键**：接收请求的节点生成 `message_id`，把"键 → `message_id`、到期时间、请求指纹"原子写入 `idem`。键已存在时不覆盖，改用已有的记录。
2. **创建消息**：按记录中的 `message_id` 和到期时间，交给对应时间轮的 Leader 创建。

无论在哪一步中断，用同一个键重试都会得到相同的 `message_id`，不会产生第二条消息。唯一的例外是中断后很久才重试，见下表第四行。并发的重复请求也一样，只有一个能登记成功。

| 情况 | 结果 |
|---|---|
| `idem` 不存在 | 登记并创建消息，返回 201 |
| `idem` 存在，指纹相同，消息已创建 | 返回 200，以及第一次的 `message_id`、`deliver_at` 和当前状态；Leader 重新登记到时间轮，防止上次超时后遗漏 |
| `idem` 存在，指纹相同，消息未创建 | 上次在两步之间中断，继续创建，返回 201；原定时间已过则立即投递 |
| 同上，但登记的到期时间早于 6 天前 | 不能按原来的时间创建：索引只保留到期后 7 天。生成新的 ID，到期时间改为当前时间，在 `idem` 仍是原值时替换，然后创建并立即投递，返回 201 |
| `idem` 存在，指纹不同 | 返回 422 `IDEMPOTENCY_KEY_REUSED` |

- **选择 6 天而不是 7 天**，是为了让仍在进行的旧请求先结束：请求最长 10 秒，原来的消息 7 天后才不能创建，1 天的间隔足够区分“还可能创建”和“已经不能创建”。只有两个重试恰好分别落在 6 天的界限两侧，并且同时执行时，才可能产生两条消息，这在至少一次语义允许的范围内。
- **`key_hash`** 是幂等键的 SHA-256。`idem` 使用独立的 key，不属于任何时间轮，代价是多访问一次 Redis，只影响带幂等键的请求。
- **请求指纹**是请求内容的 SHA-256，使用调用方传入的原始值。用 `delay_seconds` 提交时，指纹包含时长而不是换算后的到期时间，否则重试时必然不同。
- **到期时间校验不通过时，先查询 `idem`。** 使用 `deliver_at` 的请求可能在重试时已经过期，如果第一次已经登记，应按上表处理而不是返回 400。
- **带幂等键的消息，状态至少保留到 `idem` 过期后 1 小时**，提前取消的也一样。否则状态先消失时，重试会被误认为"消息未创建"，使已经取消或送达的消息重新投递。
- **`message_id` 已被另一条消息占用时**，生成新的 ID，并在 `idem` 仍是原值时替换它。时间轮已删除时同样处理：它的写入已被永久拒绝（§9.4），迟到的请求不会再创建出旧 ID 的消息。正在删除时返回 503，由调用方稍后重试。
- **超时后不自动取消。** 否则后台取消可能发生在调用方重试成功之后，使一条已确认的消息失效。调用方如果放弃重试，消息仍会按时投递；需要撤回时，用同一个键重新提交取得 `message_id`，再取消。

### 10.4 投递

![投递流程](images/tech-delivery-flow.svg)

1. 时间轮触发，`DueMessageHandler` 在后台线程中读取消息的 `destination`，放入该下游的等待队列；
2. 取得该下游的并发许可后，执行"取得投递权"脚本；失败说明消息已取消或已被处理，直接结束；
3. 调用 Sink；
4. 根据结果更新 Redis，再更新时间轮。时间轮已交接给其他节点时，只更新 Redis（§8.4）。

**投递租约**为 60 秒，长于单次投递的最长时间（30 秒），用于处理进程仍在运行但投递任务异常中断的情况。Leader 每 5 秒检查一次过期的租约并恢复消息。`attempt_id` 保证迟到的结果不会覆盖新的投递。

**写回结果失败时**，在租约有效期内持续重试；仍失败则由租约恢复流程重新投递，下游会收到重复消息。

### 10.5 下游隔离

一个下游变慢时，不能占满全部投递资源（FR-5.5）：

- 每个下游由 `destination` 标识：HTTP 为协议、域名和端口，Kafka 为 `bootstrap_servers`；
- 每个下游有独立的等待队列和并发上限，默认 200；单节点总并发默认 1,000；
- 等待队列只保存 `message_id`，同一条消息不重复排队，总数不超过本节点各时间轮的待投递消息数，因此受容量上限约束；
- 等待中的消息仍是 `pending`，没有占用投递权，可以取消，也不消耗重试次数。

如果同时有很多下游变慢，总并发仍可能被占满，需要通过指标发现并调整上限。

HTTP 投递使用虚拟线程。Kafka 使用独立的有界平台线程池：Java 21 中，客户端在 `synchronized` 代码内阻塞会占住虚拟线程的底层线程，影响其他投递。

### 10.6 查询与取消

- **查询**：任意节点从 `message_id` 读出 `tw_id` 后，直接读取 Redis 中的状态，不经过 Leader。
- **取消**：交给 Leader，先更新 Redis，成功后再移除内存中的登记。取消与到期同时发生时，由 Redis 中先完成的操作决定结果。

---

## 11. Sink 与重试

### 11.1 插件接口

![Sink 插件](images/tech-sink-classes.svg)

```java
public interface SinkConfig {}

public interface Sink<C extends SinkConfig> extends AutoCloseable {
    String type();                                          // 对应请求中的 sink_type
    Class<C> configType();                                  // sink_config 的类型
    void init(PluginContext context);
    void validate(C config) throws InvalidConfigException;  // 提交时调用
    String destination(C config);                           // 用于下游隔离
    DeliveryResult deliver(DeliveryRequest request, C config);
}
```

- **配置由插件定义类型**：服务端把 `sink_config` 严格转换为 `configType()`，未知字段或类型错误直接拒绝。新增 Sink 因此不需要修改核心代码、内部 proto 或存储结构。
- `DeliveryResult` 只有三种结果：成功、可重试失败、不可重试失败；失败时附带稳定的错误码和脱敏后的摘要。
- `deliver` 必须自行设置超时，最长不超过 30 秒。

**加载方式**：Java `ServiceLoader`。第三方插件放入 `plugins/<插件名>/`，重启节点后生效；每个插件使用独立的 ClassLoader，避免依赖冲突。插件与服务端运行在同一进程，拥有相同权限，只应安装可信的插件。

所有节点必须安装相同的插件。节点遇到不支持的 `sink_type` 时，按可重试失败处理并告警。

### 11.2 HTTP Sink

| 配置 | 说明 |
|---|---|
| `url` | 必填，`http` 或 `https` |
| `method` | `POST`（默认）、`PUT`、`PATCH` |
| `headers` | 可选，原样发送；不能覆盖 `Host`、`Content-Length`、`Transfer-Encoding`、`Connection`、`traceparent`、`tracestate` 和 `X-DelayMesh-*` |
| `timeout_ms` | 默认 5,000，范围 100 ~ 30,000 |

请求体是 payload 的原始字节，并附带以下 Header：

| Header | 内容 |
|---|---|
| `X-DelayMesh-Message-Id` | 消息 ID，用于去重 |
| `X-DelayMesh-Attempt` | 第几次投递，从 1 开始 |
| `X-DelayMesh-Deliver-At` | 业务指定的到期时间 |
| `X-DelayMesh-Timestamp` | 本次发送时间，用于防重放 |
| `X-DelayMesh-Signature` | 配置签名密钥后附带：`v1=` 加上 HMAC-SHA256(`message_id.timestamp.body`) |
| `traceparent` | 链路追踪上下文 |

不跟随重定向；响应体最多读取 64 KB，内容不保存。客户端使用 OkHttp 5.x：它的内部实现适配了虚拟线程，并且它允许自定义域名解析，因此能保证实际连接的就是检查过的 IP（§11.5）。

### 11.3 Kafka Sink

| 配置 | 说明 |
|---|---|
| `bootstrap_servers` | 必填 |
| `topic` | 必填 |
| `key` | 可选，默认为 `message_id` |
| `headers` | 可选；固定附加 `delaymesh-message-id`、`delaymesh-attempt` 和 `traceparent` |

- 按 `bootstrap_servers` 复用 Producer，数量有上限，空闲后关闭。
- 主要参数：`acks=all`、`enable.idempotence=true`、`max.block.ms=3000`、`request.timeout.ms=3000`、`delivery.timeout.ms=5000`。
- 认证信息由部署方通过 Producer 配置文件提供，不允许出现在请求中。1.0 中所有 Kafka 目标共用这份配置。
- 客户端使用 `kafka-clients` 4.x，它要求 Broker 不低于 2.1。

### 11.4 重试

成功、可重试和不可重试的分类见[需求文档 §3.5](02-requirements.md#35-投递与重试fr-5)。

- 首次投递之后最多重试 5 次，间隔依次为 30 秒、1 分钟、2 分钟、4 分钟、8 分钟，从上一次投递结束时算起。每次随机偏移 ±20%，避免下游恢复后，大量消息同时重试再次将其压垮。
- 先在 Redis 中原子更新状态和 `next_attempt_at`，成功后才重新登记到时间轮。

### 11.5 目标限制

DelayMesh 会代替调用方访问其指定的地址，必须防止被用来访问内网（SSRF）。

| 配置 | 说明 |
|---|---|
| `DELAYMESH_SINK_HTTP_ALLOWED_HOSTS` | HTTP 允许的域名或网段，支持 `*.example.com` 和 CIDR |
| `DELAYMESH_SINK_KAFKA_ALLOWED_BOOTSTRAP` | Kafka 允许的地址 |

- 配置后只允许名单内的目标。未配置时不限制，但启动时告警；**生产环境必须配置**。
- 始终拒绝链路本地地址，其中包括云厂商的元数据地址 `169.254.169.254`。
- 默认拒绝回环地址，本地开发时 HTTP 可用 `DELAYMESH_SINK_HTTP_ALLOW_LOOPBACK=true` 开启，Kafka 需要在名单中写明该地址。
- Kafka 配置了登录信息时**必须配置名单**，否则启动失败：所有 Kafka 目标共用这份信息，调用方可以指定自己的服务器来获取它。
- 提交时检查一次；投递时对实际解析出的 IP 再检查一次，防止域名在两次检查之间改变指向。Kafka 客户端自己解析域名，因此只在创建 Producer 时检查，不能防止之后改变指向，需要依靠名单。

---

## 12. HTTP API 与管理台

### 12.1 通用约定

- 字段使用 `snake_case`，时间为 Unix 毫秒；请求中的未知字段返回 400。
- 每个响应都带 `X-Request-Id`，用于排查问题。调用方可以自行传入，不合法时由服务端重新生成。
- **Token**：配置后，请求必须携带 `Authorization: Bearer <token>`。业务 API 和管理 API 使用不同的 Token，不能互换；每种可以配置多个，便于不停机更换。比较时使用固定时间算法，Token 不写入日志。健康检查和 `/metrics` 不校验，由网络策略限制访问。
- 成功时直接返回资源，失败时返回统一结构：

```json
{
  "code": "INVALID_DELIVER_AT",
  "message": "deliver_at must be between 1 second and 30 days from now",
  "request_id": "01JXK3V7Q2"
}
```

| HTTP | `code` | 场景 |
|---|---|---|
| 400 | `INVALID_ARGUMENT`、`INVALID_DELIVER_AT`、`INVALID_SINK_CONFIG`、`INVALID_CURSOR` | 参数错误 |
| 400 | `SINK_TARGET_NOT_ALLOWED` | 目标不在允许范围内 |
| 401 | `UNAUTHORIZED` | 缺少 Token 或 Token 错误 |
| 404 | `MESSAGE_NOT_FOUND` | 不存在，或已超过保留期 |
| 409 | `MESSAGE_STATE_CONFLICT` | 当前状态不能取消或重新投递 |
| 409 | `NODE_COUNT_MISMATCH` | 减少时间轮时，预期的节点数与实际不一致 |
| 413 | `PAYLOAD_TOO_LARGE` | payload 超过 64 KB |
| 422 | `IDEMPOTENCY_KEY_REUSED` | 幂等键已用于内容不同的请求 |
| 503 | `STORAGE_UNAVAILABLE`、`LEADER_UNAVAILABLE`、`NODE_NOT_READY`、`CAPACITY_EXCEEDED` | 暂时不可用，附带 `Retry-After` |
| 500 | `INTERNAL_ERROR` | 未预期的错误 |

路径不存在、方法不允许和内容类型不支持时，返回 404、405 和 415，`code` 为 `INVALID_ARGUMENT`。

错误信息不包含堆栈、内部地址、payload 和 Sink 配置。503 可以重试，但提交请求超时或返回 `STORAGE_UNAVAILABLE` 时，消息可能已经写入：带幂等键的请求可以安全重试，不带的会产生另一条消息。

### 12.2 业务 API

提交：

```http
POST /api/v1/messages
Authorization: Bearer <token>
Content-Type: application/json
Idempotency-Key: order-timeout:12345

{
  "delay_seconds": 1800,
  "sink_type": "http",
  "sink_config": {
    "url": "https://orders.example.com/callbacks/timeout",
    "timeout_ms": 5000
  },
  "payload": "eyJvcmRlcl9pZCI6MTIzNDV9",
  "business_tag": "order-timeout"
}
```

```http
HTTP/1.1 201 Created
Location: /api/v1/messages/12-7312094817263616

{
  "message_id": "12-7312094817263616",
  "status": "pending",
  "deliver_at": 1798000000000
}
```

查询返回[需求文档 §4.2](02-requirements.md#42-消息字段) 中标记为"查询时返回"的字段。取消成功返回 200 和取消后的状态。重复的幂等提交返回 200，响应体与首次提交的结构相同。

### 12.3 管理 API

| 接口 | 用途 |
|---|---|
| `GET /admin/v1/messages` | 消息列表：`from`、`to`、`status`、`sink_type`、`business_tag`、`cursor`、`limit` |
| `GET /admin/v1/messages/{message_id}` | 消息详情和最近 20 次投递记录 |
| `DELETE /admin/v1/messages/{message_id}` | 取消消息，规则与业务 API 相同 |
| `POST /admin/v1/messages/redeliver` | 重新投递失败的消息：`message_ids`，1 ~ 100 个。逐条返回结果，部分失败不影响其他消息 |
| `GET /admin/v1/timewheels` | 时间轮分布、状态、生命周期和消息数 |
| `POST /admin/v1/timewheels/shrink` | 减少时间轮：`node_count` 为预期的节点数，与当前就绪的节点数不一致时返回 409。返回将要退出的时间轮（§9.4） |
| `GET /admin/v1/cluster` | 节点列表、就绪状态、Leader 数和当前的 Controller |

时间轮和集群数据来自 ETCD，消息数来自 Redis 中的 `stat`，任意节点都能返回完整结果。ETCD 不可用时返回最近一次的数据，并标明更新时间。

重新投递由各消息的 Leader 执行，成功后立即登记到时间轮。取消、重新投递和减少时间轮都记录日志，包含 `request_id` 和操作对象。

### 12.4 消息列表索引

列表查询使用单独的索引，与调度完全分开：

- **key**：`delaymesh:<cluster>:adm:{<yyyyMMddHH>:<shard>}:<part>`，类型为 ZSET，成员是 `message_id`，分数是 `deliver_at`。每小时 16 片，每个 part 最多约 10,000 条，写满后新建。
- **写入**：消息创建后异步写入。失败只影响列表，由时间轮的 Leader 根据待投递索引补写未来 2 小时的消息。
- **查询失败的消息**：`status=failed` 时不使用这个索引，而是读取各时间轮的 `failed` 索引（§5.1）。它与状态在同一个脚本中更新，没有延迟，也不需要从全部消息中筛选。
- **其他查询**：按时间倒序读取候选消息，批量读取状态，再按条件筛选。单次最多检查 5,000 条候选；达到上限时返回已找到的结果和游标，由调用方继续翻页，因此一页可能不满。
- **过期**：该小时结束后，再过 7 天与终态保留时间中较长的一个，加 1 天。

响应包含 `items`、`next_cursor` 和 `has_more`。游标不透明，且与筛选条件绑定。

### 12.5 管理台

- Vue 3 + TypeScript + Element Plus，构建为静态文件，可放在 Nginx 或对象存储上。
- API 客户端由 OpenAPI 文件生成。
- 服务端配置了 Token 时，由管理员在页面上输入，只保存在当前标签页的 `sessionStorage` 中，不写入构建产物。
- 推荐用反向代理让页面和管理 API 同源。跨域访问需要配置 `DELAYMESH_ADMIN_CORS_ORIGINS`，不接受 `*`。

---

## 13. 可观测

### 13.1 指标

使用 Micrometer，在管理端口的 `/metrics` 暴露。

| 类别 | 指标 |
|---|---|
| 提交 | `delaymesh_messages_submitted_total{sink_type,result}`、`delaymesh_http_request_duration_seconds{route,method,status}` |
| 积压 | `delaymesh_pending_messages{tw_id}`、`delaymesh_timewheel_entries{tw_id}`、`delaymesh_timewheel_load_horizon_seconds{tw_id}`、`delaymesh_delivery_waiting{sink_type}`、`delaymesh_delivery_inflight{sink_type}` |
| 投递 | `delaymesh_deliveries_total{sink_type,result}`、`delaymesh_delivery_duration_seconds{sink_type}`、`delaymesh_delivery_lag_seconds{sink_type}` |
| 恢复 | `delaymesh_lease_recovered_total`、`delaymesh_reconcile_recovered_total` |
| 集群 | `delaymesh_controller_elections_total`、`delaymesh_leader_failover_total{reason}`、`delaymesh_leader_failover_duration_seconds`、`delaymesh_takeover_load_seconds`、`delaymesh_timewheels{lifecycle}`、`delaymesh_etcd_connected` |
| 依赖 | `delaymesh_dependency_requests_total{dependency,operation,result}`、`delaymesh_dependency_request_duration_seconds{dependency,operation}` |
| 链路数据 | `delaymesh_telemetry_dropped_total` |

- `delaymesh_delivery_lag_seconds` 只统计首次投递，即实际开始投递的时间与 `deliver_at` 的差，用于验证投递精度。
- `delaymesh_timewheel_load_horizon_seconds` 是已加载完成的边界与当前时间的差。低于 30 分钟说明加载持续失败，应当告警。
- 标签只使用取值有限的字段。`tw_id` 的数量与节点数成正比，允许使用，时间轮删除后停止输出；`message_id`、`trace_id`、URL、topic 和业务标签一律禁止。

### 13.2 日志与链路追踪

日志以 JSON 输出到标准输出，固定包含 `timestamp`、`level`、`node_id`、`logger`、`message`，按需附带 `event`、`trace_id`、`message_id`、`tw_id` 和 `error_code`。

链路追踪使用 OpenTelemetry，通过 OTLP 导出，节点之间传递 W3C Trace Context。提交与投递可能相隔 30 天，因此**分为两条链路**：

- 提交请求结束时，提交链路随之结束，其上下文保存在消息状态的 `trace_parent` 中；
- 每次投递创建新的链路，并通过 Span Link 关联到提交链路；
- 投递日志除了自身的 `trace_id`，还记录提交时的 `origin_trace_id`。用提交时的 `trace_id` 搜索，就能找到从提交到投递的全部日志。

新链路默认采样 10%，请求已带有链路上下文时沿用它的采样标记。日志不受采样影响。导出在后台进行，失败时丢弃数据并计数，不阻塞业务。

仓库的 `observability/` 目录提供 Grafana 面板和告警规则示例。

### 13.3 健康检查

| 端点 | 返回 200 的条件 |
|---|---|
| `/health` | 进程正常运行；不检查外部依赖，避免依赖故障引起重启 |
| `/ready` | 节点启动后成功注册过，时间轮分布已加载；Redis 可用；不在退出过程中 |

没有分配到时间轮的节点也可以就绪，因为它仍能接收并转发请求。与 ETCD 断开不影响就绪，否则 ETCD 故障会让所有节点同时停止接收流量；这种情况通过 `delaymesh_etcd_connected` 告警。未就绪时返回 503 和原因代码，如 `REDIS_UNAVAILABLE`、`NOT_JOINED`。

---

## 14. 部署与运行

![部署形态](images/tech-deployment.svg)

### 14.1 发布产物

| 产物 | 内容 |
|---|---|
| `delaymesh-server-<version>.tgz` | `bin/delaymesh`（`run`、`start`、`stop`、`status`）、`lib/`、`conf/`、`plugins/`、许可证 |
| `delaymesh-admin-web-<version>.tgz` | 管理台静态文件 |
| 容器镜像 | 只含 JRE 和 DelayMesh，以非 root 用户运行 |
| `deploy/k8s/` | Kustomize 清单，只包含 DelayMesh 的资源 |
| 校验和、SBOM | 随每次发布提供 |

仓库另有 `docker-compose.yml`，启动三个节点和全部依赖，只用于本地试用和开发。

### 14.2 Kubernetes

| 资源 | 说明 |
|---|---|
| StatefulSet | 默认 3 个 Pod，Pod 名作为 `node_id`；`terminationGracePeriodSeconds` 为 60 秒，留出交接时间 |
| Headless Service | 节点之间的 gRPC 地址；设置 `publishNotReadyAddresses`，未就绪的节点也能参与组网 |
| Service × 2 | 业务端口和管理端口分开 |
| PodDisruptionBudget | 最多同时中断 1 个 Pod |
| 反亲和 | 把 Pod 分散到不同主机 |
| ConfigMap、Secret | 普通配置和敏感配置；Secret 由部署方创建，清单只引用 |

### 14.3 配置

配置项可以写在 `application.yml` 中，也可以用环境变量覆盖；三种部署形态使用相同的名称。

| 变量 | 默认值 | 说明 |
|---|---|---|
| `DELAYMESH_CLUSTER_NAME` | `default` | 集群名，1 ~ 32 个小写字母、数字或连字符；所有节点必须相同，开始使用后不能修改（§5.1） |
| `DELAYMESH_NODE_ID` | 主机名 | 集群内唯一 |
| `DELAYMESH_ADVERTISED_HOST` | 主机名 | 其他节点访问本节点的地址 |
| `DELAYMESH_HTTP_PORT` | 8080 | 业务 API |
| `DELAYMESH_MANAGEMENT_PORT` | 8081 | 管理 API、指标和健康检查 |
| `DELAYMESH_GRPC_PORT` | 9080 | 节点间通信 |
| `DELAYMESH_API_TOKENS` | 空 | 业务 API 的 Token，多个用逗号分隔；为空时不校验。敏感 |
| `DELAYMESH_ADMIN_TOKENS` | 空 | 管理 API 的 Token，规则同上。敏感 |
| `DELAYMESH_ETCD_ENDPOINTS` | 必填 | 多个地址用逗号分隔 |
| `DELAYMESH_ETCD_USERNAME`、`DELAYMESH_ETCD_PASSWORD` | 空 | 敏感 |
| `DELAYMESH_REDIS_MODE` | `standalone` | `standalone`、`sentinel`、`cluster` |
| `DELAYMESH_REDIS_NODES` | 必填 | 多个地址用逗号分隔 |
| `DELAYMESH_REDIS_SENTINEL_MASTER` | `mymaster` | `sentinel` 模式下主节点的名称 |
| `DELAYMESH_REDIS_USERNAME`、`DELAYMESH_REDIS_PASSWORD` | 空 | 敏感 |
| `DELAYMESH_TIMEWHEELS_PER_NODE` | 4 | 每个节点的时间轮数，用于计算目标数量（§9.4）。所有节点应使用相同的值，以 Controller 所在节点为准 |
| `DELAYMESH_TIMEWHEEL_MAX_ENTRIES` | 2000000 | 单节点内存中的消息上限 |
| `DELAYMESH_TIMEWHEEL_MAX_PENDING` | 500000 | 单个时间轮的待投递消息上限，包括尚未加载的 |
| `DELAYMESH_STATUS_RETENTION` | `7d` | 终态消息的保留时间，包括失败消息的内容；幂等键的有效期也由它决定 |
| `DELAYMESH_DELIVERY_MAX_INFLIGHT` | 1000 | 单节点投递并发 |
| `DELAYMESH_DELIVERY_MAX_INFLIGHT_PER_DESTINATION` | 200 | 单个下游的投递并发 |
| `DELAYMESH_SINK_HTTP_ALLOWED_HOSTS` | 空 | §11.5 |
| `DELAYMESH_SINK_HTTP_ALLOW_LOOPBACK` | `false` | §11.5 |
| `DELAYMESH_SINK_KAFKA_ALLOWED_BOOTSTRAP` | 空 | §11.5 |
| `DELAYMESH_SINK_KAFKA_CLIENT_CONFIG` | 空 | Kafka Producer 配置文件路径 |
| `DELAYMESH_SINK_SIGNING_KEY` | 空 | HTTP 签名密钥，敏感 |
| `DELAYMESH_SINK_<TYPE>_<名称>` | — | 第三方 Sink 的配置，通过 `PluginContext` 提供给插件 |
| `DELAYMESH_ADMIN_CORS_ORIGINS` | 空 | §12.5 |
| `DELAYMESH_LOG_LEVEL` | `INFO` | |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | 空 | 为空时不导出链路数据；使用 OTLP 的 HTTP 协议 |
| `OTEL_TRACES_SAMPLER_ARG` | `0.1` | 新链路的采样比例，0 ~ 1 |

### 14.4 运行要求

| 对象 | 要求 |
|---|---|
| 时钟 | 所有节点开启 NTP，偏差不超过 100 毫秒，否则影响投递精度。时钟回拨时，短暂回拨等待追平，较长的回拨停止生成 ID 并告警 |
| Redis | 开启 AOF 和主从复制；**`maxmemory-policy` 必须为 `noeviction`**，否则内存不足时会丢弃消息。启动时检查并告警。内存用尽后所有写入都会失败，**包括投递状态的更新**，因此必须预留余量并对内存使用率告警 |
| ETCD | 生产环境 3 或 5 个节点，独立部署，不与 Kubernetes 控制面共用 |
| 网络 | gRPC 端口只对其他节点开放；管理端口只对运维网络开放。1.0 的节点间通信不加密，需要部署在可信网络内 |

Redis 主从复制是异步的，主节点故障并切换后，最近的少量写入可能丢失：

- 刚提交的消息丢失；
- 状态回退：刚取消的消息恢复为 `pending` 并被投递，刚送达的消息再次投递。回退的消息由对账重新触发（§7.2）；
- 幂等记录丢失：它与消息位于不同的槽位，可能只丢失其中之一。此时用同一个键重试，会产生第二条消息。

对此敏感的部署可以设置 `min-replicas-to-write`（Redis 5 中它对脚本不生效，需要 6.0 以上），或选用提供更强保证的 Redis 服务。

### 14.5 升级

- 相邻次版本支持滚动升级，每次重启一个节点，按 §8.4 交接。
- 存储的数据、ETCD 记录和 proto 只新增可选字段；读取时忽略不认识的字段。
- 需要改变写入格式时，先发布能读取新格式的版本，再在下一个次版本启用写入。

### 14.6 容量估算与扩缩容

**容量估算**：稳定运行时，待投递的消息数约等于"每秒提交数 × 平均延时（秒）"。例如每秒 1,000 条、平均延时 30 分钟，约有 180 万条。按这个数量检查三项：

| 对象 | 默认上限 | 不足时 |
|---|---|---|
| 时间轮 | 每个 50 万条，即每个节点 200 万条 | 增加节点，或调大 `DELAYMESH_TIMEWHEEL_MAX_PENDING` |
| 节点内存 | 200 万条，只计算未来 1 ~ 2 小时内到期的 | 增加节点，或同时调大 `DELAYMESH_TIMEWHEEL_MAX_ENTRIES` 和 JVM 堆内存 |
| Redis 内存 | 由部署方决定，payload 为 1 KB 时，每 100 万条约 2 GB | 扩容 Redis |

延时越长，积压越多：同样每秒 1,000 条，平均延时 1 天时约有 8,640 万条，瓶颈首先是 Redis 内存。实际配置时应为节点故障和哈希环的不均匀留出余量。

**扩容**：增加节点即可。节点稳定 30 秒后，自动分担已有的时间轮，并增加新的时间轮（§9.4）。Redis 或下游已接近上限时，需要先扩容它们。

**缩容**：

1. 逐个停止节点。它的时间轮自动交接给其他节点，完成后即可下线；
2. 确认剩余节点全部就绪，且容量足以承担全部负载；
3. 调用 `POST /admin/v1/timewheels/shrink`，填写剩余的节点数，多余的时间轮随后逐步退出。

第 3 步不是必须立即执行的。不执行时系统正常工作，只是每个节点运行的时间轮多于默认值。临时下线或滚动升级时不应执行。

积压持续增长时应提前扩容，不要等到达到上限：扩容能立即分担时间轮，但不能拆分单个时间轮已有的积压。

---

## 15. 风险与待定事项

### 15.1 风险

| 风险 | 应对 |
|---|---|
| 大量消息同时到期 | 投递受并发上限保护，延迟会上升；通过 `delaymesh_delivery_lag_seconds` 告警 |
| 单个时间轮的数据集中在一个 Redis 分片 | 消息分散到所有时间轮，时间轮随节点增加；数据量很大时，调大每个节点的时间轮数 |
| 扩容不能拆分单个时间轮已有的积压 | 可以把它整个交给空闲的节点；对积压持续增长告警，提前扩容 |
| 减少时间轮耗时较长，最多约 37 天 | 节点交接后可以立即下线，不需要等待；期间剩余的时间轮只占用少量资源 |
| 计划内交接后，旧 Leader 安排的重试没有登记到新 Leader | 由新 Leader 的对账发现，最多比原定时间晚约 70 秒 |
| 切换后大量消息需要加载 | 只加载近期的消息，按到期时间先后分批进行，新 Leader 不等待加载完成；用 `delaymesh_takeover_load_seconds` 观测 |
| 每小时加载持续失败 | 至少提前 50 分钟加载，失败时重试并告警；整点过后的对账作为兜底 |
| 提交超时但消息已写入 | 用幂等键重试；不带幂等键时尝试取消，并在 API 文档中说明 |
| ETCD 不可用期间又有节点故障 | 它的时间轮要等 ETCD 恢复后才能接管，消息不丢；对 `delaymesh_etcd_connected` 告警，尽快恢复 ETCD |
| 第三方插件影响服务稳定 | 独立的 ClassLoader 和超时要求；文档提示只安装可信插件 |

### 15.2 当前参数

以下参数按压测结果调整：

| 参数 | 值 |
|---|---|
| 每个节点的时间轮数 | 4 |
| 每个时间轮的虚拟节点数 | 512 |
| 时间轮刻度、槽位 | 100 毫秒、512 |
| 加载边界 | 未来 1 ~ 2 小时，按整点推进 |
| 对账间隔、触发阈值 | 1 分钟、到期超过 10 秒 |
| 重试随机偏移 | ±20% |
| Lease、续约间隔 | 6 秒、2 秒 |
| 投递租约 | 60 秒 |
| Leader 交接并发、稳定期、冷却期 | 2 个、30 秒、60 秒 |
| ETCD 恢复后等待节点重新注册 | 10 秒 |
| 新 Leader 接管的最长等待时间 | 10 秒 |

### 15.3 待定

| 事项 | 当前处理 |
|---|---|
| 是否自动减少时间轮 | 不支持，由管理员触发（§9.4）。系统无法区分临时故障和永久缩容 |
| 不同 Kafka 集群使用不同的认证信息 | 不支持，所有目标共用一份配置 |
| 节点间 gRPC 加密 | 不支持，依赖网络隔离 |

1.0 之后的功能见[需求文档 §6.2](02-requirements.md#62-10-之后)，设计在对应版本规划时给出。

---

## 16. 需求对照

| 需求 | 设计 |
|---|---|
| FR-1 提交 | §10.1、§5.2、§10.2、§10.3、§12.2 |
| FR-2 查询 | §4.1、§10.1、§10.6 |
| FR-3 取消 | §5.2、§10.6 |
| FR-4 消息状态 | §5.2、§10.4 |
| FR-5 投递与重试 | §5.2、§10.4、§10.5、§11、§12.3 |
| FR-6 持久化与恢复 | §5、§7.2 |
| FR-7 集群与高可用 | §6、§8、§9、§14.6 |
| FR-8 管理台 | §12.3 ~ §12.5 |
| FR-9 可观测 | §13 |
| FR-10 部署 | §14 |
| 性能 | §7.1、§10.5 |
| 安全 | §11.5、§12.1、§14.4 |

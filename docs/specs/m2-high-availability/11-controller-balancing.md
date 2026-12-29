# 迭代 11：Controller 与负载均衡

> **里程碑**：M2 · **依赖**：10 · **执行方式**：`design-first` · **最后更新**：2026-12-26
>
> 设计见[技术方案 §9](../../init/03-technical-design.md#9-controller-与负载均衡)。

## 目录

- [1. 目标](#1-目标)
- [2. 设计说明](#2-设计说明)
- [3. 依赖](#3-依赖)
- [4. 功能与流程](#4-功能与流程)
  - [4.1 计算顺序](#41-计算顺序)
  - [4.2 均衡 Leader](#42-均衡-leader)
  - [4.3 指定 Follower](#43-指定-follower)
  - [4.4 增加时间轮](#44-增加时间轮)
  - [4.5 减少时间轮](#45-减少时间轮)
  - [4.6 删除时间轮](#46-删除时间轮)
- [5. 接口](#5-接口)
- [6. 数据与规则](#6-数据与规则)
- [7. 验收](#7-验收)
- [8. 边界](#8-边界)
- [9. 附加约束](#9-附加约束)
- [10. 交付物](#10-交付物)

---

## 1. 目标

Controller 自动保持合理的分布，节点数变化时不需要人工调整：

- 每个时间轮都有 Follower，Leader 平均分布在各节点；
- 增加节点后，先分担已有的时间轮，再增加新的时间轮；
- 管理员减少时间轮后，多余的时间轮处理完已有的消息再删除。

对应 FR-7.3、FR-7.5、FR-7.6、FR-7.9、FR-7.10。

---

## 2. 设计说明

| 选择 | 理由 |
|---|---|
| 分布由一个没有副作用的 `AssignmentPlanner` 计算，执行由 Controller 负责 | 规则可以用大量随机状态测试，不需要启动集群 |
| 从节点集合最后一次变化起计时，不为每个节点单独计时 | 节点离开和加入一样会引起重新分布，滚动升级时两者都不应触发均衡 |
| 每次只计算下一步可以执行的变化，不保存完整的计划 | 状态随时可能改变，保存的计划很快过期；中断后也不需要恢复计划 |
| 一次只进行一类调整，顺序为：故障 → Follower → 均衡 Leader → 数量 | 故障优先；数量变化以稳定的分布为前提 |
| 用 Redis 中 `epoch` 的最大值表示"已关闭" | 见[里程碑规格 §4](README.md#4-迭代间的接口) |

---

## 3. 依赖

使用 07、10 的 Controller，以及 `StoragePlugin` 的 `stat`、`recount`、`takeOver`、`currentEpoch` 和 `deleteTimeWheel`。

本迭代在 `common` 中增加 `ClusterAdmin`，由 14 使用。

---

## 4. 功能与流程

### 4.1 计算顺序

每次计算（07 §4.3，由副本变化触发，另外每 5 秒一次）在 10 的步骤之后依次检查，**前一项有变化需要执行，或还没有完成时，不执行后面的**：

1. 有 `unassigned` 或原因为 `failover` 的 `switching` 时，只执行第 2 项。计划内交接不影响后面的检查，只计入并发。`creating` 的时间轮不算在内：它们的第一次指定属于创建的步骤（07 §4.4），不受本项影响；
2. 补上缺少或无效的 Follower。没有可以选择的节点时，视为已经完成；
3. 均衡 Leader；
4. 调整 Follower 的分布；
5. 增加时间轮，或继续未完成的创建（发布已经完成的时间轮不必等待第 3 项，§4.4）；
6. 推进 `retiring` 和 `deleting` 的时间轮。它们要读取 Redis，每 1 分钟执行一次；刚进入该状态时立即执行一次。这些读取与故障切换在同一个线程中，因此一次检查遇到第一个存储异常时就结束，累计超过 1 秒时也停止。1 秒后从下一个时间轮继续，发生异常的留到下一轮：Redis Cluster 只有一个分片不可用时，不影响其他分片上的时间轮。

**等待节点重新注册期间（10 §4.2）**，第 2 ~ 5 项都不执行。否则 ETCD 恢复后，最先回来的节点会让全部 Follower 重新指定一遍。

**第 3 ~ 5 项只根据已经包含自己写入的状态计算。** 写入成功后，副本要稍后才会更新。在此之前再次计算，会以为刚才的移动没有发生，于是多移动一个时间轮；它在 60 秒内又不能移回。因此一次写入成功或结果不明后，要等到涉及的每条记录都不再是被替换的那个版本（`modRevision` 不同，或者已经创建、删除），才继续计算这几项。不比较内容，也不管最后一次修改来自谁：新 Leader 可能紧接着写入 `running`，副本把两次修改合并后，看不到自己写入的内容。与 ETCD 连接正常时最多等待 10 秒，因为结果不明的写入可能根本没有执行。

第 6 项不受前面几项的影响：它不改变分布，长期没有均衡时也应当能删除。

**第 3、5 项的共同条件**：全部已注册的节点都是 `ready`，并且节点集合已经稳定 30 秒。不满足时跳过这两项，继续检查其余的。

- 稳定时间从 Controller 最后一次看到集合变化时算起。集合由每个已注册节点的 `node_id`、`instance_id` 和状态组成，因此节点离开、加入、重启和状态改变都重新计时；更换 Controller 后也重新计时。
- 有节点为 `not_ready` 或 `draining` 时不均衡：前者可能很快恢复，后者即将离开。
- **目标节点无法接管时暂停**：均衡引起的交接超时，时间轮被交回或改派之后，如果目标节点仍然以同一个 `instance_id` 注册，则 10 分钟内不执行第 3、5 项，并输出一条警告。否则时间轮会在两个节点之间反复移动，每次都有约 10 秒没有 Leader。该节点重启或离开后，暂停立即结束。每个这样的节点单独计时，只要有一个还在暂停，这两项就不执行。暂停只保存在内存中，更换 Controller 后重新判断。

### 4.2 均衡 Leader

先确定**目标分布**，再逐个移动。以下把 `creating` 按 `active` 计算，把 `deleting` 按 `retiring` 计算，没有 Leader 的不参与计算：

1. 目标分布是指每个节点的 Leader 总数、`active` 的 Leader 数，都是全部节点的平均值向下或向上取整；
2. 有多种目标分布时，选择需要移动的时间轮最少的。需要移动的数量，是各节点两类时间轮分别超出目标的数量之和；仍然相同时，按 `node_id` 从小到大，优先让前面的节点保留较多的时间轮；
3. 从某一类超出目标的节点，移动一个该类的时间轮到这一类不足的节点。每移动一个，剩余的最少移动数量减少 1；
4. 移动通过计划内交接完成，最多同时 2 个。同一时间轮 60 秒内不重复移动：优先选择不受限制的时间轮，没有时等待。

有多个可以选择时，优先选择目标节点已经是它的 Follower 的，再按时间轮编号、目标的 `node_id` 从小到大。编号按数值比较。

只比较总数是不够的：`retiring` 的时间轮不再接收新消息，某个节点上全是 `retiring` 时，它就不承担新的写入。

### 4.3 指定 Follower

**无效**是指：没有 Follower，与 Leader 相同，所在的节点未注册或不是 `ready`。没有 Leader 的时间轮不指定 Follower，等指定 Leader 之后再处理，第 2 项也不因它们而视为未完成。无效的 Follower 立即改派，不等待稳定期：

- 选择与 Leader 不同的 `ready` 节点，依次比较：同一个 Leader 节点的 Follower 中，落在该节点上的数量最少；该节点担任的 Follower 总数最少；`node_id` 较小；
- 没有可以选择的节点时，已有的 Follower 仍然注册并且与 Leader 不同的，保持不变，避免 Redis 短暂故障时清空全部记录；否则改为空；
- 处于 `switching` 的时间轮同样处理，`leader` 按新的 Leader 计算。

**调整分布**：同一个 Leader 节点的 Follower，在其他 `ready` 节点上的数量相差超过 1 时，从最多的改派一个到最少的，直到相差不超过 1。有多个时间轮可以选择时，先选编号小的。只修改记录，没有并发限制和冷却期。

修改 Follower 时 `epoch` 不变。

### 4.4 增加时间轮

Leader 已均衡，没有进行中的交接，并且 `active` 与 `creating` 的数量之和小于"就绪节点数 × 每节点的时间轮数"时：

1. 有 `retiring` 且为 `running` 的时间轮时优先恢复，按编号从小到大：在一个事务中改为 `active`，并更新哈希环；
2. 不足的部分按 07 §4.4 创建。依次指定 Leader：总数最少的节点，相同时 `active` 最少的，再相同时 `node_id` 较小的；Follower 按 §4.3 指定；
3. 全部为 `running` 后，在一个事务中改为 `active` 并发布哈希环。这一步不改变分布，因此已经全部为 `running` 时，不必等待 Leader 均衡，包括其中 60 秒的冷却。

一次最多恢复或创建 64 个。有 `creating` 的时间轮时先完成它们，再开始下一批。创建期间条件不再满足，例如新节点又离开时，已经是 `creating` 的继续完成。创建后不均衡的，由 §4.2 处理。

### 4.5 减少时间轮

`ClusterAdmin.shrink(nodeCount)` 只在 Controller 上执行，与 §4.1 的计算在同一个线程中：

1. `nodeCount` 与已注册且为 `ready` 的节点数不同，或有节点已注册但不是 `ready` 时，拒绝并返回就绪的数量。后者可能很快恢复；
2. 多余的数量为 `active` 与 `creating` 之和减去 `nodeCount × 每节点的时间轮数`，不大于 0 时返回空列表；
3. 在 `active` 中按 `stat` 的待投递数从少到多选择，相同时先选编号大的，一次最多 64 个；
4. 在一个事务中改为 `retiring` 并更新哈希环，返回被选中的编号，按数值排序。

重复调用不会使数量低于目标；一次没有减完的，再次调用继续。哈希环中至少保留 1 个。

读取 `stat` 失败、写入 ETCD 失败或结果不明、10 秒内没有完成时，抛出 `IllegalStateException`。此时可能已经生效，调用方可以用 `snapshot` 查看，也可以直接再次调用。

### 4.6 删除时间轮

1. **进入 `deleting`**：Controller 对 `retiring` 的时间轮读取 `stat`，待投递和投递中都为 0，且 `latestStateExpiry` 已过时，改为 `deleting`。此后不能再恢复。`latestStateExpiry` 是偏保守的上限，在 Redis 中至少为到期时间加 7 天（04 §6.3），因此处理完最后一条消息后约 7 天才会删除，缩短保留时间不会使它提前；
2. **Leader 永久关闭**：Leader 看到 `deleting` 至少 10 秒后，确认 `recount` 为 0、投递中为 0 且 `latestStateExpiry` 已过，再调用 `takeOver(twId, CLOSED_EPOCH)`，并对该时间轮调用 `onLost`。此后即使 ETCD 中的记录仍然写着本节点，也不再接管它。仍有消息时照常处理，1 分钟后再检查；
3. **删除记录**：Controller 看到 `currentEpoch` 为 `CLOSED_EPOCH` 后，先删除 ETCD 中的记录，再调用 `deleteTimeWheel`。后者失败时继续重试。

**第 2 步为什么等待 10 秒**：Leader 在得知 `deleting` 之前可能已经开始创建消息，08 保证一个请求在 10 秒内结束。不等待时，消息可能恰好在 `recount` 和 `takeOver` 之间写入，调用方已经收到成功，消息却再也不会投递。

**中断后继续**：

- `deleting` 的时间轮更换 Leader 之前，Controller 先读取 `currentEpoch`，已经永久关闭的直接执行第 3 步，不再指定 Leader；
- 新 Leader 接管时发现已经永久关闭的，不算接管失败，不再重试，等待 Controller 执行第 3 步；
- 只在 Redis 中有元数据，并且 `epoch` 为 `CLOSED_EPOCH` 的，说明第 3 步中断在两次删除之间。Controller 当选后核对元数据时，对它再次调用 `deleteTimeWheel`。

**ETCD 恢复到删除之前的备份**：记录中的时间轮是 `active` 或 `retiring`，在 Redis 中却已经永久关闭，没有节点能够接管，它会一直处于切换中，使均衡无法进行。因此核对元数据时，补回 Redis 中缺少的元数据之后，对 ETCD 中的每个时间轮读取 `currentEpoch`，值为 `CLOSED_EPOCH` 的，无论处于哪个阶段，都在一个事务中删除记录并从哈希环中去掉，再调用 `deleteTimeWheel`。必须先补回元数据，因为没有元数据时 `currentEpoch` 返回 0。

**幂等键登记在已删除的时间轮上**：键登记后，消息可能一直没有创建成功，这时时间轮仍可以被删除。它不会再有 Leader，按 08 §4.3 重试会一直得到 503，直到键过期。因此带幂等键的请求得到"没有 Leader"时（包括副本中没有 Leader，以及对方返回 `NOT_LEADER`），再读取一次 `loadMeta`：编号小于下一个编号，但已经没有元数据的，说明时间轮已经删除，按 `CLOSED` 处理，用 `replace` 换到新的时间轮。元数据还在时仍返回 503。不会产生第二条消息：时间轮删除之前，其中已经没有任何可以查询到的消息。

---

## 5. 接口

包 `com.delaymesh.common`，供 14 使用。07 的 `ClusterModule` 增加 `ClusterAdmin admin()` 来取得它。`snapshot` 只读取副本；列表按 `node_id` 和时间轮编号排序，状态为 ETCD 记录中的小写名称：

```java
public interface ClusterAdmin {
    ClusterSnapshot snapshot();                        // 任意节点都可以调用

    /** 只能在 Controller 上执行，返回将要退出的时间轮。 */
    List<String> shrink(int expectedNodeCount) 
            throws NotControllerException, NodeCountMismatchException;
}

public record ClusterSnapshot(
        long updatedAt,                                // 连接正常时为当前时间，否则为断开的时间
        boolean connected,
        Optional<String> controller,                   // node_id
        List<NodeView> nodes,
        List<TimeWheelView> timeWheels) {

    public record NodeView(NodeEndpoint endpoint, String status, long startedAt, int leaders, int followers) {}

    public record TimeWheelView(
            String twId,
            Optional<String> leader,
            Optional<String> follower,
            long epoch,
            String status,
            TimeWheelLifecycle lifecycle) {}
}

public class NotControllerException extends Exception {
    private final transient NodeEndpoint controller;   // 没有 Controller 时为空

    public NotControllerException(NodeEndpoint controller) { this.controller = controller; }

    public Optional<NodeEndpoint> controller() { return Optional.ofNullable(controller); }
}

public class NodeCountMismatchException extends Exception {
    private final int actual;

    public NodeCountMismatchException(int actual) { this.actual = actual; }

    public int actual() { return actual; }
}
```

包 `com.delaymesh.cluster.controller`，仅在模块内部使用。Controller 位于另一个包，因此接口是 `public` 的：

```java
public interface AssignmentPlanner {
    static AssignmentPlanner create() {
        throw new UnsupportedOperationException("implemented by iteration 11");
    }

    /** 没有副作用；相同的输入得到相同的结果。返回现在可以执行的变化，没有时为空。 */
    List<Change> plan(PlanInput input);

    /** 只返回缺少或无效的 Follower（§4.1 第 2 项）。副本还没有包含自己的写入时使用：这一项不需要等待。 */
    List<Change> repairFollowers(PlanInput input);

    /** 时间都是同一个单调时钟的毫秒数。stableSince 是节点集合最后一次变化的时间（§4.1）。 */
    record PlanInput(
            long now,
            long stableSince,
            List<PlanNode> nodes,
            List<PlanWheel> wheels,
            int timeWheelsPerNode) {}

    record PlanNode(String nodeId, boolean ready) {}        // 全部已注册的节点

    record PlanWheel(
            String twId, String leader, String follower,      // 没有时为 null
            boolean switching, boolean planned,               // planned 只在 switching 时有意义
            TimeWheelLifecycle lifecycle,
            Long lastMovedAt) {}                              // 上次开始计划内交接的时间，未知时为 null

    sealed interface Change {
        record SetFollower(String twId, String follower) implements Change {}
        record MoveLeader(String twId, String target) implements Change {}
        record AddTimeWheels(int count) implements Change {}
        record Reactivate(List<String> twIds) implements Change {}
    }
}
```

`delaymesh-server` 的 `DelayMeshServer`（08 §5）增加方法，供 14 和端到端测试使用：

```java
/** 启动完成后可以调用。 */
public ClusterAdmin admin();
```

---

## 6. 数据与规则

| 参数 | 值 |
|---|---|
| 稳定期 | 30 秒，从节点集合最后一次变化算起 |
| 交接并发、冷却期 | 2 个、60 秒 |
| 检查 `retiring`、`deleting` 的间隔 | 1 分钟 |
| 永久关闭之前的等待 | 10 秒 |
| 每次增减的上限 | 64 个，超出时分批 |

**始终成立**：

1. Leader 与 Follower 不在同一个节点；
2. 节点故障、`draining` 或 `not_ready` 都不会使时间轮减少；
3. `shrink` 之后不会自动恢复，除非就绪的节点数再次增加；
4. 哈希环中至少有 1 个时间轮；
5. 编号删除后不重复使用；
6. 删除记录的顺序是先 ETCD 后 Redis。中断后，新 Controller 根据 Redis 中的 `epoch` 继续删除，而不是把它补回。

---

## 7. 验收

**最可能出错的情况**：

- 均衡和故障切换同时修改同一个时间轮；
- 两个条件互相拉扯，同一个时间轮在两个节点之间反复移动；
- 滚动升级时，每重启一个节点就均衡一次；
- 节点临时离开后，时间轮被减少，或回来后被重复增加；
- 哈希环先于时间轮就绪发布，新消息得到"没有 Leader"；
- 删除前最后一刻写入的消息被遗漏；
- 已经永久关闭的时间轮被当作接管失败，在各节点之间反复更换；
- 写入成功后按尚未更新的副本再次计算，移动过多；
- 目标节点一直无法接管，同一个时间轮反复移动和交回；
- `retiring` 的时间轮被恢复后，仍有节点使用旧的哈希环。

运行 `./scripts/verify.sh 11`：

| 编号 | 验收项 | 判定方式 |
|---|---|---|
| 1 | 对随机生成的 10,000 个状态反复执行 `plan`，都在有限步内达到[技术方案 §9.2](../../init/03-technical-design.md#92-分配规则) 的条件，之后返回空列表 | 单元测试：1 ~ 20 个节点，1 ~ 100 个时间轮，包括 `retiring`、`deleting` 和不是 `ready` 的节点。每一步都执行返回的变化并推进时间 |
| 2 | 每一步都满足第 6 节的规则，并发和冷却期没有超出 | 同上 |
| 3 | 移动的次数等于达到均衡所需的最少次数 | 验收用另一种算法计算 §4.2 的最少数量，逐个状态比较 |
| 4 | 3 个节点增加到 4 个：Leader 为 4 / 4 / 4 / 4，时间轮为 16 个，哈希环只改变一次 | 真实的进程 |
| 5 | 持续提交期间增加节点，没有请求因为新时间轮未就绪而失败 | 同上 |
| 6 | 依次重启三个节点，期间没有发生均衡，时间轮数量不变 | 三次重启之间没有超过 30 秒的稳定期 |
| 7 | 停止一个节点并减少时间轮：选中待投递最少的；已有的消息照常查询、取消和投递；处理完后被删除 | 缩短延时和保留时间；处理完后，把 Redis 中的 `latest_state_expiry` 改为当前时间，代替等待 7 天 |
| 8 | `nodeCount` 与实际不符，或有节点未就绪时，没有任何修改 | 单元测试和进程测试 |
| 9 | 带幂等键的请求在时间轮 `retiring`、`deleting` 和删除之后重试，都没有产生第二条消息；键登记后没有创建成功的，时间轮删除后重试成功 | 逐个阶段测试；`deleting` 由 08 的验收检查 |
| 10 | 在创建、减少和删除的每一步之后终止 Controller，新 Controller 都能继续，结果相同 | 在一个进程中启动多个 `ClusterModule`，逐步注入故障 |
| 11 | 时间轮删除后，向它写入的请求仍被拒绝，编号没有重复使用 | 集成测试 |
| 12 | 目标节点无法接管时，时间轮在 10 秒后交回，之后不再移动；该节点重启后恢复均衡 | 在一个进程中启动多个 `ClusterModule` |
| 13 | 刚移动过的时间轮 60 秒内不再移动，即使目标节点在此期间重启 | 同上 |
| 14 | ETCD 恢复到删除之前的备份时，已经关闭的时间轮被清除，其余照常运行 | 同上 |
| 15 | 写入后，副本把自己的写入与新 Leader 的写入合并时，不会一直等待；结果不明时，副本更新前不移动，10 秒后继续 | 单元测试，使用可以控制的副本 |
| 16 | Redis 无响应时，第 6 项的检查在第一个异常后结束，累计超过 1 秒时停止 | 单元测试 |

---

## 8. 边界

**不做**：按消息数或 CPU 均衡；自动减少时间轮；搬动消息；管理 HTTP 接口（14）。

**允许修改的路径**：

```text
delaymesh-common/**
delaymesh-cluster/**
delaymesh-router/**
delaymesh-server/**
```

`delaymesh-common` 只允许增加第 5 节的类型，不修改已有的契约。

**需要停止并由维护者决定的情况**：分配规则之间出现无法同时满足的状态；需要修改 `TimeWheelRecord` 的字段。

---

## 9. 附加约束

- `AssignmentPlanner` 不访问时钟、网络和随机数，时间由输入提供。`plan` 一次只返回一类变化；`AddTimeWheels`、`Reactivate` 单独返回，`MoveLeader` 连同进行中的交接不超过 2 个。
- 每个变化都是单独的事务，并包含被修改记录的版本。增减时间轮与哈希环必须在同一个事务中。
- 每次均衡、增加、减少和删除都输出一条日志，包含原因、`tw_id` 和 Controller 的任期。

---

## 10. 交付物

- [ ] `AssignmentPlanner` 及其随机状态测试；
- [ ] Controller：Follower、均衡、增加、减少和删除；
- [ ] `ClusterAdmin`、`ClusterSnapshot`；
- [ ] 扩缩容和故障注入测试；
- [ ] `CHANGELOG.md` 中的变更说明。

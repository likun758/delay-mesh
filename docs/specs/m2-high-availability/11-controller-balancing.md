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

在 10 的计算之后依次检查，**前一项需要处理时，不执行后面的**：

1. 有 `switching` 或 `unassigned` 的时间轮时，只补 Follower，不均衡，也不改变数量；计划内交接除外，它只计入并发；
2. 补上缺少或无效的 Follower，立即生效；
3. 均衡 Leader；
4. 调整 Follower 的分布；
5. 增加时间轮，或继续未完成的创建；
6. 推进 `retiring` 和 `deleting` 的时间轮。

由副本变化触发，另外每 5 分钟完整检查一次。

### 4.2 均衡 Leader

只有在所有就绪节点都稳定 30 秒之后才开始。"稳定"从 Controller 第一次看到该 `instance_id` 处于 `ready` 时算起；更换 Controller 后重新计时。

1. Leader 最多与最少的节点相差超过 1 时，从最多的移动一个到最少的；
2. 总数已经均衡，但 `active` 的 Leader 数相差超过 1 时，在两个节点之间交换一个 `active` 和一个 `retiring`；
3. 移动通过计划内交接完成，最多同时 2 个，同一时间轮 60 秒内不重复移动。

有多个可以选择时，优先选择目标节点已经是 Follower 的，再按编号从小到大。

### 4.3 指定 Follower

选择与 Leader 不同的就绪节点，依次比较：同一个 Leader 节点已有的 Follower 落在该节点上的数量最少；该节点担任的 Follower 总数最少；`node_id` 较小。

只有一个就绪节点时，`follower` 为空。节点进入 `draining` 后，它担任的 Follower 立即改派。

### 4.4 增加时间轮

条件：全部就绪节点稳定 30 秒，Leader 已均衡，并且 `active` 的数量小于"就绪节点数 × 每节点的时间轮数"。

1. 有 `retiring` 的时间轮时优先恢复：在一个事务中改为 `active`，并更新哈希环；
2. 不足的部分按 07 的过程创建，直接指定 Leader 和 Follower，使增加后仍然均衡；
3. 全部为 `running` 后，在一个事务中改为 `active` 并发布哈希环。

创建期间条件不再满足，例如新节点又离开时，已经是 `creating` 的继续完成。

### 4.5 减少时间轮

`ClusterAdmin.shrink(nodeCount)` 只在 Controller 上执行：

1. `nodeCount` 与当前就绪的节点数不同时，拒绝并返回就绪的数量。有节点已注册但不是 `ready` 时同样拒绝，因为它可能很快恢复；
2. 多余的数量为 `active` 的数量减去 `nodeCount × 每节点的时间轮数`，不大于 0 时返回空列表；
3. 按待投递数从少到多选择，在一个事务中改为 `retiring` 并更新哈希环；
4. 返回被选中的编号。重复调用不会减少更多。

### 4.6 删除时间轮

每 5 分钟检查 `retiring` 的时间轮：

1. Controller 读取 `stat`。待投递和投递中都为 0，且最晚的状态过期时间已过时，改为 `deleting`；
2. Leader 得知后不再创建消息，用 `recount` 再次确认。仍有消息时照常处理，5 分钟后再检查；
3. 确认没有消息后，Leader 调用 `takeOver(twId, CLOSED_EPOCH)`，并停止该时间轮；
4. Controller 看到 `currentEpoch` 为最大值后，先删除 ETCD 中的记录，再调用 `deleteTimeWheel`。

`deleting` 的时间轮更换 Leader 时，新 Leader 可能发现它已经永久关闭，此时不算接管失败，由第 4 步继续。

---

## 5. 接口

包 `com.delaymesh.common`，供 14 使用。07 的 `ClusterModule` 增加 `ClusterAdmin admin()` 来取得它：

```java
public interface ClusterAdmin {
    ClusterSnapshot snapshot();                        // 任意节点都可以调用

    /** 只能在 Controller 上执行，返回将要退出的时间轮。 */
    List<String> shrink(int expectedNodeCount) throws NotControllerException, NodeCountMismatchException;
}

public record ClusterSnapshot(
        long updatedAt,                                // 与 ETCD 断开时，为最后一次更新的时间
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

包 `com.delaymesh.cluster.controller`，仅在模块内部使用：

```java
interface AssignmentPlanner {
    /** 没有副作用；相同的输入得到相同的结果。返回现在可以执行的变化，没有时为空。 */
    List<Change> plan(PlanInput input);

    record PlanInput(
            long now,
            List<PlanNode> nodes,
            List<PlanWheel> wheels,
            int timeWheelsPerNode) {}

    record PlanNode(String nodeId, boolean ready, long readySince) {}

    record PlanWheel(
            String twId, String leader, String follower,      // 没有时为 null
            boolean switching, boolean planned,
            TimeWheelLifecycle lifecycle, long lastMovedAt) {}

    sealed interface Change {
        record SetFollower(String twId, String follower) implements Change {}
        record MoveLeader(String twId, String target) implements Change {}
        record AddTimeWheels(int count) implements Change {}
        record Reactivate(List<String> twIds) implements Change {}
    }
}
```

---

## 6. 数据与规则

| 参数 | 值 |
|---|---|
| 稳定期 | 30 秒 |
| 交接并发、冷却期 | 2 个、60 秒 |
| 完整检查的间隔 | 5 分钟 |
| 每次增减的上限 | 64 个，超出时分批 |

**始终成立**：

1. Leader 与 Follower 不在同一个节点；
2. 节点故障、`draining` 或 `not_ready` 都不会使时间轮减少；
3. `shrink` 之后不会自动恢复，除非就绪的节点数再次增加；
4. 哈希环中至少有 1 个时间轮；
5. 删除记录的顺序是先 ETCD 后 Redis。中断后，新 Controller 根据 Redis 中的 `epoch` 继续删除，而不是把它补回。

---

## 7. 验收

**最可能出错的情况**：

- 均衡和故障切换同时修改同一个时间轮；
- 两个条件互相拉扯，同一个时间轮在两个节点之间反复移动；
- 滚动升级时，每重启一个节点就均衡一次；
- 节点临时离开后，时间轮被减少，或回来后被重复增加；
- 哈希环先于时间轮就绪发布，新消息得到"没有 Leader"；
- 删除前最后一刻写入的带幂等键的消息被遗漏；
- `retiring` 的时间轮被恢复后，仍有节点使用旧的哈希环。

运行 `./scripts/verify.sh 11`：

| 编号 | 验收项 | 判定方式 |
|---|---|---|
| 1 | 对随机生成的 10,000 个状态反复执行 `plan`，都在有限步内达到[技术方案 §9.2](../../init/03-technical-design.md#92-分配规则) 的条件，之后返回空列表 | 单元测试：1 ~ 20 个节点，1 ~ 100 个时间轮，包括 `retiring` |
| 2 | 每一步都满足第 6 节的规则，并发和冷却期没有超出 | 同上 |
| 3 | 移动的次数等于达到均衡所需的最少次数 | 与已有分布比较计算 |
| 4 | 3 个节点增加到 4 个：Leader 为 4 / 4 / 4 / 4，时间轮为 16 个，哈希环只改变一次 | 真实的进程 |
| 5 | 持续提交期间增加节点，没有请求因为新时间轮未就绪而失败 | 同上 |
| 6 | 依次重启三个节点，期间没有发生均衡，时间轮数量不变 | 每次重启间隔小于 30 秒 |
| 7 | 停止一个节点并减少时间轮：选中待投递最少的；已有的消息照常查询、取消和投递；处理完后被删除 | 缩短延时和保留时间 |
| 8 | `nodeCount` 与实际不符，或有节点未就绪时，没有任何修改 | 单元测试和进程测试 |
| 9 | 带幂等键的请求在时间轮 `retiring`、`deleting` 和删除之后重试，都没有产生第二条消息 | 逐个阶段测试 |
| 10 | 在创建、减少和删除的每一步之后终止 Controller，新 Controller 都能继续，结果相同 | 逐步注入故障 |
| 11 | 时间轮删除后，向它写入的请求仍被拒绝，编号没有重复使用 | 集成测试 |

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

- `AssignmentPlanner` 不访问时钟、网络和随机数，时间由输入提供。
- 每个变化都是单独的事务，并包含被修改记录的版本。增减时间轮与哈希环必须在同一个事务中。
- 每次均衡、增加、减少和删除都输出一条日志，包含原因、`tw_id` 和 Controller 的任期。

---

## 10. 交付物

- [ ] `AssignmentPlanner` 及其随机状态测试；
- [ ] Controller：Follower、均衡、增加、减少和删除；
- [ ] `ClusterAdmin`、`ClusterSnapshot`；
- [ ] 扩缩容和故障注入测试；
- [ ] `CHANGELOG.md` 中的变更说明。

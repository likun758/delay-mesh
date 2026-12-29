# 迭代 09：投递核心

> **里程碑**：M1 · **依赖**：08 · **执行方式**：`design-first` · **最后更新**：2026-12-28
>
> 设计见[技术方案 §10.4、§10.5](../../init/03-technical-design.md#104-投递) 和 [§11.4](../../init/03-technical-design.md#114-重试)。

## 目录

- [1. 目标](#1-目标)
- [2. 设计说明](#2-设计说明)
- [3. 依赖](#3-依赖)
- [4. 功能与流程](#4-功能与流程)
  - [4.1 一次投递](#41-一次投递)
  - [4.2 结果处理](#42-结果处理)
  - [4.3 存储异常](#43-存储异常)
  - [4.4 恢复中断的投递](#44-恢复中断的投递)
  - [4.5 停止一个时间轮](#45-停止一个时间轮)
  - [4.6 关闭](#46-关闭)
- [5. 接口](#5-接口)
- [6. 数据与规则](#6-数据与规则)
- [7. 验收](#7-验收)
- [8. 边界](#8-边界)
- [9. 附加约束](#9-附加约束)
- [10. 交付物](#10-交付物)

---

## 1. 目标

消息到期后，取得投递权，调用 Sink，写回结果，并在失败时安排重试。一个下游变慢时，其他下游不受影响；投递中断后，消息能够恢复。

完成后，M1 的全部场景可以运行。对应 FR-4.2、FR-4.3、FR-5.2 ~ FR-5.5。

---

## 2. 设计说明

![投递的排队与并发](images/09-delivery-queues.svg)

| 选择 | 理由 |
|---|---|
| 先取得下游的许可，再取得节点的许可 | 顺序相反时，慢下游的消息会占着节点的许可等待，其他下游无法投递 |
| 等待时不取得投递权 | 消息仍是 `pending`，可以取消，也不会因为排队而使租约过期 |
| 每次投递使用一个虚拟线程，直到写回结果 | 流程是顺序的，写成同步代码最容易检查；并发由许可限制 |
| 用一个集合记录正在处理的 `message_id` | 对账和重复触发会多次通知同一条消息 |
| 重试策略是一个没有状态的类 | 间隔只取决于重试次数，1.0 不允许按消息配置 |

---

## 3. 依赖

使用 `StoragePlugin`、`SinkRegistry`、`TimeWheelRegistry`、`DelayMeshMetrics` 和 `RecordingSink`。

产出 `DeliveryEngine`，它实现 `DueMessageHandler` 和 `LeadershipListener`。`server` 用它替换 08 的临时实现。

---

## 4. 功能与流程

### 4.1 一次投递

1. `onDue` 为消息创建一个登记对象，放入正在处理的集合。集合中已有同一条消息，或引擎已经关闭时返回 `false`；已有的登记属于更早任期中已经开始的投递时，用新的替换它（见 §4.5）。登记成功后放入读取队列并返回 `true`。它在定时线程中执行，不访问存储，不等待，不使用可中断的调用；
2. 读取线程查询 `findState`：
   - 消息不存在或不是 `pending`：结束；
   - 还没有到 `next_attempt_at`：结束，并用这个时间重新调用 `TimeWheel.add`。触发和安排重试同时发生时会出现这种情况，`claim` 不检查到期时间，必须在这里检查；
   - 其他：按 `destination` 放入对应下游的等待队列；
3. 调度器依次取得下游许可和节点许可，启动虚拟线程；
4. 从 `TimeWheelRegistry` 取得时间轮，没有则结束；以它的 `epoch` 和 60 秒的租约调用 `claim`，返回空则结束；
5. 用 `SinkRegistry.prepare` 得到 Sink 并调用 `deliver`；
6. 根据结果调用 `complete`；
7. **从正在处理的集合中移除，再**在需要重试时调用 `TimeWheel.add`，最后释放许可。

任何一步结束或抛出异常，都必须从集合中移除并释放许可，只有 §4.3 中等待重新读取的消息留在集合中。**移除时比较登记对象，不只比较 `message_id`**：租约过期后，同一条消息可能已经有了新的登记（§4.4）。

第 2 步和第 7 步的 `TimeWheel` 都从 `TimeWheelRegistry` 重新取得，找不到时不登记，由新的 Leader 加载。

### 4.2 结果处理

| Sink 的结果 | 目标状态 |
|---|---|
| 成功 | `delivered` |
| 可重试，且 `retry_count` 小于 5 | `pending`，按重试策略计算 `next_attempt_at` |
| 可重试，但次数已用完 | `failed` |
| 不可重试 | `failed` |
| Sink 抛出异常或 `Error`，或返回 `null` | 按可重试处理，错误码 `SINK_ERROR`，摘要只有异常的简单类名（`getSimpleName()`），因为异常信息可能包含敏感内容 |
| 找不到对应的 Sink | 按可重试处理，错误码 `SINK_NOT_INSTALLED`，并记录包含 `sink_type` 的警告日志 |
| 配置不再合法 | 按不可重试处理，错误码 `INVALID_SINK_CONFIG`，摘要为 Sink 给出的说明 |
| 目标不在允许范围内 | 按不可重试处理，错误码 `SINK_TARGET_NOT_ALLOWED`，摘要为 Sink 给出的说明 |

`complete` 返回 `false`，并且此前没有结果不明的写入（第一次就返回，或之前几次都确定没有执行），说明消息已被恢复或重新投递：忽略本次结果，不登记重试，并记录日志，`result` 记为 `superseded`。

### 4.3 存储异常

| 步骤 | 处理 |
|---|---|
| 读取或 `claim` 时存储不可用，或抛出没有预料到的异常 | 释放许可，1 ~ 5 秒（随机）后重新放入读取队列。消息仍在集合中，不会重复排队 |
| `claim` 超时 | 相同。如果实际已经取得，消息处于 `delivering`，租约过期后恢复 |
| `claim` 时任期过期 | 调用 `fence`，结束。如果本节点已经以新的任期重新接管，则 1 ~ 5 秒后重新读取：新任期触发这条消息时，可能已被当作重复而忽略 |
| `complete` 时存储不可用、超时或抛出没有预料到的异常 | 每秒用同样的内容重试，直到成功或租约到期。期间一直持有许可：存储不可用时，其他投递也无法开始 |
| `complete` 的某次结果不明，之后的重试返回 `false` | 按已经写入处理。需要重试，并且这次投递的登记对象仍在集合中时，登记重试。登记对象已被移除，说明消息已经恢复并重新安排，再登记会推迟它 |
| 直到租约到期仍未写回 | 结束。消息由 §4.4 恢复，下游会再次收到。需要重试并且结果不明时，按上一行登记：写入可能已经生效，这时 §4.4 找不到它 |

等待重新读取的消息在 `onLost` 和关闭时同样清除。

### 4.4 恢复中断的投递

- 每 5 秒对本节点的每个时间轮调用 `findInterrupted(twId, now, 0, 100)`，逐条 `recover`。返回满 100 条，并且其中至少有一条的 `recover` 返回 `true` 时，才继续下一批；否则等下一次检查，避免对同一批消息不停地重试。一个时间轮的存储异常不影响其他时间轮，5 秒后再试；任期过期时调用 `fence`。
- **`recover` 超时或抛出没有预料到的异常时，按已经恢复处理**：同样移除旧的登记并登记到时间轮，再继续下一条，但不计入恢复的数量，也不能作为继续下一批的理由。如果它其实已经生效，消息已是 `pending`，`findInterrupted` 不会再返回它，不登记就只能等对账发现；如果没有生效，第 2 步会发现它不是 `pending`，5 秒后再次恢复；如果在第 2 步读取之后才生效，由 06 的对账在约 1 分钟后发现。确定没有执行（`StorageUnavailableException`）时结束这一批。
- 恢复成功后，先把旧的登记对象从集合中移除，再立即登记到时间轮。否则 Sink 仍未返回时，新的到期通知会被当作重复而忽略。旧的投递结束时只写回结果（会被拒绝）并释放自己的许可。
- `onAcquired` 的原因为 `FAILOVER` 时，以当前任期作为 `epochBefore` 查询并立即恢复；为 `PLANNED` 时不处理，由上面的检查恢复过期的租约。
- `onAcquired` 中有任何一条恢复失败或结果不明时，处理完这一批后抛出异常，由 `cluster` 重试。已有结果不明，并且从 `onAcquired` 开始已超过 5 秒时，不再处理剩余的消息，直接抛出异常：每条都可能等到超时，不能让接管一直停在这里。
- 恢复成功的数量计入 `leaseRecovered`，两种情况都包括。

### 4.5 停止一个时间轮

`onLost` 清除该时间轮在读取队列和等待队列中的消息，并从集合中移除；已经启动的投递继续完成并写回结果。任期小于已接管的任期时忽略。它不等待任何投递。

节点可能在旧的投递结束之前重新成为 Leader，而消息已被其他节点恢复。旧的投递不能挡住它：新任期触发时替换旧的登记对象并重新投递，旧的结果会被拒绝。下游可能同时收到两次。

清除与第 2 ~ 4 步同时发生时，可能仍有个别消息进入第 4 步，此时时间轮已经不在 `TimeWheelRegistry` 中，因此不会取得投递权。

### 4.6 关闭

1. `onDue` 返回 `false`，停止恢复检查，清空读取队列和等待队列；
2. 最多等待 30 秒，让已启动的投递完成并写回结果，不中断它们；
3. 期满仍未完成时，记录它们的数量并返回。线程都是虚拟线程，不阻止进程退出。

重复关闭没有影响。关闭后 `onAcquired` 抛出 `IllegalStateException`，`onLost` 没有作用。

`server` 收到 `SIGTERM` 后，在停止 Controller 之后、关闭 `membership` 之前关闭 `DeliveryEngine`。顺序相反时，注册先被撤销，其他节点接管后会立即重新投递仍在进行的消息，下游因此收到重复消息。

时间轮由 `membership.close()` 停止，因此在等待投递完成的最多 30 秒内，本节点仍是 Leader，仍接受其他节点转发的提交，但不再投递：到期的消息由新的 Leader 接管后加载，延迟是这段时间加上选举和接管的时间；只有一个节点时，要等它重新启动。[10](../m2-high-availability/10-failover-handover.md) 先交出时间轮再等待，消除这段延迟；本次迭代不处理。

---

## 5. 接口

包 `com.delaymesh.delivery`：

```java
public interface DeliveryEngine extends DueMessageHandler, LeadershipListener, AutoCloseable {
    static DeliveryEngine create(
            StoragePlugin storage,
            SinkRegistry sinks,
            TimeWheelRegistry timeWheels,
            RetryPolicy retryPolicy,
            DelayMeshMetrics metrics,
            Clock clock,
            DeliveryConfig config) {
        throw new UnsupportedOperationException("implemented by iteration 09");
    }

    int inflight();                        // 已取得节点许可、尚未释放的投递数
    int inflight(String twId);
    boolean awaitIdle(Duration timeout) throws InterruptedException;   // 等待已启动的投递全部完成
    @Override void close();
}

public record DeliveryConfig(
        int maxInflight,                   // DELAYMESH_DELIVERY_MAX_INFLIGHT，默认 1,000
        int maxInflightPerDestination) {}  // DELAYMESH_DELIVERY_MAX_INFLIGHT_PER_DESTINATION，默认 200

public interface RetryPolicy {
    int MAX_RETRIES = 5;

    /** 使用 §6 的间隔；random 由测试指定时，结果可以重现。 */
    static RetryPolicy standard(RandomGenerator random) {
        throw new UnsupportedOperationException("implemented by iteration 09");
    }

    /** retryCount 为已经重试的次数，0 ~ 4。返回值已包含随机偏移。 */
    Duration nextDelay(int retryCount);
}
```

`DeliveryConfig` 的两个值都为 1 ~ 100,000，无效时 `create` 抛出 `IllegalArgumentException`。每个下游的上限可以大于节点上限，此时由节点上限决定。`create` 立即开始工作，没有单独的启动方法。

`DeliveryEngine` 与 `TimeWheelManager` 互相引用，创建方法见[里程碑规格 §4](README.md#4-迭代间的接口)。

---

## 6. 数据与规则

| 参数 | 值 |
|---|---|
| 投递租约 | 60 秒，从 `claim` 时算起 |
| 重试间隔 | 30 秒 × 2^`retry_count`，乘以 0.8 ~ 1.2 之间均匀分布的随机数，从 `finished_at` 算起 |
| 读取线程 | 32 个虚拟线程 |
| 检查过期租约 | 5 秒 |
| 写回结果的重试间隔 | 1 秒 |
| 时间的来源 | 与存储中的时间比较的（到期、租约、`started_at` 等）使用传入的 `Clock`；等待的时长（1 秒、1 ~ 5 秒、5 秒、30 秒）使用真实时间，`Clock` 静止时等待仍会结束 |
| `attempt_id` | 128 位随机数，每次 `claim` 都重新生成 |

- **不同下游轮流取得节点许可**，按开始等待的先后排列，每次每个下游最多启动一条，仍有消息的排到最后，避免积压最多的下游长期占用。达到自己上限的下游不参加轮流，许可归还后重新排到最后。
- 同一个下游的消息按进入等待队列的先后启动。
- 没有等待和投递中消息的下游，其队列立即删除。`destination` 由请求决定，数量没有上限，不能永久保留。
- 正在处理的集合不会超过本节点已触发的消息数，不另设上限。
- `last_error` 由错误码和摘要组成，不包含异常的完整信息。
- `started_at` 是 `claim` 成功的时间，`finished_at` 是 Sink 返回的时间，都取自传入的 `Clock`。
- Sink 必须自己限制时间（见[技术方案 §11.1](../../init/03-technical-design.md#111-插件接口)）。引擎不中断 Sink：中断不能让已经发出的请求撤回，还可能破坏连接池。一直不返回的 Sink 会一直占用许可，由 `DELIVERY_INFLIGHT` 发现。
- `deliveryFinished` 的 `result` 为 `delivered`、`retry`、`failed` 或 `superseded`（结果没有写入）。每次投递只记录一次。
- `DELIVERY_WAITING` 和 `DELIVERY_INFLIGHT` 按 `sink_type` 输出，某个类型第一次出现时登记，关闭时注销。前者包括等待队列，不包括读取队列。
- `deliveryStarted` 只在 `attempt` 为 1 时记录，延迟为 `claim` 成功的时间减去 `deliver_at`。

---

## 7. 验收

**最可能出错的情况**：

- 先取得节点许可再等待下游许可，一个慢下游使所有投递停止；
- 先登记重试再从集合中移除，重试很快到期时被当作重复通知丢弃；
- 某个异常分支没有释放许可，运行一段时间后投递停止；
- 写回结果超时后重试，第二次返回 `false`，被误认为消息已被其他节点处理；
- 恢复与正常完成同时发生，旧的结果覆盖新的投递；
- 关闭时中断了正在执行的下游请求；
- 租约过期后，旧的投递仍占着集合中的位置，恢复的消息被当作重复而忽略；
- 触发时读到的是重试前的状态，重试被提前投递；
- 节点重新成为 Leader 后，旧任期中没有结束的投递挡住同一条消息。

运行 `./scripts/verify.sh 09`：

| 编号 | 验收项 | 判定方式 |
|---|---|---|
| 1 | 通过 `MinimalPathContract` | 用 `DeliveryEngine` 替换投递环节。`runUntilIdle` 要等到读取队列、等待队列和投递中都没有消息，不能只用 `awaitIdle`，它只等待已启动的投递 |
| 2 | §4.2、§4.3 表格中的每一行都有用例 | 使用可以指定故障的内存存储和 `RecordingSink` |
| 3 | 下游隔离：一个下游每次响应 25 秒并积压 1,000 条，另一个下游的 1,000 条消息在 5 秒内全部送达 | 单元测试 |
| 4 | 下游并发不超过 200，节点并发不超过 1,000 | 记录 Sink 中同时执行的最大数量 |
| 5 | 重试间隔在规定的范围内，1,000 次采样覆盖范围的两端 | 单元测试 |
| 6 | 等待中的消息可以取消，取消后没有投递，没有消耗重试次数 | 并发测试 |
| 7 | 租约过期后恢复，旧的结果被拒绝；`retry_count` 不变，`attempt` 加一 | 可控时钟 |
| 8 | 处理 10 万条消息并随机注入各种异常后，许可全部归还，集合和下游队列为空 | 压力测试；下游队列已删除从外部看不到，由模块自己的单元测试检查 |
| 9 | 一条消息同时收到 100 次到期通知，只投递一次 | 并发测试 |
| 10 | `onLost` 后不再取得该时间轮的投递权，已启动的投递写回了结果；重新成为 Leader 后，它不妨碍同一条消息再次投递 | 单元测试 |
| 11 | 触发早于 `next_attempt_at` 时不投递，并在到期后投递 | 单元测试 |
| 12 | 关闭时等待正在进行的投递，结果写回之后才撤销注册 | 两个节点，`SIGTERM` 时下游正在处理，核对只投递了一次 |
| 13 | 真实进程：提交后按时投递，失败后重试，`kill -9` 后恢复 | 运行[里程碑规格 §2](README.md#2-端到端场景) 的 E1、E2、E5 |

---

## 8. 边界

**不做**：HTTP 和 Kafka Sink（12）；多节点切换的验证（10）；手动重新投递（14）；死信队列和自定义重试策略。

**允许修改的路径**：

```text
delaymesh-delivery/**
delaymesh-server/**
```

**需要停止并由维护者决定的情况**：需要在取得投递权之前调用 Sink；需要放宽 `complete` 的条件；吞吐达不到里程碑的门槛。

---

## 9. 附加约束

- 持有许可期间，除 Sink 和存储外不等待其他资源。
- `server` 增加配置 `DELAYMESH_DELIVERY_MAX_INFLIGHT` 和 `DELAYMESH_DELIVERY_MAX_INFLIGHT_PER_DESTINATION`，校验方式与 [08 §6.5](08-ingress-routing.md#65-配置) 相同。
- 不使用 `synchronized` 包裹可能阻塞的调用，避免占住虚拟线程的底层线程。
- 不记录 payload、`sink_config` 和 Sink 的响应内容。

---

## 10. 交付物

- [ ] `DeliveryEngine`、`RetryPolicy` 和下游队列；
- [ ] `server` 中的组装和配置；
- [ ] 单元测试、并发测试、最小链路测试和进程级测试；
- [ ] 模块的 `AGENTS.md`；
- [ ] `CHANGELOG.md` 中的变更说明。

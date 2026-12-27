# 迭代 09：投递核心

> **里程碑**：M1 · **依赖**：08 · **执行方式**：`design-first` · **最后更新**：2026-12-26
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

1. `onDue` 把 `message_id` 加入正在处理的集合，已存在则返回 `false`；加入成功则放入读取队列并返回 `true`；
2. 读取线程查询 `findState`，不是 `pending` 或还没有到 `next_attempt_at` 的直接结束；否则按 `destination` 放入对应下游的等待队列；
3. 调度器依次取得下游许可和节点许可，启动虚拟线程；
4. 从 `TimeWheelRegistry` 取得时间轮，没有则结束；以它的 `epoch` 和 60 秒的租约调用 `claim`，返回空则结束；
5. 用 `SinkRegistry.prepare` 得到 Sink 并调用 `deliver`；
6. 根据结果调用 `complete`；
7. **从正在处理的集合中移除，再**在需要重试时调用 `TimeWheel.add`，最后释放许可。

任何一步结束或抛出异常，都必须从集合中移除并释放许可。

### 4.2 结果处理

| Sink 的结果 | 目标状态 |
|---|---|
| 成功 | `delivered` |
| 可重试，且 `retry_count` 小于 5 | `pending`，按重试策略计算 `next_attempt_at` |
| 可重试，但次数已用完 | `failed` |
| 不可重试 | `failed` |
| Sink 抛出异常 | 按可重试处理，错误码 `SINK_ERROR` |
| 找不到对应的 Sink | 按可重试处理，错误码 `SINK_NOT_INSTALLED`，并告警 |
| 配置不再合法 | 按不可重试处理，错误码 `INVALID_SINK_CONFIG` |
| 目标不在允许范围内 | 按不可重试处理，错误码 `SINK_TARGET_NOT_ALLOWED` |

`complete` 返回 `false` 说明消息已被恢复或重新投递，忽略本次结果并记录日志。

### 4.3 存储异常

| 步骤 | 处理 |
|---|---|
| 读取或 `claim` 时存储不可用 | 释放许可，1 ~ 5 秒（随机）后重新放入读取队列。消息仍在集合中，不会重复排队 |
| `claim` 超时 | 相同。如果实际已经取得，消息处于 `delivering`，租约过期后恢复 |
| `claim` 时任期过期 | 调用 `fence`，结束 |
| `complete` 时存储不可用或超时 | 每秒重试，直到成功或租约到期。重复写回时，`attempt_id` 不再匹配而返回 `false`，按已完成处理 |

### 4.4 恢复中断的投递

- 每 5 秒对本节点的每个时间轮调用 `findInterrupted(twId, now, 0, 100)`，逐条 `recover`，成功的立即登记到时间轮，并计入 `leaseRecovered`。返回满 100 条时继续下一批。
- `onAcquired` 的原因为 `FAILOVER` 时，以当前任期作为 `epochBefore` 查询并立即恢复；为 `PLANNED` 时不处理，由上面的检查恢复过期的租约。
- `onAcquired` 中恢复失败时抛出异常，由 `cluster` 重试。

### 4.5 停止一个时间轮

`onLost` 清除该时间轮在读取队列和等待队列中的消息，已经启动的投递继续完成并写回结果。

### 4.6 关闭

停止接收新的到期通知，清空等待队列，最多等待 30 秒让已启动的投递完成。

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

    int inflight();                        // 已取得许可、尚未结束的投递数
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
| `attempt_id` | 128 位随机数，每次 `claim` 都重新生成 |

- **不同下游轮流取得节点许可**，每次每个下游最多启动一条，避免积压最多的下游长期占用。
- 没有等待和投递中消息的下游，其队列立即删除。`destination` 由请求决定，数量没有上限，不能永久保留。
- 正在处理的集合不会超过本节点已触发的消息数，不另设上限。
- `last_error` 由错误码和摘要组成，不包含异常的完整信息。
- `deliveryStarted` 只在 `attempt` 为 1 时记录，延迟为 `claim` 成功的时间减去 `deliver_at`。

---

## 7. 验收

**最可能出错的情况**：

- 先取得节点许可再等待下游许可，一个慢下游使所有投递停止；
- 先登记重试再从集合中移除，重试很快到期时被当作重复通知丢弃；
- 某个异常分支没有释放许可，运行一段时间后投递停止；
- 写回结果超时后重试，第二次返回 `false`，被误认为消息已被其他节点处理；
- 恢复与正常完成同时发生，旧的结果覆盖新的投递；
- 关闭时中断了正在执行的下游请求。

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
| 8 | 处理 10 万条消息并随机注入各种异常后，许可全部归还，集合和下游队列为空 | 压力测试 |
| 9 | 一条消息同时收到 100 次到期通知，只投递一次 | 并发测试 |
| 10 | `onLost` 后不再取得该时间轮的投递权，已启动的投递写回了结果 | 单元测试 |
| 11 | 真实进程：提交后按时投递，失败后重试，`kill -9` 后恢复 | 运行[里程碑规格 §2](README.md#2-端到端场景) 的 E1、E2、E5 |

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
- 不使用 `synchronized` 包裹可能阻塞的调用，避免占住虚拟线程的底层线程。
- 不记录 payload、`sink_config` 和 Sink 的响应内容。

---

## 10. 交付物

- [ ] `DeliveryEngine`、`RetryPolicy` 和下游队列；
- [ ] `server` 中的组装和配置；
- [ ] 单元测试、并发测试、最小链路测试和进程级测试；
- [ ] 模块的 `AGENTS.md`；
- [ ] `CHANGELOG.md` 中的变更说明。

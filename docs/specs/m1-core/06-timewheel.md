# 迭代 06：时间轮

> **里程碑**：M1 · **依赖**：02 · **执行方式**：`loop` · **最后更新**：2026-12-26
>
> 调度、加载和对账的设计见[技术方案 §7](../../init/03-technical-design.md#7-时间轮)，接管的顺序见 [§8.2](../../init/03-technical-design.md#82-接管时的加载)。

## 目录

- [1. 目标](#1-目标)
- [2. 设计说明](#2-设计说明)
- [3. 依赖](#3-依赖)
- [4. 功能与流程](#4-功能与流程)
  - [4.1 接管](#41-接管)
  - [4.2 登记与触发](#42-登记与触发)
  - [4.3 每小时加载](#43-每小时加载)
  - [4.4 对账](#44-对账)
  - [4.5 停止](#45-停止)
- [5. 接口](#5-接口)
- [6. 数据与规则](#6-数据与规则)
- [7. 验收](#7-验收)
- [8. 边界](#8-边界)
- [9. 附加约束](#9-附加约束)
- [10. 交付物](#10-交付物)

---

## 1. 目标

节点成为某个时间轮的 Leader 后，从存储加载近期的消息，并在到期时通知 `DueMessageHandler`。内存中的索引丢失、遗漏或重复，都不会造成消息丢失或提前投递。

对应 FR-6.1、FR-6.2，以及需求文档 §5.1 的投递精度和积压。

---

## 2. 设计说明

![加载边界](images/06-load-horizon.svg)

| 选择 | 理由 |
|---|---|
| 使用 Netty `HashedWheelTimer`，每个 Leader 时间轮一个 | 见[技术方案 D3](../../init/03-technical-design.md#2-关键决策)。独立的定时线程使时间轮之间互不影响 |
| 用一个 `messageId → 登记` 的表管理覆盖和取消 | Netty 的定时任务没有去重能力 |
| 每次登记是一个新对象，触发时核对表中是否仍是自己 | 重新登记后，旧的定时任务可能已经开始执行，只取消是不够的 |
| 定时器封装在内部接口 `TimerBackend` 之后 | Netty 使用 `System.nanoTime()`，无法由测试控制；测试使用手动推进的实现 |
| 加载、对账和统计使用公共的线程池，与定时线程分开 | 存储变慢时不影响触发 |

---

## 3. 依赖

使用 `StoragePlugin` 的 `takeOver`、`scanPending`、`stat`、`recount`，以及 `DueMessageHandler` 和 `DelayMeshMetrics`。测试使用内存存储，不需要 Redis。

产出 `TimeWheelManager`，它同时实现 `TimeWheelRegistry` 和 `LeadershipListener`，由 08 组装。

---

## 4. 功能与流程

### 4.1 接管

`onAcquired` 依次执行：

1. 调用 `StoragePlugin.takeOver`。失败时抛出异常，不创建时间轮；
2. 确定加载边界为下一个小时结束，创建时间轮并加入注册表，此后 `find` 能找到它；
3. 启动定时器，在后台从过去 7 天开始加载，然后返回。

加载不在 `onAcquired` 中等待完成，因此接管的耗时与消息数量无关。加载从最早的消息开始，已到期的先触发。

同一任期的重复通知直接忽略；任期更大时，先停止旧的时间轮再重新接管。

### 4.2 登记与触发

- `add`：到期时间在边界之后返回 `false`；已到期的立即触发；其余交给定时器，单次最长 1 小时。
- 定时任务执行时，先确认登记仍然有效，再用系统时间检查是否到期：未到期则重新登记；到期则从表中移除并调用 `onDue`。
- `onDue` 返回 `false` 说明 `delivery` 已经持有该消息，不需要处理。

### 4.3 每小时加载

每个时间轮在整点后的固定偏移执行，偏移为 `murmur3_32(twId) % 600` 秒：

1. 先把边界推进到下一个小时结束；
2. 再扫描新增的一小时；
3. 失败时每隔 5 秒重试，从中断的小时重新扫描，并告警。

`add` 只比较边界，不关心加载是否完成。`LOAD_HORIZON_SECONDS` 使用**已加载完成**的边界。

### 4.4 对账

| 间隔 | 范围 | 处理 |
|---|---|---|
| 1 分钟 | 到期 10 秒以上、2 小时以内 | 对每条调用 `onDue`，返回 `true` 的计入 `reconcileRecovered` |
| 1 小时 | 过去 7 天 | 同上 |
| 接管后和每天 | 全部时间桶 | 调用 `recount` 校正待投递数 |

上一次对账没有结束时，跳过本次。

### 4.5 停止

`onLost`、`fence` 和关闭使用同一个过程：从注册表移除，停止定时器，清空登记。返回后不再调用 `onDue`，正在进行的加载在下一批之前结束。

存储操作抛出 `StaleEpochException` 时，`TimeWheelManager` 对自己执行 `fence`。

---

## 5. 接口

包 `com.delaymesh.timewheel`：

```java
public interface TimeWheelManager extends TimeWheelRegistry, LeadershipListener, AutoCloseable {
    static TimeWheelManager create(
            StoragePlugin storage,
            DueMessageHandler handler,
            DelayMeshMetrics metrics,
            Clock clock,
            TimeWheelConfig config) {
        throw new UnsupportedOperationException("implemented by iteration 06");
    }

    @Override void close();
}

public record TimeWheelConfig(
        long maxEntriesPerNode,        // DELAYMESH_TIMEWHEEL_MAX_ENTRIES，默认 2,000,000
        long maxPendingPerWheel) {}    // DELAYMESH_TIMEWHEEL_MAX_PENDING，默认 500,000

/** 仅在模块内部使用，测试时替换为手动推进的实现。 */
interface TimerBackend {
    void start();
    Cancellable schedule(Runnable task, Duration delay);   // task 在定时线程中执行
    void stop();

    interface Cancellable { void cancel(); }
}
```

---

## 6. 数据与规则

| 参数 | 值 |
|---|---|
| 刻度、槽位 | 100 毫秒、512 |
| 单次登记的最长延时 | 1 小时 |
| 公共线程池 | 4 个线程；同一时间轮的加载和对账依次执行 |
| 容量计数的更新间隔 | 1 秒 |

**容量**：`hasCapacity()` 在以下任一情况返回 `false`：

- 本节点所有时间轮的登记总数达到 `maxEntriesPerNode`；
- 该时间轮的待投递数达到 `maxPendingPerWheel`。使用最近一次 `stat` 的结果，加上此后本节点登记的数量。

读取 `stat` 失败时沿用上一次的值。从存储加载的消息不受上限约束，超出时告警。

**始终成立**：

1. 边界只会推进，不会后退；先推进，再扫描；
2. `onDue` 的调用时间不早于 `nextAttemptAt`；
3. 定时线程不访问存储，不等待锁以外的任何资源；持锁期间不调用外部代码；
4. 内存中只保存 `messageId` 和 `nextAttemptAt`。

---

## 7. 验收

**最可能出错的情况**：

- 先扫描再推进边界，扫描完成后、推进之前提交的消息既没有被扫描到，也没有登记；
- 覆盖登记后，旧的定时任务仍然触发；
- 移除登记时删掉了刚刚覆盖的新登记；
- 在定时线程中调用 `HashedWheelTimer.stop()`，它会抛出异常；
- 停止后仍有加载任务把消息登记到已停止的时间轮；
- 系统时钟向前调整后，长延时的消息按旧的剩余时间等待。

运行 `./scripts/verify.sh 06`：

| 编号 | 验收项 | 判定方式 |
|---|---|---|
| 1 | 通过 `MinimalPathContract` | 用 `TimeWheelManager` 和手动推进的定时器替换时间轮环节 |
| 2 | 使用真实的定时器时，99% 的触发误差不超过 200 毫秒，且没有提前触发 | 1 万条，延时 0 ~ 10 秒 |
| 3 | 加载与提交并发时不遗漏 | 4 个线程持续提交边界附近的消息，同时反复推进边界，重复 1,000 次，核对全部消息都已触发或在表中 |
| 4 | 覆盖、移除与触发并发时，每条消息最多触发一次，移除后不再触发 | 并发测试，重复 1,000 次 |
| 5 | 长延时多次重新登记后准时触发；时钟调整 ±5 分钟后，在下一次重新计算时修正 | 手动推进 30 天 |
| 6 | 接管不等待加载完成 | 存储扫描被阻塞时，`onAcquired` 仍在 100 毫秒内返回，新提交的消息可以触发 |
| 7 | 加载失败后重试，恢复后全部触发，`LOAD_HORIZON_SECONDS` 在失败期间不增加 | 使存储在指定次数内抛出异常 |
| 8 | 对账能补上遗漏的消息，不重复计入正在处理的消息 | 直接从表中删除登记，以及让 `onDue` 返回 `false` |
| 9 | 两项容量上限都生效，加载不受限制 | 用较小的上限测试 |
| 10 | 停止后没有触发，没有残留的线程；重复停止没有影响 | 检查线程名 |
| 11 | 200 万条登记的内存占用 | 测量并写入报告；门槛见[里程碑规格 §5](README.md#5-性能门槛) |

---

## 8. 边界

**不做**：取得投递权、调用 Sink 和重试（09）；决定谁是 Leader（07）；向 Follower 同步索引；自行实现时间轮算法。

**允许修改的路径**：

```text
delaymesh-timewheel/**
```

**需要停止并由维护者决定的情况**：触发精度达不到要求，需要更换定时器；需要在内存中保存 `messageId` 和到期时间以外的内容。

---

## 9. 附加约束

- 线程名以 `dm-tw-` 开头，便于在线程转储中识别；所有线程可以正常退出。
- 所有时间判断使用传入的 `Clock`，测试不使用 `sleep`；第 2 项除外。
- Netty 的类型不出现在公开接口中。

---

## 10. 交付物

- [ ] `TimeWheelManager`、`NettyTimerBackend` 和测试使用的手动定时器；
- [ ] 加载、对账、容量计数和相应的埋点；
- [ ] 单元测试、并发测试和最小链路测试；
- [ ] 模块的 `AGENTS.md`；
- [ ] `CHANGELOG.md` 中的变更说明。

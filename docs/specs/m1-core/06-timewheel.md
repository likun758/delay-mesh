# 迭代 06：时间轮

> **里程碑**：M1 · **依赖**：02 · **执行方式**：`loop` · **最后更新**：2026-12-27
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
| 加载、对账等周期任务也由 `TimerBackend` 启动，到时间后提交给线程池 | 只有一个时间来源，测试推进定时器就能控制全部行为 |

---

## 3. 依赖

允许新增 `io.netty:netty-common`（提供 `HashedWheelTimer`）和 `org.slf4j:slf4j-api`，版本由 Spring Boot 管理；测试可以使用 `delaymesh-test-support`。

使用 `StoragePlugin` 的 `takeOver`、`scanPending`、`stat`、`recount`，以及 `DueMessageHandler` 和 `DelayMeshMetrics`。测试使用内存存储，不需要 Redis。

产出 `TimeWheelManager`，它同时实现 `TimeWheelRegistry` 和 `LeadershipListener`，由 08 组装。

---

## 4. 功能与流程

### 4.1 接管

`onAcquired` 依次执行：

1. 调用 `StoragePlugin.takeOver`。失败时抛出异常，不创建时间轮；
2. 确定加载边界为下一个小时结束，创建时间轮并加入注册表，此后 `find` 能找到它；
3. 启动定时器，把第一次后台任务提交给线程池，然后返回。它从过去 7 天开始加载，再执行 `stat` 和 `recount`；加载失败时也执行后两步。

加载不在 `onAcquired` 中等待完成，因此接管的耗时与消息数量无关。加载从最早的消息开始，已到期的先触发。

同一任期的重复通知直接忽略；任期更大时，先停止旧的时间轮再重新接管；任期更小时，`takeOver` 抛出 `StaleEpochException`，已有的时间轮不受影响。

### 4.2 登记与触发

- `add`：到期时间不早于边界，或时间轮已经停止时返回 `false`；已到期的立即触发；其余交给定时器，单次最长 1 小时。三种情况都先使同一条消息原来的登记失效。
- 定时任务执行时，先确认登记仍然有效，再用系统时间检查是否到期：未到期则重新登记；到期则从表中移除并调用 `onDue`。
- 每次登记最多触发一次。`onDue` 返回 `false` 说明 `delivery` 已经持有该消息，不需要处理；抛出异常时记录日志，不影响其他消息，由对账补上。
- "立即触发"在 `add` 的调用线程中执行，因此调用 `add` 时不能持有锁。

### 4.3 每小时加载

每个时间轮在整点后的固定偏移执行，使各时间轮错开。偏移为 `Math.floorMod(twId.hashCode(), 600)` 秒，实际执行最多晚 1 分钟：

1. 先把边界推进到下一个小时结束。这一步在定时线程中执行，因为线程池可能正被缓慢的存储占用；
2. 再从**已加载完成的边界**扫描到新的边界，逐小时进行，已到期和更早的先加载；
3. 失败时告警，并每隔 5 秒重试，从中断的小时重新扫描。等待重试时不占用线程。

- 接管后的第一次加载使用同样的过程，起点是 7 天前。它未完成时，仍然按时推进边界。
- 时钟向前跳过多个小时后，一次补上全部；向后调整时，边界不后退。
- 每条消息登记或触发之前，都检查时间轮是否已经停止：一次扫描可能有数十万条，停止后不能继续。
- **加载不覆盖已有的登记**：表中已有这条消息时跳过。已有的登记来自更晚的写入，例如刚刚安排的重试。

`add` 只比较边界，不关心加载是否完成。`LOAD_HORIZON_SECONDS` 是已加载完成的边界与当前时间的差，单位为秒，最小为 0；第一次加载完成之前为 0。第一次加载完成时，用从接管开始的耗时调用一次 `takeoverLoaded`。

### 4.4 对账

| 间隔 | 范围 | 处理 |
|---|---|---|
| 1 分钟 | 到期 10 秒以上、2 小时以内 | 对每条移除登记并调用 `onDue`，返回 `true` 的计入 `reconcileRecovered`，数量为 0 时不记录 |
| 1 小时 | 过去 7 天 | 同上 |
| 接管后和每天 | 全部时间桶 | 调用 `recount` 校正待投递数 |

- 间隔从接管开始计算，不对齐整点或零点。
- 表中的登记晚于扫描到的到期时间时跳过：这条消息刚刚安排了重试。**比较和移除是一个原子操作**，只移除比较过的那一次登记，否则会删掉两步之间刚刚安排的重试。
- 上一次对账没有结束时，跳过本次。
- 失败时记录日志，等待下一次。接管后的 `recount` 失败时，在下一次每分钟的对账中重试。

### 4.5 停止

`onLost`、`fence` 和关闭使用同一个过程：停止定时器，从注册表移除，清空登记。必须先停止再移除：否则同时到来的另一个停止请求找不到它而直接返回，它却仍在触发消息。返回后 `find` 找不到它，`add` 返回 `false`，不再开始新的触发；停止之前已经开始的一次触发可能仍在调用 `onDue`，这没有影响，取得投递权时会检查 `epoch`。正在进行的加载不再登记消息。

- `onLost` 和 `fence` 只停止任期不大于（`fence` 为等于）参数的时间轮。
- 停止后注销它的全部指标。
- 可能在定时线程中调用，例如 `onDue` 的实现收到了 `StaleEpochException`；`HashedWheelTimer.stop()` 不允许这样做，此时换一个线程停止定时器。
- `close` 停止全部时间轮和线程池，5 秒内返回，即使存储没有响应、后台任务无法结束；之后 `onAcquired` 抛出 `IllegalStateException`。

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

/** 包内可见。create 使用 4 个线程的线程池和 NettyTimerBackend，验收使用自己的线程池和手动推进的定时器。 */
final class DefaultTimeWheelManager implements TimeWheelManager {
    DefaultTimeWheelManager(
            StoragePlugin storage,
            DueMessageHandler handler,
            DelayMeshMetrics metrics,
            Clock clock,
            TimeWheelConfig config,
            ExecutorService workers,             // 由 close 关闭
            Supplier<TimerBackend> timers) {}    // 每次接管取得一个新的
}

/** 包内可见。所有方法线程安全；stop 可以重复调用，之后的 schedule 没有作用。 */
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
| 公共线程池 | 4 个线程；每个时间轮同时最多提交一个任务，它依次执行该时间轮的加载、对账和统计，因此队列长度不超过时间轮的数量 |
| 容量计数的更新间隔 | 1 秒 |

**容量**：`hasCapacity()` 在以下任一情况返回 `false`：

- 本节点所有时间轮的登记总数达到 `maxEntriesPerNode`；
- 该时间轮的待投递数达到 `maxPendingPerWheel`。使用最近一次 `stat` 的结果，加上开始执行它之后调用 `add` 的次数，包括到期时间在边界之后的。

读取 `stat` 失败时沿用上一次的值，从未成功时视为 0。上限只由 `hasCapacity()` 报告：`add` 和加载都不检查，因此重试和已经写入的消息总能登记。加载后超出节点上限时告警。`PENDING_MESSAGES` 是最近一次 `stat` 的结果。

**始终成立**：

1. 边界只会推进，不会后退；先推进，再扫描；
2. `onDue` 的调用时间不早于 `nextAttemptAt`；
3. 定时线程和 `add` 不访问存储；持锁期间不调用外部代码；
4. 内存中只保存 `messageId` 和 `nextAttemptAt`。

---

## 7. 验收

**最可能出错的情况**：

- 先扫描再推进边界，扫描完成后、推进之前提交的消息既没有被扫描到，也没有登记；
- 覆盖登记后，旧的定时任务仍然触发；
- 触发或对账移除登记时，删掉了刚刚覆盖的新登记；
- 加载扫描到的旧时间覆盖了刚刚安排的重试；
- 在定时线程中调用 `HashedWheelTimer.stop()`，它会抛出异常；
- 停止后仍有加载任务把消息登记到已停止的时间轮；
- 系统时钟向前调整后，长延时的消息按旧的剩余时间等待。

运行 `./scripts/verify.sh 06`：

| 编号 | 验收项 | 判定方式 |
|---|---|---|
| 1 | 通过 `MinimalPathContract` | 用 `DefaultTimeWheelManager` 和手动推进的定时器替换时间轮环节 |
| 2 | 使用真实的定时器时，99% 的触发误差不超过 200 毫秒，且没有提前触发 | 1 万条，延时 0 ~ 10 秒 |
| 3 | 加载与提交并发时不遗漏 | 4 个线程持续提交边界附近的消息，同时推进边界，重复 1,000 次；推进到全部到期后，核对每条都已触发，且没有依靠对账 |
| 4 | 覆盖、移除与触发或对账并发时，每次登记最多触发一次，移除后不再触发，新的登记不丢失 | 并发测试，重复 1,000 次；另外使用取消总是太晚的定时器 |
| 5 | 长延时多次重新登记后准时触发；时钟调整 ±5 分钟后，在下一次重新计算时修正 | 手动推进 30 天 |
| 6 | 接管不等待加载完成 | 存储扫描被阻塞时，`onAcquired` 仍在 100 毫秒内返回，新提交的消息可以触发 |
| 7 | 加载失败后重试，恢复后全部触发，`LOAD_HORIZON_SECONDS` 在失败期间不增加 | 使存储在指定次数内抛出异常 |
| 8 | 对账能补上遗漏的消息，不重复计入正在处理的消息 | 直接从表中删除登记，以及让 `onDue` 返回 `false` |
| 9 | 两项容量上限都生效，加载不受限制 | 用较小的上限测试 |
| 10 | 停止后没有触发，没有残留的线程；重复停止没有影响 | 检查线程名；在扫描过程中停止；存储没有响应时关闭 |
| 11 | 200 万条登记占用的堆内存不超过 1 GB | 登记前后各执行一次 GC，比较已用的堆内存 |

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

- 定时线程名以 `dm-tw-timer` 开头，线程池的线程名以 `dm-tw-worker` 开头，便于在线程转储中识别；所有线程可以正常退出。
- 所有时间判断使用传入的 `Clock`；测试使用真实的线程或定时器时才等待。
- Netty 的类型不出现在公开接口中。

---

## 10. 交付物

- [ ] `DefaultTimeWheelManager`、`NettyTimerBackend` 和测试使用的手动定时器；
- [ ] 加载、对账、容量计数和相应的埋点；
- [ ] 单元测试、并发测试和最小链路测试；
- [ ] 模块的 `AGENTS.md`；
- [ ] `CHANGELOG.md` 中的变更说明。

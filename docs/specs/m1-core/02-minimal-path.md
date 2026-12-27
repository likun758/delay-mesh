# 迭代 02：最小链路

> **里程碑**：M1 · **依赖**：01 · **执行方式**：`loop` · **最后更新**：2026-12-27
>
> 契约见[迭代 01](01-domain-model.md)，分工见[开发流程 §2](../../init/04-ai-development-guide.md#2-迭代计划)。

## 目录

- [1. 目标](#1-目标)
- [2. 设计说明](#2-设计说明)
- [3. 依赖](#3-依赖)
- [4. 功能与流程](#4-功能与流程)
- [5. 接口](#5-接口)
- [6. 数据与规则](#6-数据与规则)
- [7. 验收](#7-验收)
- [8. 边界](#8-边界)
- [9. 附加约束](#9-附加约束)
- [10. 交付物](#10-交付物)

---

## 1. 目标

用内存存储、最简单的时间轮和最简单的投递，打通"提交 → 到期 → 投递 → 写回结果"，证明 01 的契约能够组合在一起。

产出一个抽象测试 `MinimalPathContract`。04、06、09 在自己模块的测试中继承它，只把一个环节换成真实实现，由此验证每个真实实现都能接入完整的链路。

对应 FR-4。

---

## 2. 设计说明

| 选择 | 理由 |
|---|---|
| 链路写成抽象测试，而不是一个可运行的程序 | 可运行的程序会成为第二套组装代码，与 08 的真实组装重复 |
| 通过三个可覆盖的方法替换环节 | 各模块互不依赖，只有测试代码能同时看到它们 |
| 时间由测试推进 | 30 天的延时也能在毫秒内测完，结果不受机器快慢影响 |
| 不检验并发、故障和性能 | 它们属于各模块自己的测试；这里只回答"能不能接起来" |
| 扩展 01 的 `RecordingSink`，使它把投递写入文件 | 08 之后的验收使用独立进程，测试代码无法直接读取另一个进程的内存 |

---

## 3. 依赖

使用 01 的全部契约和 `InMemoryStoragePlugin`、`MutableClock`、`RecordingSink`、`FixedClusterView`。

产出：

| 产出 | 使用者 |
|---|---|
| `MinimalPathContract` 及三个替换点 | 04、06、09 |
| `SimpleTimeWheels`、`SimpleDelivery` | 06、08、09 的测试 |
| `RecordingSink` 的文件输出 | 08 ~ 11 的验收，M1、M2 的里程碑验收 |

---

## 4. 功能与流程

每个用例按以下顺序执行：

1. 用同一个 `PluginContext` 初始化存储和 `sink`，保存一个时间轮的元数据；创建时间轮和投递两个环节，以任期 1、原因 `FAILOVER` 先后通知时间轮和投递的 `LeadershipListener`；
2. 按契约规定的顺序提交：`create` 成功后再调用 `TimeWheel.add`；
3. 用 `advance` 推进时间，并等待两个环节的后台工作完成；
4. 检查 `RecordingSink` 收到的请求和存储中的状态；
5. 依次关闭投递、时间轮和存储，用例失败时也要关闭。

第 1 步和第 5 步在 `@BeforeEach` 和 `@AfterEach` 中执行，因此对子类增加的用例同样有效。

时间轮需要 `DueMessageHandler`，投递又需要 `TimeWheelRegistry`，两者互相引用。测试先创建一个转发对象交给时间轮，投递创建后再设置目标。08 的组装采用相同的做法。

`SimpleTimeWheels` 按到期时间保存消息，规则与 06 相同，但不使用后台线程：

- `onAcquired` 调用 `takeOver`，把加载边界设为下一个小时结束，从过去 7 天开始加载到边界为止；任期更大时先停止旧的时间轮，同一任期的重复通知直接忽略；
- `add` 对到期时间在边界之后的消息返回 `false`，停止后也返回 `false`；`hasCapacity` 总是返回 `true`；
- `runUntilIdle` 先推进边界并加载新增的部分，再对已到期的消息调用 `onDue`；
- `onLost` 和 `fence` 从注册表移除时间轮，不再触发。

`SimpleDelivery` 把到期通知放入队列，已在队列中的消息返回 `false`。它也不使用后台线程，投递在调用 `runUntilIdle` 的线程中执行。`runUntilIdle` 对每条消息依次执行：

1. 从 `TimeWheelRegistry` 取得时间轮，用它的任期和 60 秒的租约调用 `claim`，返回空则结束；
2. 用 `SinkRegistry` 投递，再调用 `complete`。可重试的失败在 30 秒后重试，最多 5 次，用完后改为 `failed`；
3. `complete` 返回 `true` 并且需要重试时，才调用 `TimeWheel.add`；返回 `false` 时忽略本次结果。

注册表中没有该时间轮时，直接结束。`onLost` 清除该时间轮在队列中的消息。

失败的分类与 [09 §4.2](09-delivery.md#42-结果处理) 相同。`claim` 时任期过期则调用 `fence` 并结束；其他存储异常直接抛出，使测试失败。它不恢复中断的投递，这由 09 实现。

**两个类都必须线程安全。** 06 在后台线程中加载并调用 `onDue`，09 在虚拟线程中调用 `find`、`add` 和 `fence`，它们分别与这里的另一个环节组合。调用 `onDue`、存储或 Sink 时不能持有锁。

---

## 5. 接口

包 `com.delaymesh.testsupport`：

```java
public abstract class MinimalPathContract {
    protected final MutableClock clock = new MutableClock(initialTime());
    protected final RecordingSink sink = new RecordingSink();

    /** 测试开始的时间；使用真实 Redis 时应接近当前时间，否则 key 会立即过期。在构造时调用，不能依赖子类的字段。 */
    protected Instant initialTime() { return Instant.now(); }

    // 以下方法各自替换一个环节，默认使用内存实现

    /** 创建一个尚未初始化的插件，每个用例调用一次，由契约测试负责 init 和 close。 */
    protected StoragePlugin createStorage() { return new InMemoryStoragePlugin(); }

    /** 存储插件需要的其他配置，如 Redis 地址。 */
    protected Map<String, String> config() { return Map.of(); }

    protected TimeWheelStage createTimeWheels(StoragePlugin storage, DueMessageHandler handler, Clock clock) {
        return new SimpleTimeWheels(storage, handler, clock);
    }

    protected DeliveryStage createDelivery(
            StoragePlugin storage, SinkRegistry sinks, TimeWheelRegistry timeWheels, Clock clock) {
        return new SimpleDelivery(storage, sinks, timeWheels, clock);
    }

    /** 推进时间，并在途中的每个到期时间停下来，运行两个环节。 */
    protected final void advance(Duration duration) { /* 见下文 */ }
}

public interface TimeWheelStage extends AutoCloseable {
    TimeWheelRegistry registry();
    LeadershipListener listener();
    void runUntilIdle();                   // 触发当前时间已到期的消息
    @Override void close();
}

public interface DeliveryStage extends AutoCloseable {
    DueMessageHandler handler();
    LeadershipListener listener();
    void runUntilIdle();                   // 完成已收到的投递
    @Override void close();
}

/** 只用于测试。 */
public final class SimpleTimeWheels implements TimeWheelStage {
    public SimpleTimeWheels(StoragePlugin storage, DueMessageHandler handler, Clock clock) { /* ... */ }
}

/** 只用于测试。 */
public final class SimpleDelivery implements DeliveryStage {
    public SimpleDelivery(
            StoragePlugin storage, SinkRegistry sinks, TimeWheelRegistry timeWheels, Clock clock) { /* ... */ }
}
```

**`advance` 的过程**：

1. 依次运行时间轮和投递的 `runUntilIdle`；
2. 用 `scanPending` 找出晚于当前时间、不晚于终点的最早的 `next_attempt_at`，把时钟设到该时刻；没有时设到终点；
3. 再次运行两个环节。没有到达终点时回到第 2 步。

只考虑晚于当前时间的消息，因此某个环节没有处理已到期的消息时，`advance` 也会结束，由用例的断言报告错误。

**用例不能假定具体的实现**：重试间隔由投递环节决定，09 的间隔逐次加倍并带有随机偏移，因此用例推进足够长的时间（5 次重试至少需要 20 分钟），只检查次数和最终状态。

**`createStorage` 和 `config` 的用法与 `StoragePluginContract` 相同**，每次执行用例都使用新的随机 `clusterName`，避免与以前留在 Redis 中的数据冲突。

**`SinkRegistry` 由契约测试提供**，只支持 `test`，并使用字段 `sink` 投递。它只需要识别各用例自己使用的 `sink_config`，不为此引入 JSON 库。

`RecordingSink` 及其配置由[迭代 01 §5.6](01-domain-model.md#56-测试支持) 定义，本迭代不改变它的接口。

---

## 6. 数据与规则

**投递记录文件**：设置了系统属性 `delaymesh.test.sink.file` 时，每次投递在返回结果之前向该文件追加一行 JSON，编码为 UTF-8：

| 字段 | 类型 | 内容 |
|---|---|---|
| `message_id` | 字符串 | |
| `attempt` | 数字 | 第几次投递 |
| `destination` | 字符串 | 配置中的 `destination`，特殊字符必须转义 |
| `deliver_at` | 数字 | Unix 毫秒 |
| `started_at` | 数字 | 调用 `deliver` 的时间，Unix 毫秒。使用 `init` 传入的时钟，没有调用 `init` 时使用系统时钟 |
| `node_id` | 字符串或 `null` | 系统属性 `delaymesh.test.node`，没有设置时为 `null` |
| `result` | 字符串 | `success`、`retryable_failure` 或 `permanent_failure` |

- 每次投递时读取系统属性。文件不存在时创建，已存在时追加；不创建目录。
- 一行（包括换行符）只调用一次写入，因此多个线程和多个进程可以写同一个文件。
- 写入失败时抛出 `UncheckedIOException`，不能忽略，否则验收会把它当作没有投递。
- 不写入 payload。

**注册**：

`RecordingSink` 通过 `META-INF/services/com.delaymesh.spi.Sink` 注册。验收脚本把 `delaymesh-test-support` 加入 classpath 后，服务端即可使用它；发布包中没有这个模块。

---

## 7. 验收

**最可能出错的情况**：

- 重试时先 `add` 再 `complete`，时间轮中的登记指向尚未写入的时间；
- 用例只检查 `RecordingSink`，没有检查存储中的状态，写回失败时仍然通过；
- 推进时间时一次跳到终点，掩盖中间的重试顺序。

运行 `./scripts/verify.sh 02`：

| 编号 | 验收项 | 判定方式 |
|---|---|---|
| 1 | 默认的内存实现通过全部场景 | 运行继承 `MinimalPathContract` 的测试 |
| 2 | 用例能发现错误 | 分别接入故意写错的实现，每种至少有一个用例失败。至少包括三种：到期不触发、不取得投递权就投递、忽略写回失败（`complete` 没有写入结果并返回 `false`，仍当作成功） |
| 3 | 不依赖真实时间，`advance` 在每个到期时间停下来 | 全部用例在 10 秒内完成 |
| 4 | 写入文件的投递记录格式正确 | 两个进程同时各写 1,000 行，每行都能解析，字段与 §6 一致；用 `ServiceLoader` 能找到 `RecordingSink` |
| 5 | 发布的模块不依赖 `test-support` | 检查 Maven 依赖，只允许 `test` 范围 |

`MinimalPathContract` 必须覆盖以下场景，每个场景至少一个用例。"到期前没有投递"的检查方法是：先推进到到期时间的前 1 毫秒，确认没有投递，再推进 1 毫秒。

| 场景 | 预期 |
|---|---|
| 提交后到期 | 投递一次，状态为 `delivered`；到期前没有投递 |
| 到期前取消 | 没有投递，状态为 `cancelled` |
| 前两次可重试失败 | 投递三次，`attempt` 依次为 1、2、3，最终 `delivered`，`retry_count` 为 2 |
| 不可重试失败 | 投递一次，状态为 `failed`，`last_error` 不为空 |
| 重试次数用完 | 首次投递加 5 次重试后变为 `failed` |
| 到期时间在加载边界之后，如 3 小时后 | 提交时 `add` 返回 `false`，到期前没有投递，推进到到期时间后投递一次 |
| 同一条消息重复触发，包括投递完成之后 | 通过 `DeliveryStage.handler()` 再次触发，只投递一次。触发的时间不早于到期时间，也不检查 `onDue` 的返回值，因为它们取决于具体的实现 |
| 时间轮停止后再以更大的任期接管 | 依次调用两个监听方的 `onLost` 来停止，停止期间到期的消息不投递；接管后、运行任何环节之前，存储中的任期已更新；随后投递 |

---

## 8. 边界

**不做**：HTTP、gRPC、ETCD；多节点；并发和性能测试；生产可用的时间轮和重试策略。

**允许修改的路径**：

```text
delaymesh-test-support/**
```

**需要停止并由维护者决定的情况**：01 的契约无法组合成完整的链路，需要修改 `spi` 或 `common`。

---

## 9. 附加约束

- `SimpleTimeWheels` 和 `SimpleDelivery` 的 Javadoc 注明只用于测试。
- 三个替换点的参数只使用 01 的契约和 JDK 类型，不出现具体模块的类。

---

## 10. 交付物

- [ ] `MinimalPathContract`、`TimeWheelStage`、`DeliveryStage`；
- [ ] `SimpleTimeWheels`、`SimpleDelivery`；
- [ ] `RecordingSink` 的文件输出和 `ServiceLoader` 注册；
- [ ] 内存实现的测试，以及三种错误实现的反向测试；
- [ ] `CHANGELOG.md` 中的变更说明。

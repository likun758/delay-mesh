# 迭代 02：最小链路

> **里程碑**：M1 · **依赖**：01 · **执行方式**：`loop` · **最后更新**：2026-12-26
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
| 扩展 01 的 `RecordingSink`，使它能通过配置控制结果，并把投递写入文件 | 08 之后的验收使用独立进程，测试代码无法直接读取另一个进程的内存 |

---

## 3. 依赖

使用 01 的全部契约和 `InMemoryStoragePlugin`、`MutableClock`、`RecordingSink`、`FixedClusterView`。

产出：

| 产出 | 使用者 |
|---|---|
| `MinimalPathContract` 及三个替换点 | 04、06、09 |
| `SimpleTimeWheels`、`SimpleDelivery` | 06、08、09 的测试 |
| `RecordingSink` 的配置和文件输出 | 08 ~ 11 的验收，M1、M2 的里程碑验收 |

---

## 4. 功能与流程

每个用例按以下顺序执行：

1. 创建存储、时间轮和投递三个环节，保存一个时间轮的元数据，并以任期 1 通知两个 `LeadershipListener`；
2. 按契约规定的顺序提交：`create` 成功后再调用 `TimeWheel.add`；
3. 用 `advance` 推进时间，并等待两个环节的后台工作完成；
4. 检查 `RecordingSink` 收到的请求和存储中的状态。

时间轮需要 `DueMessageHandler`，投递又需要 `TimeWheelRegistry`，两者互相引用。测试先创建一个转发对象交给时间轮，投递创建后再设置目标。08 的组装采用相同的做法。

`SimpleTimeWheels` 按到期时间保存消息，只在 `runUntilIdle` 中触发。`SimpleDelivery` 把到期通知放入队列，在 `runUntilIdle` 中依次执行 `claim`、`deliver` 和 `complete`；失败时固定 30 秒后重试，最多 5 次。两者都不使用后台线程。

---

## 5. 接口

包 `com.delaymesh.testsupport`：

```java
public abstract class MinimalPathContract {
    protected final MutableClock clock = new MutableClock(initialTime());
    protected final RecordingSink sink = new RecordingSink();

    /** 测试开始的时间；使用真实 Redis 时应接近当前时间，否则 key 会立即过期。 */
    protected Instant initialTime() { return Instant.now(); }

    // 以下三个方法各自替换一个环节，默认使用内存实现
    protected StoragePlugin createStorage(PluginContext context) { return new InMemoryStoragePlugin(); }

    protected TimeWheelStage createTimeWheels(StoragePlugin storage, DueMessageHandler handler, Clock clock) {
        return new SimpleTimeWheels(storage, handler, clock);
    }

    protected DeliveryStage createDelivery(
            StoragePlugin storage, SinkRegistry sinks, TimeWheelRegistry timeWheels, Clock clock) {
        return new SimpleDelivery(storage, sinks, timeWheels, clock);
    }

    /** 推进时间，直到两个环节都没有未完成的工作。 */
    protected final void advance(Duration duration) { /* 每次最多推进到下一个到期时间 */ }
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
```

`RecordingSink` 的 `sink_type` 为 `test`，配置为：

```java
public record RecordingSinkConfig(
        String destination,                // 必填，用于下游隔离
        Integer failTimes,                 // 前几次投递返回可重试失败，默认 0
        Boolean permanentFailure,          // 为 true 时返回不可重试失败
        Integer responseMillis)            // 返回结果前等待的时间，默认 0
        implements SinkConfig {}
```

---

## 6. 数据与规则

- 投递是否失败只由 `attempt` 和配置决定（`attempt <= failTimes` 时失败），不使用计数器，因此进程重启后行为不变。
- 设置了系统属性 `delaymesh.test.sink.file` 时，每次投递在返回结果之前向该文件追加一行 JSON：`message_id`、`attempt`、`destination`、`deliver_at`、`started_at`、`node_id`（取自系统属性 `delaymesh.test.node`）和 `result`。一行一次写入，多个进程可以写同一个文件。
- `RecordingSink` 通过 `META-INF/services/com.delaymesh.spi.Sink` 注册。验收脚本把 `delaymesh-test-support` 加入 classpath 后，服务端即可使用它；发布包中没有这个模块。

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
| 2 | 用例能发现错误 | 分别接入三种故意写错的实现：到期不触发、不取得投递权就投递、忽略写回失败。每种至少有一个用例失败 |
| 3 | 不依赖真实时间 | 全部用例在 10 秒内完成 |
| 4 | 写入文件的投递记录格式正确 | 两个进程同时写 1,000 行，每行都能解析 |
| 5 | 发布的模块不依赖 `test-support` | 检查 Maven 依赖 |

`MinimalPathContract` 必须覆盖：

| 场景 | 预期 |
|---|---|
| 提交后到期 | 投递一次，状态为 `delivered`；到期前没有投递 |
| 到期前取消 | 没有投递，状态为 `cancelled` |
| 前两次可重试失败 | 投递三次，`attempt` 依次为 1、2、3，最终 `delivered`，`retry_count` 为 2 |
| 不可重试失败 | 投递一次，状态为 `failed`，`last_error` 不为空 |
| 重试次数用完 | 首次投递加 5 次重试后变为 `failed` |
| 到期时间在加载边界之后 | 提交时没有登记，推进到边界之内后加载并按时投递 |
| 同一条消息重复触发 | 只投递一次 |
| 时间轮停止后再以更大的任期接管 | 未完成的消息继续投递 |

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
- [ ] `RecordingSink` 的配置、文件输出和 `ServiceLoader` 注册；
- [ ] 内存实现的测试，以及三种错误实现的反向测试；
- [ ] `CHANGELOG.md` 中的变更说明。

# 迭代 01：领域模型与模块契约

> **里程碑**：M1 · **依赖**：M0 工程基线 · **执行方式**：`loop` · **最后更新**：2026-12-26
>
> 本文是迭代 01 的规格，也是后续所有迭代的共同依据。系统级的设计见[技术方案](../../init/03-technical-design.md)，本文只给出它没有展开的接口、字段和规则。

## 目录

- [1. 目标](#1-目标)
- [2. 设计说明](#2-设计说明)
- [3. 依赖](#3-依赖)
- [4. 功能与流程](#4-功能与流程)
  - [4.1 状态转换](#41-状态转换)
  - [4.2 各模块怎样配合](#42-各模块怎样配合)
  - [4.3 异常情况](#43-异常情况)
- [5. 接口](#5-接口)
  - [5.1 公共类型](#51-公共类型)
  - [5.2 Sink 插件](#52-sink-插件)
  - [5.3 存储插件](#53-存储插件)
  - [5.4 模块间接口](#54-模块间接口)
  - [5.5 埋点](#55-埋点)
  - [5.6 测试支持](#56-测试支持)
- [6. 数据与规则](#6-数据与规则)
  - [6.1 字段](#61-字段)
  - [6.2 必须始终成立的规则](#62-必须始终成立的规则)
  - [6.3 保留时间](#63-保留时间)
- [7. 验收](#7-验收)
- [8. 边界](#8-边界)
- [9. 附加约束](#9-附加约束)
- [10. 交付物](#10-交付物)

---

## 1. 目标

定义所有模块共用的消息模型、状态和接口，使后续迭代可以分别实现，并能直接组装在一起。

完成后：

- 后续模块直接引用这里的类型，不再定义含义相同的对象；
- 存储、Sink 和其他模块都可以用内存实现或测试实现替换，单独开发和测试；
- 存储契约有一套可复用的测试，任何存储插件通过它，就具备相同的行为。

本迭代**不实现业务功能**，对应的需求是 [FR-4 消息状态](../../init/02-requirements.md#34-消息状态fr-4)，并为 FR-5.7（Sink 插件）和 FR-6.3（存储插件）提供接口。

---

## 2. 设计说明

![消息模型](images/01-message-model.svg)

| 选择 | 理由 |
|---|---|
| 消息分为内容和状态，没有一个包含全部字段的 `Message` 类 | 查询和对账只需要状态。分开后，payload 和 Sink 配置不会随对象传到不需要它们的地方，也就不会误入日志或响应 |
| 存储接口按业务动作定义，不提供通用的"改状态"方法 | 每个动作的前置条件和要同时更新的索引都不同。通用方法会把这些规则留给调用方，难以保证原子性 |
| 插件接口放在 `spi`，内部接口放在 `common` | `spi` 发布后要保持兼容，只公开插件开发者需要的内容 |
| Sink 类型用字符串，配置类型由插件定义 | 使用枚举或 proto `oneof` 时，每增加一种 Sink 都要修改核心代码，不满足 FR-5.7 |
| 领域模型与 HTTP、gRPC 的消息分开 | 三者的兼容要求不同。转换分别在 `api` 和 `rpc` 中完成，本迭代不定义 proto |
| 模型使用不可变的 `record` | 多个线程同时读取时不需要加锁 |

---

## 3. 依赖

本迭代只依赖 M0 建立的模块骨架和构建配置。它产出的契约由以下迭代实现和使用：

![模块契约](images/01-module-contracts.svg)

| 契约 | 模块 | 实现 | 使用 |
|---|---|---|---|
| `StoragePlugin` | `spi` | 04；此前使用内存存储 | 02、06 ~ 11、14 |
| `Sink` | `spi` | 12；此前使用测试 Sink | 08、09（通过 `SinkRegistry`） |
| `SinkRegistry` | `common` | 08，在 `server` 中 | 08、09 |
| `MessageService` | `common` | 08，在 `router` 中 | 08（`api`）、14 |
| `Router` | `common` | 08 | 08、14 |
| `TimeWheel`、`TimeWheelRegistry` | `common` | 06；此前使用 02 的简单实现 | 02、08、09 |
| `DueMessageHandler` | `common` | 09；此前使用 02 的简单实现 | 02、06 |
| `ClusterView` | `common` | 07 | 08（`router`、`server`） |
| `LeadershipListener` | `common` | 06、09 | 07、10、11 |
| `DelayMeshMetrics` | `observability` | 13；此前使用空实现 | 所有模块 |

模块之间的依赖方向：

- `spi` 只依赖 JDK；
- `observability` 不依赖其他 DelayMesh 模块；
- `common` 只依赖 `spi`；
- `test-support` 依赖 `spi`、`common` 和 JUnit，其他模块只能在测试中引用它。

---

## 4. 功能与流程

### 4.1 状态转换

消息由 `create` 创建，之后只允许六种转换，由 `MessageStatus.canTransitionTo` 表达。每种转换只能通过对应的存储方法完成：

| 从 | 到 | 方法 | 触发 |
|---|---|---|---|
| —— | `pending` | `create` | 提交 |
| `pending` | `delivering` | `claim` | 到期并取得投递权 |
| `pending` | `cancelled` | `cancel` | 取消 |
| `delivering` | `delivered` | `complete` | 投递成功 |
| `delivering` | `failed` | `complete` | 不可重试，或重试次数用完 |
| `delivering` | `pending` | `complete`、`recover` | 安排重试；投递中断后恢复 |
| `failed` | `pending` | `redeliver` | 管理员重新投递 |

`failed` 是终态，但允许重新投递，因此 `isTerminal()` 为真不代表不能再转换。

### 4.2 各模块怎样配合

1. **提交**：`api` 调用 `MessageService.submit`。`router` 用 `SinkRegistry` 校验配置并得到 `destination`，用 `Router` 选择时间轮，再由该时间轮的 Leader 调用 `StoragePlugin.create`，最后登记到 `TimeWheel`。任期使用 `TimeWheel.epoch()`，即本节点已经接管的任期，不使用 `ClusterView` 中的值，后者可能已经属于另一个节点。
2. **到期**：`TimeWheel` 调用 `DueMessageHandler.onDue`，后者立即返回，后续工作在其他线程中进行。
3. **投递**：`delivery` 依次调用 `claim`、`PreparedSink.deliver` 和 `complete`。
4. **成为 Leader**：`cluster` 调用 `LeadershipListener.onAcquired`。先通知 `timewheel`，由它更新任期、加载索引并开始调度；再通知 `delivery`，由它恢复中断的投递。全部成功后，`cluster` 才把时间轮改为 `running`。
5. **不再是 Leader**：`cluster` 按同样的顺序调用 `onLost`。`timewheel` 停止调度，`delivery` 清空该时间轮的等待队列，已经发出的投递继续完成。

### 4.3 异常情况

| 情况 | 契约的行为 |
|---|---|
| 存储连接失败，请求确定没有执行 | 抛出 `StorageUnavailableException`，调用方可以直接重试 |
| 存储超时，结果不明 | 抛出 `StorageTimeoutException`，调用方不能假定失败 |
| 任期已过期 | 抛出 `StaleEpochException`，没有做任何修改 |
| 时间轮已永久关闭 | 同上，且 `isClosed()` 为真 |
| 调用方收到 `StaleEpochException` | 调用 `TimeWheelRegistry.fence`，立即停止该时间轮，不等待 ETCD 的通知 |
| 前置条件不满足，例如消息已取消 | **不抛异常**，用返回值表示。这是并发下的正常结果 |
| `message_id` 格式不合法 | `MessageRef.parse` 抛出 `IllegalArgumentException` |

---

## 5. 接口

### 5.1 公共类型

包 `com.delaymesh.spi`：

```java
public enum MessageStatus {
    PENDING, DELIVERING, DELIVERED, FAILED, CANCELLED;

    /** API、存储和日志中使用的名称，如 {@code pending}。 */
    public String value() { return name().toLowerCase(Locale.ROOT); }

    public boolean isTerminal() { return this == DELIVERED || this == FAILED || this == CANCELLED; }

    public boolean canTransitionTo(MessageStatus target) {
        return switch (this) {
            case PENDING -> target == DELIVERING || target == CANCELLED;
            case DELIVERING -> target == DELIVERED || target == PENDING || target == FAILED;
            case FAILED -> target == PENDING;
            case DELIVERED, CANCELLED -> false;
        };
    }
}

/** 消息的位置。只能由 {@code message_id} 得到，两者不会不一致。 */
public record MessageRef(String twId, String messageId) {
    private static final Pattern FORMAT = Pattern.compile("([1-9][0-9]{0,8})-([1-9][0-9]{0,18})");

    public MessageRef {
        Matcher m = FORMAT.matcher(messageId);
        if (!m.matches() || !m.group(1).equals(twId)) {
            throw new IllegalArgumentException("invalid message_id");
        }
        Long.parseLong(m.group(2));               // 超出 long 时抛出 NumberFormatException（IllegalArgumentException 的子类）
    }

    public static MessageRef of(String twId, long snowflake) {
        return new MessageRef(twId, twId + "-" + snowflake);
    }

    public static MessageRef parse(String messageId) {
        int i = messageId.indexOf('-');
        return new MessageRef(i < 0 ? "" : messageId.substring(0, i), messageId);
    }
}

public interface PluginContext {
    String clusterName();
    Map<String, String> config();      // 该插件的配置项；可能含密码，不能写入日志
    Clock clock();                     // 插件只能用它取得当前时间，测试时可以替换
}
```

### 5.2 Sink 插件

包 `com.delaymesh.spi`：

```java
public interface SinkConfig {}

public interface Sink<C extends SinkConfig> extends AutoCloseable {
    String type();                                          // 对应请求中的 sink_type
    Class<C> configType();                                  // sink_config 的类型
    void init(PluginContext context);
    void validate(C config) throws InvalidConfigException;  // 不访问网络
    String destination(C config);                           // 下游标识，用于隔离；不含密码和路径
    DeliveryResult deliver(DeliveryRequest request, C config);
    @Override void close();
}

public record DeliveryRequest(
        String messageId,
        int attempt,                   // 第几次投递，从 1 开始
        long deliverAt,
        byte[] payload,
        String traceParent) {          // 本次投递的链路上下文，可空

    @Override public String toString() {
        return "DeliveryRequest[messageId=" + messageId + ", attempt=" + attempt + "]";
    }
}

public record DeliveryResult(Type type, String errorCode, String errorSummary) {
    public enum Type { SUCCESS, RETRYABLE_FAILURE, PERMANENT_FAILURE }

    public static final int MAX_SUMMARY_LENGTH = 256;

    public DeliveryResult {
        if ((type == Type.SUCCESS) != (errorCode == null)) {
            throw new IllegalArgumentException("errorCode is required for failures only");
        }
        if (errorSummary != null && errorSummary.length() > MAX_SUMMARY_LENGTH) {
            errorSummary = errorSummary.substring(0, MAX_SUMMARY_LENGTH);
        }
    }

    public static DeliveryResult success() { return new DeliveryResult(Type.SUCCESS, null, null); }
    public static DeliveryResult retryable(String code, String summary) {
        return new DeliveryResult(Type.RETRYABLE_FAILURE, code, summary);
    }
    public static DeliveryResult permanent(String code, String summary) {
        return new DeliveryResult(Type.PERMANENT_FAILURE, code, summary);
    }
}

public class InvalidConfigException extends Exception {
    public InvalidConfigException(String message) { super(message); }   // 说明哪个字段不合法，不包含字段的值
}

public class TargetNotAllowedException extends InvalidConfigException {  // 目标不在允许范围内
    public TargetNotAllowedException(String message) { super(message); }
}
```

`deliver` 用返回值表示下游的失败，不抛出异常。意外抛出的异常由 `delivery` 按可重试失败处理。

### 5.3 存储插件

包 `com.delaymesh.spi.storage`：

```java
public interface StoragePlugin extends AutoCloseable {
    long CLOSED_EPOCH = (1L << 53) - 1;                            // 时间轮已永久关闭（技术方案 §9.4）

    String type();
    void init(PluginContext context);

    // 提交、查询和取消
    CreateResult create(CreateCommand command, long epoch);
    Optional<MessageState> findState(MessageRef ref);
    CancelResult cancel(MessageRef ref, long epoch);

    // 幂等键
    IdempotencyRecord reserve(IdempotencyRecord record);           // 返回最终生效的记录：新登记的，或已存在的
    Optional<IdempotencyRecord> findIdempotency(String keyHash);
    boolean replace(IdempotencyRecord expected, IdempotencyRecord updated);

    // 投递
    Optional<ClaimedMessage> claim(MessageRef ref, DeliveryLease lease, long epoch);  // pending → delivering
    boolean complete(DeliveryOutcome outcome);                                        // delivering → 其他状态
    boolean recover(MessageRef ref, String attemptId, long epoch);                    // 中断的投递：delivering → pending
    RedeliverResult redeliver(MessageRef ref, long epoch);                            // failed → pending

    // 加载、接管和对账
    void takeOver(String twId, long epoch);
    long currentEpoch(String twId);                                // 没有记录时为 0
    void scanPending(String twId, TimeRange range, Consumer<ScheduleEntry> consumer);
    List<InflightEntry> findInterrupted(String twId, long now, long epochBefore, int limit);

    // 时间轮的统计和元数据
    TimeWheelStat stat(String twId);
    long recount(String twId, long epoch);
    ClusterMeta loadMeta();
    void saveTimeWheel(TimeWheelMeta meta, long nextTwId);
    void deleteTimeWheel(String twId);

    @Override void close();
}
```

各方法的行为：

| 方法 | 行为 |
|---|---|
| `create` | 消息不存在时创建，`next_attempt_at` 等于 `deliver_at`。已存在且 `idempotencyHash` 相同（都不为空）时返回 `DUPLICATE`，否则返回 `ID_CONFLICT`，都不修改原消息 |
| `findState` | 只读，不检查任期；不存在或已超过保留期时为空 |
| `cancel` | 只有 `pending` 可以取消；其他状态返回 `STATE_CONFLICT` 和当前状态 |
| `reserve` | 键不存在时登记；已存在时返回原记录，不修改 |
| `replace` | 当前记录与 `expected` 完全相同时替换并返回 `true` |
| `claim` | 只有 `pending` 可以取得；成功时 `attempt` 加一，记录 `attempt_id`、`attempt_epoch` 和 `lease_until`；否则为空 |
| `complete` | 状态为 `delivering` 且 `attempt_id` 相同时更新并返回 `true`；否则返回 `false`，包括消息或时间轮不存在时。**不检查任期** |
| `recover` | 状态为 `delivering`、`attempt_id` 相同，并且租约已过期或 `attempt_epoch` 小于 `epoch` 时，改为 `pending`，`next_attempt_at` 设为当前时间，返回 `true`；否则返回 `false` |
| `redeliver` | 只有内容仍存在的 `failed` 可以重新投递；其他状态返回 `STATE_CONFLICT` 和当前状态 |
| `takeOver` | 把任期更新为 `epoch`；与当前值相等时不做修改；小于当前值时抛出 `StaleEpochException`。传入 `CLOSED_EPOCH` 表示永久关闭该时间轮 |
| `currentEpoch` | 返回当前任期，供 Controller 核对，不用于写入前的判断 |
| `scanPending` | 返回 `next_attempt_at` 在范围内的 `pending` 消息。按小时从早到晚，同一小时内不保证顺序；扫描期间新增的消息不保证返回 |
| `findInterrupted` | 返回租约在 `now` 已过期，或 `attempt_epoch` 小于 `epochBefore` 的投递；`epochBefore` 传 0 时只按租约判断 |
| `stat` | 读取当前计数，允许有偏差 |
| `recount` | 根据索引重新统计待投递数并校正，返回新值；统计期间创建或取得的消息不能使校正后的数值出错 |
| `loadMeta` | 没有任何时间轮时，返回空列表和编号 1 |
| `saveTimeWheel` | 重复调用没有影响；已存在的 `hashTag` 不会被覆盖，下一个编号只增不减 |
| `deleteTimeWheel` | 删除元数据；不存在时忽略 |

**租约的边界**：`lease_until <= 当前时间` 即为已过期。`findInterrupted` 使用参数 `now`，`recover` 使用插件的时钟，规则相同。

**各操作更新的字段**。"当前时间"来自插件的时钟；没有列出的字段保持不变：

| 操作 | `next_attempt_at` | `retry_count` | `attempt` | `last_error` | `delivered_at` |
|---|---|---|---|---|---|
| `create` | `deliver_at` | 0 | 0 | 空 | 空 |
| `claim` | 不变 | 不变 | 加一 | 不变 | 不变 |
| `complete`：成功 | 不变 | 不变 | 不变 | 不变，保留最近一次错误 | `finishedAt` |
| `complete`：重试 | `nextAttemptAt` | 加一 | 不变 | 本次错误 | 不变 |
| `complete`：失败 | 不变 | 不变 | 不变 | 本次错误 | 不变 |
| `recover` | 当前时间 | 不变 | 不变 | 不变 | 不变 |
| `cancel` | 不变 | 不变 | 不变 | 不变 | 不变 |
| `redeliver` | 当前时间 | 0 | 不变 | 不变 | 不变 |

- `attempt_id`、`attempt_epoch` 和 `lease_until` 由 `claim` 写入，离开 `delivering` 时清空。
- `last_error` 的格式为 `<errorCode>: <errorSummary>`；没有摘要时只有错误码。

**元数据中没有的时间轮**：读方法返回空，带 `epoch` 的写方法按"已永久关闭"处理，抛出 `isClosed()` 为真的 `StaleEpochException`。时间轮删除后，迟到的写入因此不会留下无主的数据。

命令、结果和记录：

```java
public record CreateCommand(
        MessageRef ref,
        String sinkType,
        String sinkConfig,             // 已校验的 JSON
        String destination,            // Sink.destination() 的结果
        byte[] payload,
        String businessTag,            // 可空
        long createdAt,
        long deliverAt,
        String idempotencyHash,        // 幂等键的 SHA-256；没有幂等键时为空
        String traceParent) {          // 可空

    @Override public String toString() { return "CreateCommand[" + ref.messageId() + "]"; }
}

public record MessageState(
        MessageRef ref,
        MessageStatus status,
        String sinkType,
        String destination,
        String businessTag,            // 可空
        long createdAt,
        long deliverAt,
        long nextAttemptAt,
        Long deliveredAt,              // 投递成功前为空
        int retryCount,
        String lastError,              // "错误码: 摘要"，可空
        int attempt,
        String attemptId,              // 以下三项只在 delivering 时有值
        Long attemptEpoch,
        Long leaseUntil,
        String idempotencyHash,        // 可空
        String traceParent) {}         // 可空

public record CreateResult(Type type, MessageState state) {        // ID_CONFLICT 时 state 为空
    public enum Type { CREATED, DUPLICATE, ID_CONFLICT }
}

public record CancelResult(Type type, MessageState state) {        // NOT_FOUND 时 state 为空
    public enum Type { CANCELLED, STATE_CONFLICT, NOT_FOUND }
}

public record RedeliverResult(Type type, MessageState state) {     // NOT_FOUND 时 state 为空
    public enum Type { REDELIVERED, STATE_CONFLICT, NOT_FOUND }
}

public record IdempotencyRecord(String keyHash, String messageId, long deliverAt, String fingerprint) {}
```

```java
public record DeliveryLease(String attemptId, long leaseUntil) {}

public record ClaimedMessage(
        MessageState state,            // 取得投递权之后的状态
        String sinkConfig,
        byte[] payload) {

    @Override public String toString() { return "ClaimedMessage[" + state.ref().messageId() + "]"; }
}

public record DeliveryOutcome(
        MessageRef ref,
        String attemptId,
        MessageStatus target,          // DELIVERED / PENDING（重试）/ FAILED
        long startedAt,
        long finishedAt,
        Long nextAttemptAt,            // 只在重试时有值
        String errorCode,              // 成功时为空
        String errorSummary) {

    public DeliveryOutcome {
        if (!MessageStatus.DELIVERING.canTransitionTo(target)) {
            throw new IllegalArgumentException("invalid target: " + target);
        }
        if ((target == MessageStatus.PENDING) != (nextAttemptAt != null)) {
            throw new IllegalArgumentException("nextAttemptAt is required for retries only");
        }
        if ((target == MessageStatus.DELIVERED) != (errorCode == null)) {
            throw new IllegalArgumentException("errorCode is required for failures only");
        }
    }
}

public record ScheduleEntry(String messageId, long nextAttemptAt) {}

public record InflightEntry(MessageRef ref, String attemptId, long attemptEpoch, long leaseUntil) {}

public record TimeRange(long fromInclusive, long toExclusive) {}
```

```java
public record TimeWheelStat(long pending, long inflight, long latestStateExpiry) {}

public record TimeWheelMeta(String twId, String hashTag) {}

public record ClusterMeta(List<TimeWheelMeta> timeWheels, long nextTwId) {
    public ClusterMeta { timeWheels = List.copyOf(timeWheels); }
}
```

异常：

```java
public abstract class StorageException extends RuntimeException {
    protected StorageException(String message, Throwable cause) { super(message, cause); }
}

public class StorageUnavailableException extends StorageException {    // 确认没有执行
    public StorageUnavailableException(String message, Throwable cause) { super(message, cause); }
}

public class StorageTimeoutException extends StorageException {        // 结果不明，可能已经执行
    public StorageTimeoutException(String message, Throwable cause) { super(message, cause); }
}

public class StaleEpochException extends StorageException {            // 任期已过期，确认没有执行
    private final long currentEpoch;

    public StaleEpochException(String twId, long epoch, long currentEpoch) {
        super("time wheel " + twId + ": epoch " + epoch + " < " + currentEpoch, null);
        this.currentEpoch = currentEpoch;
    }

    public boolean isClosed() { return currentEpoch == StoragePlugin.CLOSED_EPOCH; }
}
```

### 5.4 模块间接口

包 `com.delaymesh.common`。时间轮：

```java
public interface TimeWheel {
    String id();
    long epoch();                          // 本节点接管时的任期，写入存储时使用
    boolean hasCapacity();                 // 未达到节点和时间轮的上限；只在创建新消息前检查
    boolean add(ScheduleEntry entry);      // 重复登记时覆盖；超出加载边界或已停止时返回 false
    void remove(String messageId);         // 不存在时忽略
    void start();
    void stop();                           // 返回后不再开始新的触发
}

public interface TimeWheelRegistry {
    Optional<TimeWheel> find(String twId); // 本节点不是它的 Leader 时为空；不会自动创建
    Collection<TimeWheel> all();
    void fence(String twId, long epoch);   // 发现任期已过期：停止并移除该时间轮；epoch 与当前不一致时忽略
}

public interface DueMessageHandler {
    boolean onDue(ScheduleEntry entry);    // 必须立即返回，不能执行 IO；该消息已在等待或投递中时返回 false
}
```

消息操作的入口，供 `api` 调用：

```java
public interface MessageService {
    SubmitResult submit(SubmitRequest request);
    Optional<MessageState> find(String messageId);
    CancelResult cancel(String messageId);
}

public record SubmitRequest(
        Long deliverAt,                // 与 delaySeconds 二选一
        Long delaySeconds,
        String sinkType,
        String sinkConfig,             // 请求中的 JSON 原文
        byte[] payload,                // 没有时为空数组
        String businessTag,            // 可空
        String idempotencyKey,         // 可空
        String traceParent) {          // 可空

    @Override public String toString() { return "SubmitRequest[sinkType=" + sinkType + "]"; }
}

/** created 为 false 表示重复的幂等提交。 */
public record SubmitResult(boolean created, String messageId, MessageStatus status, long deliverAt) {}

public class DelayMeshException extends RuntimeException {
    private final ErrorCode code;

    public DelayMeshException(ErrorCode code, String message) { super(message); this.code = code; }

    public ErrorCode code() { return code; }
}

public enum ErrorCode {
    INVALID_ARGUMENT, INVALID_DELIVER_AT, INVALID_SINK_CONFIG, SINK_TARGET_NOT_ALLOWED, INVALID_CURSOR,
    UNAUTHORIZED, MESSAGE_NOT_FOUND, MESSAGE_STATE_CONFLICT, NODE_COUNT_MISMATCH,
    PAYLOAD_TOO_LARGE, IDEMPOTENCY_KEY_REUSED,
    STORAGE_UNAVAILABLE, LEADER_UNAVAILABLE, NODE_NOT_READY, CAPACITY_EXCEEDED, INTERNAL_ERROR
}
```

`ErrorCode` 与[技术方案 §12.1](../../init/03-technical-design.md#121-通用约定) 的错误码一一对应，HTTP 状态由 `api` 映射。`MessageService` 用 `DelayMeshException` 表示失败，说明文字可以直接返回给调用方，不能包含内部信息。

路由和集群：

```java
public interface Router {
    /** 为新消息选择时间轮；excluded 是已经尝试过或已满的时间轮。没有可选的时间轮时为空。 */
    Optional<String> select(long snowflake, Set<String> excluded);

    /** 从 message_id 读出时间轮，不使用哈希环。格式不合法时抛出 IllegalArgumentException。 */
    MessageRef resolve(String messageId);
}

public interface ClusterView {
    Optional<LocalNode> localNode();              // 尚未注册成功时为空
    Optional<Leadership> leaderOf(String twId);   // 没有可用的 Leader 时为空
    HashRing ring();                              // 只包含 active 的时间轮

    /** 记录其他节点告知的信息。不比已知的更新时忽略；只影响查询结果，不触发 LeadershipListener。 */
    void learn(Leadership leadership);
    void learn(HashRing ring);
}

public record LocalNode(NodeEndpoint endpoint, String instanceId, int workerId) {}

public record NodeEndpoint(String nodeId, String host, int grpcPort) {}

public record Leadership(String twId, NodeEndpoint leader, long epoch, TimeWheelLifecycle lifecycle) {}

public enum TimeWheelLifecycle { CREATING, ACTIVE, RETIRING, DELETING }

public record HashRing(long version, List<String> twIds) {
    public HashRing { twIds = List.copyOf(twIds); }
}
```

`HashRing` 只携带版本号和时间轮编号。虚拟节点怎样计算由迭代 08 实现。

Leader 变化：

```java
public interface LeadershipListener {
    void onAcquired(Leadership leadership, SwitchReason reason);   // 本节点成为 Leader；抛出异常表示接管失败
    void onLost(String twId, long epoch);                          // 本节点不再是 Leader；可能重复调用
}

public enum SwitchReason { FAILOVER, PLANNED }     // 首次分配按 FAILOVER 处理
```

- 同一个时间轮的通知按顺序进行，不会并发。
- 任一监听方的 `onAcquired` 抛出异常时，`cluster` 对全部监听方调用 `onLost`，撤销已经完成的部分。
- `onLost` 的 `epoch` 小于当前已接管的任期时，应当忽略。

Sink 的查找和调用：

```java
public interface SinkRegistry {
    /** 找到插件，把 JSON 严格转换为插件的配置类型并校验。不支持的类型抛出 UnsupportedSinkException。 */
    PreparedSink prepare(String sinkType, String sinkConfig) throws InvalidConfigException;
}

public interface PreparedSink {
    String destination();
    DeliveryResult deliver(DeliveryRequest request);
}

public class UnsupportedSinkException extends RuntimeException {
    public UnsupportedSinkException(String sinkType) { super("unsupported sink_type: " + sinkType); }
}
```

提交和投递时都调用 `prepare`。提交时遇到不支持的类型或非法配置，直接拒绝；投递时遇到不支持的类型，按可重试失败处理，遇到非法配置，按不可重试失败处理。

### 5.5 埋点

包 `com.delaymesh.observability`：

```java
public interface DelayMeshMetrics {
    DelayMeshMetrics NOOP = new DelayMeshMetrics() {};

    default void submitted(String sinkType, String result) {}
    default void deliveryStarted(String sinkType, Duration lag) {}              // 只在首次投递时记录
    default void deliveryFinished(String sinkType, String result, Duration duration) {}
    default void leaseRecovered(int count) {}
    default void reconcileRecovered(int count) {}
    default void controllerElected() {}
    default void leaderSwitched(String reason, Duration duration) {}
    default void takeoverLoaded(Duration duration) {}
    default void dependencyCalled(String dependency, String operation, String result, Duration duration) {}

    /** 注册一个随时读取的数值；label 没有时传空字符串。关闭返回的对象后停止输出。 */
    default Registration gauge(Gauge gauge, String label, LongSupplier value) { return () -> {}; }

    enum Gauge {
        PENDING_MESSAGES, TIMEWHEEL_ENTRIES, LOAD_HORIZON_SECONDS,              // label 为 tw_id
        DELIVERY_WAITING, DELIVERY_INFLIGHT,                                    // label 为 sink_type
        TIMEWHEELS,                                                             // label 为 lifecycle
        ETCD_CONNECTED                                                          // 没有 label
    }

    interface Registration extends AutoCloseable {
        @Override void close();
    }
}
```

各方法对应[技术方案 §13.1](../../init/03-technical-design.md#131-指标) 中的指标，由迭代 13 实现。日志和链路追踪不需要额外的接口，提交时的链路上下文通过 `traceParent` 字段传递。

### 5.6 测试支持

`delaymesh-test-support` 提供以下实现，供后续迭代使用。简单的时间轮、投递实现和最小链路测试由迭代 02 补充：

| 类型 | 作用 |
|---|---|
| `InMemoryStoragePlugin` | 完整实现 `StoragePlugin`，`type()` 为 `memory`，包括任期检查和按时钟过期；可以模拟不可用和超时 |
| `StoragePluginContract` | 存储契约的抽象测试类。每个存储插件继承它并提供实例，迭代 04 的 Redis 插件也使用它 |
| `MutableClock` | 由测试控制的时钟 |
| `RecordingSink` | `sink_type` 为 `test`，记录收到的请求，按消息的 `sink_config` 返回结果 |
| `RecordingDueMessageHandler` | 记录到期通知 |
| `FixedClusterView` | 由测试指定节点、Leader 和哈希环 |

包 `com.delaymesh.testsupport`。下面省略了各类对已有接口的实现：

```java
public final class MutableClock extends Clock {                      // 时区为 UTC
    public MutableClock(Instant start) { /* ... */ }
    public void advance(Duration duration) { /* ... */ }
    public void set(Instant instant) { /* ... */ }                   // 可以向前或向后，用于模拟时钟调整
}

public final class InMemoryStoragePlugin implements StoragePlugin {
    public InMemoryStoragePlugin() { /* ... */ }

    /** 使接下来 times 次 operation 失败。同一操作再次设置时覆盖，times 为 0 时取消。 */
    public void failNext(Operation operation, Fault fault, int times) { /* ... */ }

    /** 除 type、init 和 close 外，StoragePlugin 的每个方法对应一个值。 */
    public enum Operation {
        CREATE, FIND_STATE, CANCEL, RESERVE, FIND_IDEMPOTENCY, REPLACE,
        CLAIM, COMPLETE, RECOVER, REDELIVER,
        TAKE_OVER, CURRENT_EPOCH, SCAN_PENDING, FIND_INTERRUPTED,
        STAT, RECOUNT, LOAD_META, SAVE_TIME_WHEEL, DELETE_TIME_WHEEL
    }

    public enum Fault {
        UNAVAILABLE,                 // 没有执行，抛出 StorageUnavailableException
        TIMEOUT_NOT_APPLIED,         // 没有执行，抛出 StorageTimeoutException
        TIMEOUT_APPLIED              // 已经执行，仍抛出 StorageTimeoutException
    }
}

public abstract class StoragePluginContract {
    /** 创建一个尚未初始化的插件。每个用例调用一次，由契约测试负责 init 和 close。 */
    protected abstract StoragePlugin createPlugin();

    /** 插件需要的其他配置，如 Redis 地址。 */
    protected Map<String, String> config() { return Map.of(); }

    /** 过期用例的开始时间；lifetime 是从开始到数据过期的时长。 */
    protected Instant expiryTestStart(Duration lifetime) { return Instant.now(); }

    /** 使数据过期：把时钟设到 expiresAt 之后。按真实时间过期的插件还要等待。 */
    protected void awaitExpiry(MutableClock clock, Instant expiresAt) { clock.set(expiresAt.plusMillis(1)); }
}

public record RecordingSinkConfig(
        String destination,          // 必填，不能为空白
        Integer failTimes,           // 可空，默认 0：attempt 不大于它时返回可重试失败
        Boolean permanentFailure,    // 可空，默认 false：为 true 时总是返回不可重试失败
        Integer responseMillis)      // 可空，默认 0，最大 30,000：返回结果前等待的时间
        implements SinkConfig {}

public final class RecordingSink implements Sink<RecordingSinkConfig> {
    public RecordingSink() { /* ... */ }
    public List<DeliveryRequest> requests() { /* ... */ }            // 按收到的顺序，返回副本
}

public final class RecordingDueMessageHandler implements DueMessageHandler {
    public RecordingDueMessageHandler() { /* ... */ }
    public List<ScheduleEntry> entries() { /* ... */ }               // 按收到的顺序，返回副本
    public void setAccepting(boolean accepting) { /* ... */ }        // onDue 的返回值，默认 true
}

public final class FixedClusterView implements ClusterView {
    public FixedClusterView(LocalNode localNode) { /* ... */ }       // 可空，表示尚未注册
    public void setLocalNode(LocalNode localNode) { /* ... */ }      // 可空
    public void setLeader(Leadership leadership) { /* ... */ }       // 直接覆盖；learn 只接受更新的
    public void removeLeader(String twId) { /* ... */ }
    public void setRing(HashRing ring) { /* ... */ }                 // 设置之前，版本为 0，没有时间轮
}
```

- **契约测试只使用 `StoragePlugin` 的方法**，不调用具体插件的类。每个用例使用不同的 `clusterName`，因此插件之间不会互相影响，也不需要清空数据。
- **`TIMEOUT_APPLIED` 用于 `scanPending` 时**，先把消息传给 `consumer`，再抛出异常。
- **`RecordingSink` 的结果只由 `attempt` 和配置决定**，不使用计数器，因此进程重启后行为不变。错误码为 `TEST_RETRYABLE` 和 `TEST_PERMANENT`；`validate` 拒绝空白的 `destination`、负数和超出上限的值。

---

## 6. 数据与规则

### 6.1 字段

| 字段 | 规则 |
|---|---|
| 所有时间 | Unix 毫秒，类型为 `long`；可能没有值时用 `Long` |
| `twId` | 时间轮编号的十进制字符串，从 1 开始，没有前导零，最多 9 位 |
| `messageId` | `<twId>-<Snowflake>`，Snowflake 为正的 `long` |
| `sinkType` | 小写字母、数字和连字符，1 ~ 32 个字符 |
| `sinkConfig` | 已通过校验的 JSON 字符串 |
| `errorCode` | 大写字母、数字和下划线，如 `HTTP_503`，含义保持稳定 |
| `errorSummary` | 最长 256 个字符，超出时截断；必须先脱敏 |
| 可空字段 | 在代码注释中标明；没有标明的不能为空，集合用空集合表示没有数据 |

### 6.2 必须始终成立的规则

1. **同一条消息在任一时刻最多有一个调用方取得投递权。**
2. **除 `complete` 外，带 `epoch` 的方法先检查任期，再检查状态。** `epoch` 小于当前值时拒绝，大于时先更新再执行。
3. **每个方法要么全部生效，要么没有任何修改。**
4. **`attempt_id` 每次投递都不同**，恢复或重新投递后，之前的结果不能再写回。
5. **创建后不变的字段**：`message_id`、`sink_type`、`sink_config`、`payload`、`destination`、`business_tag`、`created_at`、`deliver_at`、`idempotency_hash`、`trace_parent`。

### 6.3 保留时间

存储插件通过 `PluginContext.config()` 中的 `status-retention`（毫秒）取得保留时间，没有配置时为 `604800000`（7 天），不是正整数时 `init` 抛出 `IllegalArgumentException`：

| 数据 | 至少保留到 |
|---|---|
| 未完成的消息 | `next_attempt_at` + 7 天 |
| 终态消息的状态 | 进入终态的时间（插件的当前时间）+ 保留时间；带幂等键的，还要晚于幂等记录过期后 1 小时 |
| `failed` 消息的内容 | 与状态相同 |
| 幂等记录 | `deliver_at` + 保留时间 |

`create` 先检查 `epoch`，再检查消息是否存在，存在时照常返回 `DUPLICATE` 或 `ID_CONFLICT`。只有消息不存在，并且 `deliver_at` 加 7 天不晚于当前时间时，才抛出 `IllegalArgumentException`，不创建消息：否则返回成功时，消息已经过期。

`delivered` 和 `cancelled` 的消息不再需要内容，可以立即删除。过期后，`findState` 和 `findIdempotency` 返回空。

---

## 7. 验收

**最可能出错的情况**：

- 契约测试遗漏了某种场景，或断言过宽，有缺陷的存储也能通过；
- 先检查状态再检查任期，旧 Leader 得到"状态冲突"而不是"任期已过期"，继续工作；
- 被拒绝的操作已经改变了一部分字段、索引或任期；
- 恢复或重新投递后没有清空 `attempt_id`，迟到的结果覆盖了新的投递；
- 租约恰好到期时，`findInterrupted` 能查到，`recover` 却拒绝；
- 提前取消的幂等消息按普通消息过期，重试时被重新创建；
- `toString()` 或异常信息中带出 payload 或 `sinkConfig`。

运行 `./scripts/verify.sh 01`，以下各项全部通过：

| 编号 | 验收项 | 判定方式 |
|---|---|---|
| 1 | 第 5 节的类型全部存在，名称、包和签名一致 | 编译 `acceptance/m1-core/01-domain-model/` 中引用全部契约的代码，包括 §5.6 |
| 2 | 状态转换与 §4.1 一致，其余组合全部被拒绝 | 遍历 5 × 5 种组合 |
| 3 | `MessageRef` 正确解析合法 ID，拒绝空字符串、缺少编号、前导零、非数字、多余分隔符和超出范围的值 | 参数化测试 |
| 4 | 模型的构造校验生效，如成功的结果不能带错误码 | 单元测试 |
| 5 | `InMemoryStoragePlugin` 符合存储契约 | 运行 `StoragePluginContract`；验收程序另外用自己的用例检查投递权、任期、恢复、字段更新和过期，不依赖前者 |
| 6 | `CreateCommand`、`ClaimedMessage`、`DeliveryRequest`、`SubmitRequest` 的 `toString()` 不包含 payload 和 `sinkConfig` | 单元测试 |
| 7 | `StoragePluginContract` 能发现错误 | 对至少五种故意写错的存储运行它，每种都至少有一个用例失败：重复取得投递权、不检查任期、不核对 `attempt_id`、恢复时增加 `retry_count`、`saveTimeWheel` 覆盖 `hashTag` |
| 8 | 三种模拟故障符合 §5.6：抛出的异常、是否已执行、次数用完后恢复正常 | 单元测试 |
| 9 | 模块依赖方向符合第 3 节，`spi` 没有第三方依赖 | ArchUnit，并检查 Maven 依赖 |

`StoragePluginContract` 必须覆盖以下场景：

| 类别 | 场景 |
|---|---|
| 投递权 | 32 个线程同时对同一条消息调用 `claim`，只有一个成功，重复 1,000 次 |
| 取消 | `claim` 与 `cancel` 同时执行，只有一个成功 |
| 创建 | 重复提交返回 `DUPLICATE` 和原状态；ID 冲突不覆盖原消息 |
| 幂等键 | 同一个键同时登记，所有调用方得到相同的 `message_id`；`expected` 不匹配时 `replace` 不生效 |
| 任期 | 旧任期的 `create`、`cancel`、`claim`、`recover`、`redeliver`、`takeOver`、`recount` 都被拒绝，且没有修改数据；旧 Leader 仍能用 `complete` 写回已取得的投递 |
| 恢复 | 租约过期后可以恢复，`lease_until` 等于当前时间时也可以；任期增加后可以立即恢复；租约未过期且属于当前任期的不能恢复；恢复后原来的结果写回失败 |
| 重试 | 重试后 `retry_count` 加一，`scanPending` 按新的时间返回；重新投递后 `retry_count` 归零，`attempt` 继续累加 |
| 字段 | 每个操作之后的状态与 §5.3 的字段更新表一致 |
| 未知的时间轮 | 元数据中没有的时间轮：查询为空，创建被拒绝且 `isClosed()` 为真，`complete` 返回 `false` |
| 关闭 | `takeOver` 传入 `CLOSED_EPOCH` 后，创建被拒绝，且 `isClosed()` 为真 |
| 过期 | 保留期内可以查询，过期后查不到；提前取消的幂等消息，状态晚于幂等记录过期 |
| 统计 | 消息因过期被清理后，`recount` 能校正待投递数 |
| 元数据 | 重复保存不覆盖 `hashTag`，下一个编号不会变小 |

---

## 8. 边界

**不做**：

- Redis 实现、key 结构和脚本（迭代 04）；
- gRPC proto（迭代 03）和 HTTP 契约（迭代 08）；
- 哈希环算法和 ID 生成（迭代 08）；
- 时间轮调度（迭代 06）、投递和重试策略（迭代 09）；
- 投递记录和消息列表的查询接口（迭代 14）。

**允许修改的路径**：

```text
delaymesh-spi/**
delaymesh-common/**
delaymesh-observability/**
delaymesh-test-support/**
```

**需要停止并由维护者决定的情况**：

- 需要增加、删除或修改第 5 节中的接口；
- `spi` 需要引入第三方依赖。

---

## 9. 附加约束

- `spi` 中的公开类型都要有 Javadoc，说明前置条件、返回值和线程安全要求。
- 接口的实现必须是线程安全的；`TimeWheel.start` 和 `stop` 除外，由调用方保证不并发。
- `record` 中的 `byte[]` 不做复制，创建方和使用方都不能修改它。
- 包含 payload 或 `sinkConfig` 的类型必须重写 `toString()`。
- 存储插件只通过 `PluginContext.clock()` 取得时间。

---

## 10. 交付物

- [ ] `delaymesh-spi`：公共类型、Sink 和存储插件接口；
- [ ] `delaymesh-common`：模块间接口；
- [ ] `delaymesh-observability`：埋点接口和空实现；
- [ ] `delaymesh-test-support`：§5.6 中的测试实现和契约测试；
- [ ] 各模块的单元测试；
- [ ] `CHANGELOG.md` 中的变更说明。

`loop.yaml` 中的条目和 `acceptance/m1-core/01-domain-model/` 的验收脚本不属于实现 PR，由维护者在开始实现前单独合并。

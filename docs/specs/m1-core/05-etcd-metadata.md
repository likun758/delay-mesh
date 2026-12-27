# 迭代 05：ETCD 元数据

> **里程碑**：M1 · **依赖**：02 · **执行方式**：`loop` · **最后更新**：2026-12-27
>
> 数据和生命周期见[技术方案 §6.3](../../init/03-technical-design.md#63-etcd-数据)。

## 目录

- [1. 目标](#1-目标)
- [2. 设计说明](#2-设计说明)
- [3. 依赖](#3-依赖)
- [4. 功能与流程](#4-功能与流程)
  - [4.1 维护副本](#41-维护副本)
  - [4.2 断开连接](#42-断开连接)
  - [4.3 租约](#43-租约)
  - [4.4 写入结果不明](#44-写入结果不明)
- [5. 接口](#5-接口)
- [6. 数据与规则](#6-数据与规则)
- [7. 验收](#7-验收)
- [8. 边界](#8-边界)
- [9. 附加约束](#9-附加约束)
- [10. 交付物](#10-交付物)

---

## 1. 目标

为集群协调提供三种可靠的基础能力：

- **一致的视图**：每个节点在内存中保存一份集群数据的完整副本，断开重连后自动恢复，不遗漏变化；
- **条件写入**：在事务中比较版本，多个节点不会互相覆盖；
- **租约**：注册信息在节点故障后自动消失。

对应 FR-7.2。本迭代不包含选举和分配，由 07 使用这些能力实现。

---

## 2. 设计说明

| 选择 | 理由 |
|---|---|
| 每个节点监听整个集群前缀，只用一个 Watch，维护一份副本 | 全部数据只有几百条。成员、Leader 和哈希环来自同一个版本，不会出现"时间轮已更新，节点列表还是旧的" |
| 上层得到的是完整的副本和改变的 key，而不是单个事件 | 上层只需根据当前状态计算应该做什么，事件重复或合并都不影响结果 |
| 续约使用独立的客户端和线程 | 避免业务读写繁忙时延误续约，见[技术方案 §6.1](../../init/03-technical-design.md#61-节点注册) |
| 只提供条件写入，不提供直接覆盖的方法 | 直接覆盖一定会在某种并发下丢失其他节点的更新 |
| 更新记录时保留不认识的字段 | 滚动升级期间，旧版本的 Controller 会改写新版本写入的记录 |

---

## 3. 依赖

允许新增以下依赖：

| 依赖 | 版本 | 用途 |
|---|---|---|
| `io.etcd:jetcd-core` | 根 `pom.xml` 已声明 | ETCD 客户端 |
| `tools.jackson.core:jackson-databind`、`org.slf4j:slf4j-api` | 由 Spring Boot 管理 | JSON、日志 |
| `org.testcontainers:testcontainers`、`testcontainers-junit-jupiter` | 由 Spring Boot 管理 | 只用于测试 |

jetcd 依赖 gRPC 和 Vert.x，它们的版本必须与 03 使用的 gRPC 兼容，不能出现同一个库的两个版本。

产出供 07、10、11 使用，都在 `cluster` 模块内部，不对其他模块公开：

| 产出 | 作用 |
|---|---|
| `EtcdStore` | 读取、条件写入、监听和租约 |
| `EtcdMirror` | 集群数据的内存副本 |
| `LeaseKeeper` | 持有并续约节点的租约 |
| `EtcdKeys`、`NodeRecord`、`TimeWheelRecord`、`RingRecord` | 键和记录的编码 |

---

## 4. 功能与流程

### 4.1 维护副本

1. 读取整个前缀，得到数据和版本号 `R`；
2. 从 `R + 1` 开始监听，两步之间的变化不会遗漏；
3. 每收到一批变化，按版本号更新副本，然后通知监听方；
4. 监听因为任何原因结束后，回到第 1 步，用读取的结果替换整个副本。期间被删除的 key 随之消失，与原来的副本不同的 key 就是这次的变化。比较时包括版本：删除后以相同的值重新创建也是变化，例如同一个节点再次当选 Controller。新的内容和 `connected()` 变为真在同一次通知中。

**中断后总是重新读取，不从上次的版本继续。** 全部数据只有几百条，重新读取的代价很小；而继续监听需要另外处理历史版本已被压缩，以及 ETCD 从旧备份恢复后版本号变小两种情况。

通知在单独的线程中依次执行，不占用 jetcd 的线程。监听方处理较慢时，中间的变化可以合并：`changedKeys` 是这些变化的并集，`current` 是最新的副本。最后一次状态一定会通知。每个监听方依次收到通知，一个监听方处理较慢不影响副本的更新，也不影响其他监听方。

`start` 在第一次加载完成后返回。ETCD 不可用时持续重试，不返回也不抛出异常；`close` 使它结束，并抛出 `IllegalStateException`。`start` 可以重复调用，都等到第一次加载完成；`close` 之后调用时抛出 `IllegalStateException`。`start` 之前，`current()` 是版本为 0 的空副本，`connected()` 为假。

### 4.2 断开连接

- 副本保留最后的内容，`connected()` 变为假，并通知监听方。
- **不使用 jetcd 自动恢复的监听**：它在恢复时可能把起始版本提前到服务端的当前版本，跳过中间的变化。收到第一个错误时就关闭它，并调用 `onEnded`。
- jetcd 不能发现没有响应的连接，因此 `EtcdStore` 在监听期间每 2 秒读取一次来确认连接，失败时同样结束监听。最迟在断开后 5 秒内，`connected()` 变为假。
- **确认连接的读取必须与监听使用同一个连接。** jetcd 默认使用 `round_robin`，会轮流使用各个地址，此时读取成功不能说明监听的连接正常，因此要改为 `pick_first`。它总是先尝试第一个地址，而没有响应的服务器仍能建立连接，所以每次重新创建客户端时，从下一个地址开始。
- 重新读取成功后，`connected()` 恢复为真。最迟在 ETCD 恢复后 5 秒内完成。gRPC 的重连间隔会逐渐增加到 2 分钟，而 jetcd 没有提供调整的方法，因此连接失败后需要重新创建 jetcd 的客户端。
- 不能把"连接已断开"解释为"数据被删除"。

### 4.3 租约

租约由 `LeaseKeeper` 持有。它使用单独创建的 `EtcdStore`，因此有自己的客户端和连接：创建后每 2 秒续约一次。单次续约失败时在下一次重试；ETCD 明确返回租约不存在时，通知持有者重新注册。连接断开时无法判断租约是否过期，继续尝试续约，不提前通知。

`acquire` 在 ETCD 不可用时抛出 §4.4 的异常，由调用方重试。`onLost` 在 `LeaseKeeper` 自己的线程中调用，每个租约最多一次，可以在其中调用 `acquire`。`close` 之后不再调用 `onLost`；撤销失败时不重试，等待租约自然过期。

### 4.4 写入结果不明

事务超时后可能已经生效。由于每次写入都带有版本条件，调用方在副本更新后重新计算即可，再次提交不会重复生效。`EtcdStore` 的方法用不同的异常区分两种失败，它们都是 `EtcdException` 的子类：

| 情况 | 异常 |
|---|---|
| ETCD 明确拒绝，例如身份验证失败、租约不存在；或能够确定请求没有发出 | `EtcdUnavailableException` |
| 其他情况，包括超时、连接断开和无法确定。ETCD 返回的 `request timed out` 和 `leader changed` 也属于这一类，`database space exceeded` 同样如此：ETCD 在执行写入时会再次检查空间，此时写入可能已经生效 | `EtcdTimeoutException` |

- 只读操作没有副作用，两种异常都可以。
- **写入不能自动重试**：重试的事务会因为第一次已经生效而返回 `false`，调用方会误以为没有写入。
- **时限是 gRPC 调用的截止时间，而不只是等待结果的时间。** 否则 ETCD 不可用时，未发出的请求会一直留在客户端中，恢复后才执行。

---

## 5. 接口

包 `com.delaymesh.cluster.etcd`，键都不含 `/delaymesh/<cluster>/` 前缀：

```java
/** endpoints 的格式是 http://主机:端口。至少一个。用户名和密码可空，但必须同时设置。无效时抛出 IllegalArgumentException。 */
public record EtcdConfig(List<String> endpoints, String username, String password) {
    @Override public String toString() { return "EtcdConfig[endpoints=" + endpoints + "]"; }
}

public interface EtcdStore extends AutoCloseable {
    /** 不等待连接建立；ETCD 不可用时，由之后的操作报告。每次调用都创建独立的客户端。 */
    static EtcdStore create(EtcdConfig config, String clusterName) {
        throw new UnsupportedOperationException("implemented by iteration 05");
    }

    EtcdSnapshot readAll();                                         // 整个集群前缀，同一个版本
    boolean commit(List<Condition> conditions, List<Write> writes); // 条件不满足时返回 false，没有任何修改
    long grantLease(Duration ttl);
    boolean keepAlive(long leaseId);                                // 租约已不存在时返回 false
    void revoke(long leaseId);
    /** 从 fromRevision 开始，包含它。返回值用于停止监听。停止或关闭 store 后不再调用 handler，包括 onEnded。 */
    AutoCloseable watch(long fromRevision, WatchHandler handler);
    @Override void close();
}

public record EtcdEntry(String key, String value, long createRevision, long modRevision) {}

public record EtcdSnapshot(long revision, Map<String, EtcdEntry> entries) {
    public EtcdSnapshot { entries = Map.copyOf(entries); }
}

public sealed interface Condition {
    record Absent(String key) implements Condition {}
    record Unchanged(String key, long modRevision) implements Condition {}
    record SameCreation(String key, long createRevision) implements Condition {}   // 用于检查 Controller 任期
}

public sealed interface Write {
    record Put(String key, String value, long leaseId) implements Write {}         // 不绑定租约时传 0
    record Delete(String key) implements Write {}
}

/** 依次调用，不占用 jetcd 的线程。 */
public interface WatchHandler {
    /** 版本从小到大，同一个版本的变化在一次调用中。 */
    void onChanges(long revision, List<EtcdEntry> puts, List<String> deletes);
    /** 连接中断、历史版本已被压缩、handler 积压过多或其他错误，最多调用一次，之后不再有任何调用。 */
    void onEnded();
}

public abstract class EtcdException extends RuntimeException {}     // 子类见 §4.4

public interface EtcdMirror extends AutoCloseable {
    /** 不负责关闭 store。 */
    static EtcdMirror create(EtcdStore store) {
        throw new UnsupportedOperationException("implemented by iteration 05");
    }

    void start();                                                   // 第一次加载完成后返回
    EtcdSnapshot current();
    boolean connected();
    /** 加入后立即收到一次通知，其中 changedKeys 是副本中的全部 key。 */
    void addListener(MirrorListener listener);
    @Override void close();
}

public interface MirrorListener {
    /** changedKeys 包含被删除的 key。为空集合时，只有连接状态改变。 */
    void onUpdate(EtcdSnapshot current, Set<String> changedKeys, boolean connected);
}

public interface LeaseKeeper extends AutoCloseable {
    /** store 只供续约使用，不与其他读写共用。租约不存在时调用 onLost，此后停止续约。 */
    static LeaseKeeper create(EtcdStore store, Duration ttl, Runnable onLost) {
        throw new UnsupportedOperationException("implemented by iteration 05");
    }

    /** 创建租约并开始续约。onLost 之后可以再次调用；已经持有租约时抛出 IllegalStateException。 */
    long acquire();
    @Override void close();                                         // 停止续约并撤销租约
}
```

记录：

```java
public enum NodeStatus { STARTING, READY, NOT_READY, DRAINING }

public enum TimeWheelStatus { RUNNING, SWITCHING, UNASSIGNED }

public record NodeRecord(String instanceId, String host, int grpcPort, long startedAt, NodeStatus status) {}

public record TimeWheelRecord(
        String leader,                 // status 为 UNASSIGNED 时为空
        String leaderInstance,
        String follower,               // 可空
        String hashTag,
        long epoch,
        TimeWheelStatus status,
        SwitchReason switchReason,     // 首次分配前为空
        TimeWheelLifecycle lifecycle,
        Map<String, Object> unknown) {}    // 不认识的字段，写回时原样保留

public record RingRecord(long version, List<String> twIds) {}
```

三种记录都提供以下两个方法，`parse` 在内容无效时抛出 `IllegalArgumentException`，信息中不包含内容：

```java
public String toJson();
public static <记录类型> parse(String json);
```

键：

```java
/** 键的编码，参数无效时抛出 IllegalArgumentException。 */
public final class EtcdKeys {
    public static final String CONTROLLER = "controller";
    public static final String RING = "ring";
    public static final String NEXT_TW_ID = "config/next_tw_id";

    public static String node(String nodeId);         // nodes/{node_id}
    public static String worker(int workerId);        // workers/{worker_id}，0 ~ 1023
    public static String timeWheel(String twId);      // timewheels/{tw_id}
}
```

---

## 6. 数据与规则

- 值为 JSON，字段使用 `snake_case`，枚举使用小写。空字段不写入。`controller` 和 `workers/` 的值是 JSON 字符串，`config/next_tw_id` 是 JSON 整数。
- 解析时，缺少必填字段、字段类型不正确或枚举值未知，都视为无效。以上字段的值为 `null` 与缺少该字段相同。只有 `leader`、`leader_instance`、`follower` 和 `switch_reason` 可以缺少。`TimeWheelRecord` 之外的记录忽略不认识的字段：它们由写入者完整地重写，不需要保留。
- **无法解析的数据由 `EtcdMirror` 过滤。** [技术方案 §6.3](../../init/03-technical-design.md#63-etcd-数据) 列出的 key 按对应的格式检查，无效时忽略这一条，并记录包含 key 的错误日志，副本中保留上一次有效的内容，包括它的版本；从来没有有效内容时，副本中没有这个 key。不能因此停止监听。其他 key 可能来自更新的版本，原样保留，不检查。
- 由于副本中的版本较旧，条件写入会失败，无法解析的数据不会被覆盖，需要人工处理。
- `node_id` 和 `tw_id` 只允许字母、数字、点、连字符和下划线，最长 128 个字符，防止拼接出其他 key。
- 单个事务最多 128 个条件和 128 个写入，与 ETCD 的默认限制一致，超出时抛出 `IllegalArgumentException`。条件为空时同样如此：不带条件的写入一定是错误。

| 参数 | 值 |
|---|---|
| 其他操作的时限 | 2 秒 |
| 租约、续约间隔 | 6 秒、2 秒 |
| `keepAlive` 的时限 | 1 秒 |
| 重连间隔 | 200 毫秒开始，加倍，最长 2 秒 |
| 建立连接的时限 | 1 秒 |
| `close` 的时限 | 5 秒 |
| 等待 `WatchHandler` 处理的变化 | 最多 1,000 批，超出时结束监听，由调用方重新读取 |

`close` 可以重复调用。关闭后的 `EtcdStore` 和 `LeaseKeeper`，其他方法抛出 `IllegalStateException`。

连接参数来自[技术方案 §14.3](../../init/03-technical-design.md#143-配置) 的 `DELAYMESH_ETCD_*`。

---

## 7. 验收

**最可能出错的情况**：

- 先监听再读取，或读取后从"当前"开始监听，两步之间的变化丢失；
- 重新读取时，只合并新增的 key，没有移除已删除的；
- 依赖 jetcd 自动恢复监听，中断期间的变化丢失；
- 在 jetcd 的回调线程中执行阻塞操作，监听随之停止；
- 断开连接时清空副本，所有时间轮被误认为没有 Leader；
- 续约和业务共用连接，业务繁忙时节点被误判为故障。

运行 `./scripts/verify.sh 05`：

| 编号 | 验收项 | 判定方式 |
|---|---|---|
| 1 | 副本与 ETCD 最终一致 | 10 个线程随机写入和删除 1 分钟，期间断开连接 20 次，停止后比较全部内容 |
| 2 | 重新读取后，已删除的 key 不在副本中；历史版本被压缩、ETCD 从旧备份恢复后同样正确 | 断开连接，删除 key 并压缩历史版本，再恢复；把 ETCD 换成版本号更小的另一个 |
| 3 | 条件写入不覆盖其他修改；响应丢失时报告结果不明，并且只执行一次 | 20 个线程用比较版本的方式累加同一个值，结果与成功次数相等；用 TCP 代理丢弃响应，并模拟 §4.4 中 ETCD 返回的错误 |
| 4 | 断开期间副本不变，`connected()` 为假；恢复后变为真并收到通知，时间符合 §4.2 | 用 TCP 代理分别拒绝连接 30 秒、保持连接但不转发；多个地址时，其中一个不可用、一个没有响应 |
| 5 | 主客户端被大量请求占满时，租约没有过期 | 持续压测 30 秒，检查租约 |
| 6 | 租约被撤销后，持有者在 3 秒内得到通知；仅断开连接时没有通知 | 集成测试 |
| 7 | 更新记录时保留不认识的字段 | 写入带有额外字段的 JSON，更新后检查 |
| 8 | 一条无法解析的数据不影响其他数据 | 写入非法 JSON 后继续更新 |
| 9 | `EtcdStore` 分别在 ETCD 3.4 和最新稳定版上通过 | Testcontainers；其余验收使用最新稳定版 |

---

## 8. 边界

**不做**：节点注册、选举和分配（07）；`ClusterView`（07）；任何消息数据，ETCD 中不保存 payload 或消息状态。

**允许修改的路径**：

```text
delaymesh-cluster/**
```

**需要停止并由维护者决定的情况**：需要增加技术方案 §6.3 以外的 key；需要暴露不带条件的写入。

---

## 9. 附加约束

- jetcd 的类型不出现在 `com.delaymesh.cluster.etcd` 之外。
- 所有异步调用都有时限。
- 创建的平台线程全部在 `close` 后 5 秒内结束。
- 用户名、密码和完整的值不写入日志。
- 监听方抛出的异常被捕获并记录，日志包含异常本身，不影响其他监听方。

---

## 10. 交付物

- [ ] `EtcdStore`、`EtcdMirror`、`LeaseKeeper` 的实现；
- [ ] 键和记录的编码；
- [ ] 供 07 使用的内存版 `EtcdStore`，位于本模块的测试代码中；
- [ ] 单元测试和集成测试；
- [ ] `CHANGELOG.md` 中的变更说明。

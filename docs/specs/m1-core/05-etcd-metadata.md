# 迭代 05：ETCD 元数据

> **里程碑**：M1 · **依赖**：02 · **执行方式**：`loop` · **最后更新**：2026-12-26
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

使用 jetcd。产出供 07、10、11 使用，都在 `cluster` 模块内部，不对其他模块公开：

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
4. 监听中断后，从最后处理的版本号加一继续；
5. 该版本已被 ETCD 压缩时，回到第 1 步，并在通知中标明是完整的重新加载。期间被删除的 key 必须从副本中移除。

通知在单独的线程中依次执行，不占用 jetcd 的线程。监听方处理较慢时，中间的变化可以合并，但最后一次状态一定会通知。

### 4.2 断开连接

- 副本保留最后的内容，`connected()` 变为假，并通知监听方。
- 每次重连后用一次读取确认连接可用，再标记为已连接。
- 不能把"连接已断开"解释为"数据被删除"。

### 4.3 租约

租约由 `LeaseKeeper` 持有。它使用单独创建的 `EtcdStore`，因此有自己的客户端和连接：创建后每 2 秒续约一次。单次续约失败时在下一次重试；ETCD 明确返回租约不存在时，通知持有者重新注册。连接断开时无法判断租约是否过期，继续尝试续约，不提前通知。

### 4.4 写入结果不明

事务超时后可能已经生效。由于每次写入都带有版本条件，调用方在副本更新后重新计算即可，再次提交不会重复生效。`commit` 用不同的异常区分"未执行"和"结果不明"。

---

## 5. 接口

包 `com.delaymesh.cluster.etcd`，键都不含 `/delaymesh/<cluster>/` 前缀：

```java
public record EtcdConfig(List<String> endpoints, String username, String password) {   // 用户名和密码可空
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

public interface WatchHandler {
    void onChanges(long revision, List<EtcdEntry> puts, List<String> deletes);
    void onCompacted();                                             // 需要重新读取
    void onDisconnected();
}

public interface EtcdMirror extends AutoCloseable {
    /** 不负责关闭 store。 */
    static EtcdMirror create(EtcdStore store) {
        throw new UnsupportedOperationException("implemented by iteration 05");
    }

    void start();                                                   // 第一次加载完成后返回
    EtcdSnapshot current();
    boolean connected();
    void addListener(MirrorListener listener);                      // 加入时立即收到一次完整的通知
    @Override void close();
}

public interface MirrorListener {
    /** changedKeys 为空集合且 reloaded 为假时，只有连接状态改变。 */
    void onUpdate(EtcdSnapshot current, Set<String> changedKeys, boolean reloaded, boolean connected);
}

public interface LeaseKeeper extends AutoCloseable {
    /** store 只供续约使用，不与其他读写共用。租约不存在时调用 onLost，此后停止续约。 */
    static LeaseKeeper create(EtcdStore store, Duration ttl, Runnable onLost) {
        throw new UnsupportedOperationException("implemented by iteration 05");
    }

    long acquire();                                                 // 创建租约并开始续约；onLost 之后可以再次调用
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

---

## 6. 数据与规则

- 值为 JSON，字段使用 `snake_case`，枚举使用小写。
- 数据无法解析时，忽略这一条并记录错误，副本中保留上一次有效的内容；不能因此停止监听。
- `node_id` 只允许字母、数字、点、连字符和下划线，最长 128 个字符，防止拼接出其他 key。
- 单个事务最多 128 个操作，与 ETCD 的默认限制一致，超出时直接报错。

| 参数 | 值 |
|---|---|
| 读取、写入的时限 | 2 秒 |
| 租约、续约间隔 | 6 秒、2 秒 |
| 单次续约的时限 | 1 秒 |
| 重连间隔 | 200 毫秒开始，加倍，最长 2 秒 |

连接参数来自[技术方案 §14.3](../../init/03-technical-design.md#143-配置) 的 `DELAYMESH_ETCD_*`。

---

## 7. 验收

**最可能出错的情况**：

- 先监听再读取，或读取后从"当前"开始监听，两步之间的变化丢失；
- 压缩后重新读取时，只合并新增的 key，没有移除已删除的；
- 在 jetcd 的回调线程中执行阻塞操作，监听随之停止；
- 断开连接时清空副本，所有时间轮被误认为没有 Leader；
- 续约和业务共用连接，业务繁忙时节点被误判为故障。

运行 `./scripts/verify.sh 05`：

| 编号 | 验收项 | 判定方式 |
|---|---|---|
| 1 | 副本与 ETCD 最终一致 | 10 个线程随机写入和删除 1 分钟，期间断开连接 20 次，停止后比较全部内容 |
| 2 | 压缩后自动重新加载，已删除的 key 不在副本中 | 断开连接，删除 key 并压缩历史版本，再恢复 |
| 3 | 条件写入不覆盖其他修改 | 20 个线程用比较版本的方式累加同一个值，结果与成功次数相等 |
| 4 | 断开期间副本不变，`connected()` 为假；恢复后变为真并收到通知 | 用 TCP 代理断开 30 秒 |
| 5 | 主客户端被大量请求占满时，租约没有过期 | 持续压测 30 秒，检查租约 |
| 6 | 租约被撤销后，持有者在 3 秒内得到通知；仅断开连接时没有通知 | 集成测试 |
| 7 | 更新记录时保留不认识的字段 | 写入带有额外字段的 JSON，更新后检查 |
| 8 | 一条无法解析的数据不影响其他数据 | 写入非法 JSON 后继续更新 |
| 9 | 分别在 ETCD 3.4 和最新稳定版上通过 | Testcontainers |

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
- 用户名、密码和完整的值不写入日志。
- 监听方抛出的异常被捕获并记录，不影响其他监听方。

---

## 10. 交付物

- [ ] `EtcdStore`、`EtcdMirror`、`LeaseKeeper` 的实现；
- [ ] 键和记录的编码；
- [ ] 供 07 使用的内存版 `EtcdStore`，位于本模块的测试代码中；
- [ ] 单元测试和集成测试；
- [ ] `CHANGELOG.md` 中的变更说明。

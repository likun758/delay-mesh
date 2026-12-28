# 迭代 07：集群成员与选举

> **里程碑**：M1 · **依赖**：04、05 · **执行方式**：`design-first` · **最后更新**：2026-12-26
>
> 设计见[技术方案 §6](../../init/03-technical-design.md#6-集群协调)。

## 目录

- [1. 目标](#1-目标)
- [2. 设计说明](#2-设计说明)
- [3. 依赖](#3-依赖)
- [4. 功能与流程](#4-功能与流程)
  - [4.1 注册](#41-注册)
  - [4.2 选举](#42-选举)
  - [4.3 Controller 的计算](#43-controller-的计算)
  - [4.4 创建时间轮](#44-创建时间轮)
  - [4.5 本节点的角色变化](#45-本节点的角色变化)
  - [4.6 `ClusterView`](#46-clusterview)
- [5. 接口](#5-接口)
- [6. 数据与规则](#6-数据与规则)
  - [6.1 参数](#61-参数)
  - [6.2 选择 `hash_tag`](#62-选择-hash_tag)
  - [6.3 必须始终成立的规则](#63-必须始终成立的规则)
- [7. 验收](#7-验收)
- [8. 边界](#8-边界)
- [9. 附加约束](#9-附加约束)
- [10. 交付物](#10-交付物)

---

## 1. 目标

节点启动后自动加入集群，选出一个 Controller；首次启动时创建时间轮并发布哈希环，每个时间轮都有一个在线的 Leader。其他模块通过 `ClusterView` 得知分布，通过 `LeadershipListener` 得知自己的角色变化。

对应 FR-7.1、FR-7.2、FR-7.5。

---

## 2. 设计说明

| 选择 | 理由 |
|---|---|
| Controller 根据完整的副本计算"现在应该做什么"，不按事件类型分别处理 | 事件可能合并或重复；新当选的 Controller 只有当前状态，没有历史事件 |
| 本节点的角色也由副本计算得到 | 与上面相同，断开重连后不需要特殊处理 |
| 时间轮先进入 `switching`，由新 Leader 接管成功后自己改为 `running` | Controller 只能指定，只有 Leader 知道是否真的开始工作 |
| 本迭代的分配规则只有"选择 Leader 最少的就绪节点" | Follower、均衡和数量变化属于 11 |

---

## 3. 依赖

使用 05 的 `EtcdStore`、`EtcdMirror`，以及 `StoragePlugin` 的 `loadMeta`、`saveTimeWheel` 和 `currentEpoch`。

| 产出 | 使用者 |
|---|---|
| `ClusterView` 的实现 | 08 |
| `ClusterModule` | 08（组装） |
| `ClusterMembership` | 08（组装）、10 |
| `ClusterController` | 08（组装）、10、11 |

---

## 4. 功能与流程

![启动与首次分配](images/07-startup.svg)

### 4.1 注册

1. 启动 `EtcdMirror`，创建租约；
2. 在一个事务中写入 `nodes/{node_id}` 和 `workers/{worker_id}`，条件是两者都不存在。`worker_id` 从副本中没有使用的编号里随机选择，冲突时换一个；
3. `nodes/{node_id}` 已存在且 `instance_id` 不同时，每秒重试，从第一次发现同名节点起超过 30 秒则启动失败，抛出 `IllegalStateException`；
4. `nodes/{node_id}` 已存在且 `instance_id` 是自己的，例如上次写入超时但实际已成功时，在事务中用当前的租约更新它，条件是它的版本没有改变。`workers/{worker_id}` 属于自己时同样处理。这不是同名冲突；
5. 租约消失后，用原来的 `instance_id` 重新注册，优先使用原来的 `worker_id`，它已被其他节点使用时换一个。`localNode()` 在此期间保留原来的值。如果同名的另一个进程已经注册，则一直重试，不停止已有的时间轮：它们的 Leader 会被 Controller 更换，届时按 §4.5 停止。

`start` 时 ETCD 不可用，则持续重试，不计入 30 秒。`close` 使等待中的 `start` 结束，并抛出 `IllegalStateException`。

节点状态由 `server` 通过 `updateStatus` 上报。`not_ready` 的节点不会被指定为新的 Leader，但保留已有的 Leader：依赖故障时转移 Leader 没有帮助。

### 4.2 选举

- 注册成功且 `controller` 不存在时，在事务中创建它，绑定节点的租约。条件同时包含"本节点的注册仍然存在"。
- 当选后，每次写入都附带条件 `SameCreation("controller", 任期)`。条件不满足时立即停止 Controller 的工作，回到竞选状态。
- `controller` 只记录 `node_id`。它与节点的注册绑定同一个租约，会同时消失，因此本进程注册成功后，`node_id` 相同的 `controller` 一定是本进程创建的，它的创建版本号就是任期。
- `ClusterController.close` 在事务中删除自己的 `controller`，使其他节点立即接替。
- 失去连接时不主动放弃，由事务条件保证旧 Controller 无法写入。

### 4.3 Controller 的计算

在单个线程中执行，由副本的变化触发，另外每 5 秒检查一次。依次执行：

1. **核对元数据**，当选后执行一次，成功后不再重复（下述无法解析的内容除外）。按[技术方案 §6.4](../../init/03-technical-design.md#64-集群初始化) 比对 ETCD 与 Redis，缺少的互相补写，下一个编号取较大值。ETCD 中的 `epoch` 小于 Redis 时，改为 Redis 中的值并清空 Leader，第 3 步指定 Leader 时再加一；相等是正常情况，不做任何修改。`epoch` 已是最大值的时间轮跳过，两边只有这样的时间轮时，按没有时间轮处理，但编号不重复使用。超过一个事务的上限时分批进行；
2. **首次初始化**：两边都没有时间轮，并且至少有一个 `ready` 的节点时，创建 `DELAYMESH_TIMEWHEELS_PER_NODE` 个；
3. **指定 Leader**：处理没有有效 Leader 的时间轮；
4. **完成创建**：`creating` 的时间轮全部为 `running` 后，在一个事务中改为 `active`，并发布哈希环，版本加一。

"没有有效 Leader"指 `leader` 为空，或 `leader` 所在的节点未注册，或 `leader_instance` 与注册信息不一致。处理方式是选择 Leader 最少的 `ready` 节点（相同时按 `node_id` 排序），`epoch` 加一，`status` 改为 `switching`，`switch_reason` 为 `failover`。没有可选的节点时改为 `unassigned`，`epoch` 不变。

按 Redis 补回的时间轮直接成为 `active`，并在同一个事务中加入哈希环，不等待它们开始运行：其中已有消息，需要尽快恢复。Leader 就绪之前，提交到它们的请求可能失败。

核对元数据失败，例如 Redis 不可用时，不执行后面的步骤，5 秒后重试。否则可能把"读不到"误认为"没有"，重新创建一批时间轮。

**ETCD 中有无法解析的内容时**，只影响它自己，不能让其他时间轮也得不到 Leader。这里指时间轮的记录、`config/next_tw_id` 和 `ring`。副本中没有这些内容，或者只有旧的内容（[05](05-etcd-metadata.md) §6），条件写入会一直失败。因此核对元数据时，以及写入因条件不满足被拒绝后，直接读取 ETCD，找出无法解析的内容。副本中旧的内容不用于计算。

| 无法解析的内容 | 不做 | 照常进行 |
|---|---|---|
| 时间轮的记录 | 不补写、不指定 Leader；第 4 步也跳过它，不等待它 | 其他时间轮的所有步骤。它仍然算作存在：不触发首次初始化，已在哈希环中的保留在环中 |
| `config/next_tw_id` | 不创建时间轮，不修改编号 | 补回时间轮、指定 Leader |
| `ring` | 不补回时间轮，不执行第 4 步 | 更新 `epoch`、向 Redis 补写、指定 Leader |

- 不覆盖原来的内容，由人工修复。发现时记录包含 key 的错误日志，之后不重复记录；
- 存在这样的内容时，每 5 秒重新读取一次。修复后，对它重新执行第 1 步，包括**重新读取 Redis 并比较 `epoch`**，完成后才能为它指定 Leader，否则可能重复使用同一个 `epoch`。小于本任期内在 ETCD 中见过的值时，同样提高到该值：新 Leader 可能还没有把它写入 Redis。`creating` 的时间轮修复后继续完成创建；
- 重新核对只涉及曾经无法解析的内容，以及因它而没有执行的步骤。它失败时，5 秒后重试，不影响其他时间轮。

ETCD 中的时间轮在一个任期内丢失时，不自动补回，记录错误日志，等下一次当选时核对。第 2 步仍要看 Redis：其中还有没有关闭的时间轮时，不能初始化。

### 4.4 创建时间轮

1. 选定编号和 `hash_tag`（§6.2），在一个事务中写入 `creating` 的记录和新的 `config/next_tw_id`；
2. 调用 `saveTimeWheel` 写入 Redis；
3. 指定 Leader。

第 2 步完成前不指定 Leader，否则 Leader 找不到 `hash_tag`。第 2 步失败时，在下一次检查时重试。中断后，新 Controller 从 `creating` 的记录继续。

### 4.5 本节点的角色变化

根据副本找出 `leader` 和 `leader_instance` 都是本进程的时间轮，与本地已接管的比较：

| 情况 | 处理 |
|---|---|
| 新增，或 `epoch` 更大 | 依次调用各 `LeadershipListener.onAcquired`，成功后在事务中把 `status` 改为 `running` |
| 接管失败 | 对全部监听方调用 `onLost`，1 秒后重试，直到成功或 Leader 被更换 |
| 不再是 Leader | 依次调用 `onLost`。一个监听方抛出异常时，仍然通知其余的 |

- 每次都使用最新的副本。通知和定时检查可能同时发生，较旧的副本不能在较新的之后生效，否则会撤销刚接管的时间轮，再接管一次。
- 不同的时间轮并行处理，同一个时间轮的通知依次执行。关闭时也一样：先等待正在执行的 `onAcquired`，再调用 `onLost`。
- **与 ETCD 断开时不调用 `onLost`**，见[技术方案 §8.5](../../init/03-technical-design.md#85-与-etcd-断开)。
- 租约过期但记录没有改变时，时间轮继续工作。

### 4.6 `ClusterView`

`leaderOf` 对没有有效 Leader（§4.3）的时间轮返回空；与 ETCD 断开时，按最后的副本回答。

`learn` 得到的信息单独保存，查询时与副本比较，`epoch` 或版本更大的优先。副本更新到相同或更大的值后，丢弃它。

---

## 5. 接口

包 `com.delaymesh.cluster`：

```java
/** 创建并持有本模块的全部对象，它们共用同一个 EtcdMirror。 */
public interface ClusterModule extends AutoCloseable {
    /** 只创建对象，不连接 ETCD。listeners 按列表顺序调用，顺序由 server 决定。 */
    static ClusterModule create(
            ClusterConfig config,
            EtcdConfig etcd,
            StoragePlugin storage,
            List<LeadershipListener> listeners,
            DelayMeshMetrics metrics,
            Clock clock) {
        throw new UnsupportedOperationException("implemented by iteration 07");
    }

    ClusterView view();
    ClusterMembership membership();
    ClusterController controller();
    @Override void close();                            // 依次关闭 controller、membership 和 ETCD 连接，不关闭 storage
}

public interface ClusterMembership extends AutoCloseable {
    void start();                                      // 注册成功后返回；同名节点持续存在时抛出 IllegalStateException
    void updateStatus(NodeStatus status);              // 异步写入，断开时在恢复后补写
    boolean connected();                               // 与 ETCD 的连接状态
    @Override void close();                            // 对全部时间轮调用 onLost，撤销租约
}

public interface ClusterController extends AutoCloseable {
    void start();                                      // 参加选举；当选后开始工作
    boolean active();
    @Override void close();
}

public record ClusterConfig(
        String clusterName,
        String nodeId,
        String advertisedHost,
        int grpcPort,
        int timeWheelsPerNode) {}                         // 1 ~ 64，无效时 ClusterModule.create 抛出 IllegalArgumentException
```

`membership().start()` 建立连接、加载副本并注册，之后才能调用 `controller().start()`。`ClusterModule` 内部创建两个 `EtcdStore`，其中一个只用于续约。测试使用下面的包内构造方法，传入可以注入故障的 `EtcdStore`：

```java
/** 包内可见。create 用两个连接真实 ETCD 的 EtcdStore 调用它。 */
final class DefaultClusterModule implements ClusterModule {
    DefaultClusterModule(
            ClusterConfig config,
            EtcdStore store,               // 副本和全部事务
            EtcdStore renewals,            // 只用于租约；两者都由 close 关闭
            StoragePlugin storage,
            List<LeadershipListener> listeners,
            DelayMeshMetrics metrics,
            Clock clock) {}
}
```

---

## 6. 数据与规则

### 6.1 参数

| 参数 | 值 |
|---|---|
| `instance_id` | 进程启动时生成，16 位十六进制随机数 |
| 等待同名节点过期 | 30 秒 |
| Controller 定期检查 | 5 秒 |
| 接管失败、注册或状态写入失败的重试间隔 | 1 秒 |

### 6.2 选择 `hash_tag`

`slot(tag) = CRC16(tag) % 16384`，与 Redis Cluster 对花括号内容的计算相同：

实现为包内的静态方法 `HashTags.choose(long number, Collection<String> existing)`，由验收直接调用：

1. 没有其他时间轮时，使用 `tw<编号>-0`；
2. 把已有的槽位排序，找出相邻两个之间最大的空隙（首尾相连），相同时取起点较小的；
3. 依次尝试 `tw<编号>-0`、`-1`……，取第一个落在空隙 3/8 ~ 5/8 之间的。

从空集群开始依次创建，结果必须与下表一致：

| 编号 | 1 | 2 | 3 | 4 | 5 | 6 |
|---|---|---|---|---|---|---|
| 后缀 | 0 | 3 | 10 | 3 | 1 | 23 |
| 槽位 | 13220 | 6807 | 2618 | 10295 | 16197 | 4943 |

| 编号 | 7 | 8 | 9 | 10 | 11 | 12 |
|---|---|---|---|---|---|---|
| 后缀 | 2 | 52 | 43 | 25 | 40 | 53 |
| 槽位 | 8518 | 14499 | 11527 | 954 | 3853 | 6019 |

### 6.3 必须始终成立的规则

1. 每次更换 Leader，包括重新指定同一个节点，`epoch` 都加一；
2. 时间轮加入哈希环之前，ETCD 和 Redis 中都有它的记录，并且已经开始运行。唯一的例外是按 Redis 补回的时间轮，它们不等待开始运行；
3. Controller 的写入都包含任期条件和被修改记录的版本条件；
4. `ring` 中的编号与 `active` 的时间轮始终一致，两者在同一个事务中修改。记录无法解析或丢失的时间轮除外（§4.3），它们留在 `ring` 中；
5. 时间轮编号不重复使用。

---

## 7. 验收

**最可能出错的情况**：

- 两个节点都认为自己是 Controller，后写入的覆盖先写入的；
- Redis 暂时不可用，新 Controller 误认为集群是空的，重新初始化；
- ETCD 短暂断开后，节点停止了所有时间轮，或 Controller 为它们更换了 Leader；
- 节点快速重启，新进程的 `node_id` 相同，旧的分配被当作仍然有效；
- 一条无法解析的记录，使整个集群都不再更换 Leader；
- `onAcquired` 执行期间又收到 `onLost`，先后顺序颠倒；
- 接管成功后，写入 `running` 时版本冲突或超时，时间轮一直停留在 `switching`。

多节点的用例在一个进程中启动多个实例，连接真实的 ETCD，共用一个内存存储，不依赖 `storage-redis`。与真实 Redis 的组合由里程碑验收覆盖。

运行 `./scripts/verify.sh 07`：

| 编号 | 验收项 | 判定方式 |
|---|---|---|
| 1 | 单节点启动后 5 秒内有 4 个 `active` 且 `running` 的时间轮，哈希环版本为 1 | 集成测试 |
| 2 | 三个节点同时启动，只初始化一次，任一时刻最多一个有效的 Controller | 重复 20 次，检查时间轮数量和 `controller` 的历史版本 |
| 3 | 旧 Controller 的写入被拒绝 | 暂停当选的节点直到租约过期，新 Controller 当选后恢复它，检查没有写入成功 |
| 4 | Controller 在创建过程的每一步之后终止，新 Controller 都能继续完成，没有重复的编号 | 逐步注入故障 |
| 5 | 节点重启后，`epoch` 加一并重新接管；租约过期但进程未重启时，`epoch` 不变 | 分别测试 |
| 6 | 同名节点启动时等待，原节点退出后加入；超过 30 秒则启动失败 | 启动两个相同 `node_id` 的实例 |
| 7 | 监听方按顺序调用；第二个监听方失败时，两个都收到 `onLost`，随后重试成功 | 单元测试 |
| 8 | ETCD 数据全部丢失后，按 Redis 恢复时间轮，`epoch` 大于 Redis 中的值；ETCD 恢复到旧备份时相同 | 停止全部节点，清空或回退 ETCD 后再启动 |
| 9 | Redis 不可用时当选，不创建也不修改时间轮；恢复后继续 | 集成测试 |
| 10 | `learn` 只接受更新的值，不触发监听方 | 单元测试 |
| 11 | 指标只由应当输出的节点输出，关闭后全部注销 | 记录登记和注销 |
| 12 | `hash_tag` 与 §6.2 的结果一致；256 个时间轮在三个分片上的数量，相差不超过平均值的 5% | 单元测试 |
| 13 | 注册、保存元数据、写入 `running` 和节点状态各失败一次后，都能继续完成 | 逐个注入故障 |
| 14 | 一条时间轮记录、`config/next_tw_id` 或 `ring` 无法解析时，新 Controller 仍为其他时间轮指定 Leader，不覆盖它；修复后恢复正常 | 新 Controller 分别在写入非法内容之前和之后启动；包括在任期内、创建和补回的过程中，以及 Redis 不可用时 |
| 15 | 任期内 ETCD 中的时间轮全部丢失时，不重新初始化；下次当选后按 Redis 补回 | 删除记录后等待，再重启节点 |

---

## 8. 边界

**不做**：

- Follower 的指定和优先接管、更换未能接管的 Leader、节点退出时的交接、多数节点未注册时的等待（10）；
- 均衡、增减时间轮（11）；
- `ring` 单独丢失、`controller` 或节点的注册信息无法解析时的自动恢复，需要人工处理；
- 管理接口（14）。

**允许修改的路径**：

```text
delaymesh-cluster/**
```

**需要停止并由维护者决定的情况**：需要在 ETCD 之外保存选举状态；需要让 Controller 直接操作消息。

---

## 9. 附加约束

- 计算应该做什么的代码没有副作用：输入是副本和当前时间，输出是要执行的写入。单元测试直接检查输出。
- 指标：当选时调用 `controllerElected`；`ETCD_CONNECTED` 从创建到关闭一直输出；`TIMEWHEELS` 只在担任 Controller 期间输出，每个 `lifecycle` 一个值，标签为小写。`leaderSwitched` 由 10 记录。
- 写入失败或结果不明时，不重复提交原来的写入，而是在副本更新后或 1 秒后重新计算。只等副本更新不够：写入没有生效时，副本不会再有变化。Controller 的写入由每 5 秒一次的检查重新计算。
- 改写记录时，保留没有修改的字段，包括 `follower` 和不认识的字段。
- `ClusterModule.close` 最多用 15 秒，包括 ETCD 不可用时。其中全部时间轮的通知共用 5 秒，不是每个 5 秒；期满仍有没有完成的，记录日志并继续关闭，不再对这些时间轮发出新的通知。
- 每次选举、指定 Leader 和角色变化都输出一条日志，包含 `tw_id`、`epoch`、原因和 Controller 的任期。

---

## 10. 交付物

- [ ] `ClusterModule`、`ClusterMembership`、`ClusterController`、`ClusterView` 的实现；
- [ ] 元数据核对、首次初始化和 `hash_tag` 的选择；
- [ ] 单元测试、多节点集成测试和故障注入测试；
- [ ] 模块的 `AGENTS.md`；
- [ ] `CHANGELOG.md` 中的变更说明。

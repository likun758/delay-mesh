# 迭代 04：存储插件（Redis）

> **里程碑**：M1 · **依赖**：02 · **执行方式**：`loop` · **最后更新**：2026-12-26
>
> key、原子操作和故障处理见[技术方案 §5](../../init/03-technical-design.md#5-存储)，接口和行为见[迭代 01 §5.3](01-domain-model.md#53-存储插件)。本文只补充实现需要的细节。

## 目录

- [1. 目标](#1-目标)
- [2. 设计说明](#2-设计说明)
- [3. 依赖](#3-依赖)
- [4. 功能与流程](#4-功能与流程)
  - [4.1 初始化](#41-初始化)
  - [4.2 `hash_tag` 的查找](#42-hash_tag-的查找)
  - [4.3 扫描时间桶](#43-扫描时间桶)
  - [4.4 异常情况](#44-异常情况)
- [5. 接口](#5-接口)
- [6. 数据与规则](#6-数据与规则)
  - [6.1 字段](#61-字段)
  - [6.2 脚本](#62-脚本)
  - [6.3 数值](#63-数值)
  - [6.4 连接参数](#64-连接参数)
- [7. 验收](#7-验收)
- [8. 边界](#8-边界)
- [9. 附加约束](#9-附加约束)
- [10. 交付物](#10-交付物)

---

## 1. 目标

用 Redis 实现 `StoragePlugin` 的全部方法。通过 01 的存储契约测试后，消息在进程重启后仍然存在，任期和投递权在多个进程之间生效。

对应 FR-1.8、FR-4、FR-6，以及 FR-2.4 的保留时间。

---

## 2. 设计说明

| 选择 | 理由 |
|---|---|
| 每个状态转换一个 Lua 脚本 | 内容、状态、时间桶和计数必须同时改变，见[技术方案 §5.2](../../init/03-technical-design.md#52-原子操作) |
| **断线重连后不重放命令** | Lettuce 默认会重新发送断线时未完成的命令，脚本可能执行两次：创建会得到"ID 已存在"，进而生成新 ID，产生两条消息；取得投递权会返回空，消息要等租约过期才能恢复 |
| 断线期间立即拒绝命令，不在客户端排队 | 排队的命令可能在调用方已经得到"失败"之后才执行 |
| 需要旧值才能确定 key 的脚本，先读取再核对 | 脚本访问的 key 必须全部传入，而时间桶由 `next_attempt_at` 决定。脚本发现值已改变时返回"需要重试"，插件重新读取，最多 3 次 |
| 只读主节点 | 从节点的数据可能滞后，刚提交的消息会查不到 |

---

## 3. 依赖

使用 01 的 `spi` 接口、`StoragePluginContract`，以及 02 的 `MinimalPathContract`。

允许新增以下依赖，版本都由 Spring Boot 管理，不另外声明：

| 依赖 | 用途 |
|---|---|
| `io.lettuce:lettuce-core` | Redis 客户端 |
| `tools.jackson.core:jackson-databind` | `msg` 和 `att` 的 JSON |
| `org.slf4j:slf4j-api` | 日志 |
| `org.testcontainers:testcontainers`、`testcontainers-junit-jupiter` | 只用于测试 |

产出 `com.delaymesh.storage.redis.RedisStoragePlugin`，有公开的无参数构造方法，通过 `META-INF/services/com.delaymesh.spi.storage.StoragePlugin` 注册，`type()` 为 `redis`，由 08 在 `server` 中加载。

---

## 4. 功能与流程

### 4.1 初始化

1. 按配置创建连接，`standalone`、`sentinel` 和 `cluster` 三种模式对上层没有区别；
2. 检查 Redis 版本不低于 5.0，否则启动失败，`init` 抛出 `IllegalStateException`；
3. 读取 `maxmemory-policy`，不是 `noeviction` 时输出告警，内容包含 `maxmemory-policy`。托管的 Redis 可能禁止 `CONFIG` 命令，此时只提示无法检查；
4. 加载全部脚本。执行时返回 `NOSCRIPT` 则改为发送脚本全文，例如 Redis 重启或主从切换之后。

**Redis 暂时连接不上时不算启动失败**，`init` 在 5 秒内返回，后台持续重连，期间的操作抛出 `StorageUnavailableException`。版本检查推迟到首次连接成功之后：检查通过前不执行任何操作，版本过低时记录错误日志，所有操作继续抛出 `StorageUnavailableException`。首次连接建立后检查失败时（例如连接又断开），立即再试一次，`init` 在上述 5 秒内等待它的结果：集群刚连接时偶尔会断开，否则 Redis 明明可用，启动后的第一批操作却会失败。

密码错误也不算启动失败：它可能在运行中修正，按 §4.4 处理。

配置缺失或无效时，`init` 抛出 `IllegalArgumentException`，信息中只写配置项的名称，不写它的值：

- `mode` 不是三种模式之一；
- `nodes` 为空，或者不是用逗号分隔的 `主机:端口`；`standalone` 模式只能有一个地址；
- `status-retention` 不是正整数，或超过 365 天。

`init` 失败时，抛出异常前释放已经创建的连接和线程。

`close` 释放全部连接和线程，可以重复调用，`init` 失败后也可以调用，Redis 不可用时也在 5 秒内返回。

### 4.2 `hash_tag` 的查找

`tw_id` 对应的 `hash_tag` 从 `meta` 中读取并缓存，创建后不变，因此缓存不会过期。缓存中没有时重新读取一次 `meta`，仍然没有则视为不存在（[迭代 01 §5.3](01-domain-model.md#53-存储插件)）。

**重新读取最多每秒一次，由所有线程共用。** 读取失败不计入，并按 §4.4 抛出异常，不能当作时间轮不存在：`StaleEpochException` 会使调用方停止该时间轮。限制的理由是，否则用随机的 `message_id` 查询，会使每个请求都读取整个 `meta`。

以下情况不受这个限制，也不计入：

- **`takeOver` 在缓存中没有时，每次都重新读取。** 时间轮可能刚由另一个节点创建，而本节点在这一秒内已经读取过；它只由选举触发，不会很频繁。
- `loadMeta` 每次都读取，结果放入缓存。

`saveTimeWheel` 不覆盖已有的 `hash_tag`，因此脚本返回**实际保存的值**，由它放入缓存，不能使用传入的值：两个节点使用不同的 `hash_tag` 时，会把消息写到不同的位置。

### 4.3 扫描时间桶

`scanPending` 按小时从早到晚，读取每个小时的 16 个分片。每个分片用 `ZRANGEBYSCORE` 分页，每页 1,000 条，以上一页最后的分数作为下一页的起点，并去掉重复的成员。

- **不使用偏移量翻页**：扫描期间有成员移出时，后面的成员会前移，从而被跳过。
- 整页的分数都相同时，把页的大小加倍，直到能够前进。
- 范围可能长达数天，其中大部分时间桶是空的，因此同一小时的 16 个分片用一次往返读取第一页。
- `scanPending` 只返回索引中的消息，不检查 `st` 是否还存在：已经过期的由 `claim` 清理。

`findInterrupted` 从 `inflight` 中按 `lease_until` 从早到晚读取。整个集群停机超过 7 天时，投递中的消息可能已经过期，只在 `inflight` 中留下成员。它们排在最前面，会挤占结果，还会使投递中的数量无法归零。因此：

- 发现 `st` 不存在时，用脚本 `forget` 移除该成员；脚本再次确认 `st` 不存在，避免与重新创建冲突；
- `limit` 只计算真正返回的条目，不足时继续读取，直到凑满或没有更多成员。

### 4.4 异常情况

| 情况 | 抛出 |
|---|---|
| 未连接、连接被拒绝、命令没有写到网络 | `StorageUnavailableException` |
| 命令已写出，之后超时或连接断开 | `StorageTimeoutException` |
| Redis 确认没有执行：`OOM`、`READONLY`、`LOADING`、`MASTERDOWN`、`CLUSTERDOWN`、`TRYAGAIN`、`BUSY`、`MISCONF`、`NOREPLICAS`、`NOAUTH`、`WRONGPASS`、`NOPERM` | `StorageUnavailableException` |
| 其他错误回复 | `StorageTimeoutException`：脚本中途出错时，前面的写入不会撤销 |
| 不能确定属于哪一种 | `StorageTimeoutException` |
| 脚本返回任期过期 | `StaleEpochException` |
| 连续 3 次返回"需要重试" | `StorageUnavailableException`，消息没有改变 |

由多次往返组成的操作，例如"先读取再执行脚本"，只要写入的那一步没有发出，就是 `StorageUnavailableException`。只读的操作没有副作用，两种异常都可以。

Redis 7 之前，脚本中的命令出错时，错误码不在开头，例如 `ERR Error running script (…): @user_script:3: -READONLY You can't write …`，`OOM` 则只有说明文字 `OOM command not allowed …`。判断时要同时识别这两种格式。

Cluster 模式下，Lettuce 在第一次使用某个节点时才建立连接；配合"断线期间立即拒绝命令"，第一条命令会失败。因此连接成功后要先连接全部主节点，拓扑变化后也是如此，不能让正常的集群返回 `StorageUnavailableException`。

Lettuce 的 `ClientOptions.replayFilter` 可以在保留自动重连的同时不重放命令。收到 `NOSCRIPT` 后改发脚本全文不属于重放，因为脚本确定没有执行。

主从切换期间可能连接到旧的主节点，它返回 `READONLY` 时应断开并重新获取主节点地址。

防火墙等设备可能丢弃一个连接的数据而不通知两端。操作系统要很久才会发现，期间这个连接上的命令全部超时，建立新连接却是正常的。因此命令超时后要替换所用的连接，三种模式和扫描连接都是如此：

- 普通命令超时一次就替换；扫描和 `recount` 可能只是数据较多，连续超时 2 次才替换；
- 两次替换至少间隔 500 毫秒。Redis 短暂停顿时，替换期间的命令返回 `StorageUnavailableException`，这是可以接受的；
- 被替换的连接上还没有结果的写入返回 `StorageTimeoutException`。

---

## 5. 接口

实现 `StoragePlugin` 的全部方法，不增加新的公开接口。`PluginContext.config()` 中使用以下配置：

| 键 | 默认值 | 对应的环境变量 |
|---|---|---|
| `mode` | `standalone` | `DELAYMESH_REDIS_MODE` |
| `nodes`：`主机:端口`，多个用逗号分隔；`sentinel` 模式下是 Sentinel 的地址 | 必填 | `DELAYMESH_REDIS_NODES` |
| `username`、`password`：只用于 Redis，不发送给 Sentinel | 空 | `DELAYMESH_REDIS_USERNAME`、`DELAYMESH_REDIS_PASSWORD` |
| `sentinel-master` | `mymaster` | `DELAYMESH_REDIS_SENTINEL_MASTER` |
| `status-retention`：毫秒 | `604800000` | `DELAYMESH_STATUS_RETENTION` |

---

## 6. 数据与规则

### 6.1 字段

`st` 的字段名使用[技术方案 §4.1](../../init/03-technical-design.md#41-领域模型) 中的名称，空值不写入，变为空时删除。`message_id` 已经在 key 中，不重复保存；`lease_until` 等三个投递字段只在投递中存在。`msg` 是 JSON，包含 `sink_type`、`sink_config` 和 Base64 编码的 `payload`。

`idem` 的字段是 `message_id`、`deliver_at` 和 `fingerprint`。`meta` 中，字段 `next_tw_id` 是下一个编号，其余字段名是 `tw_id`，值是它的 `hash_tag`。

`stat` 包含 `pending` 和 `latest_state_expiry`（所有消息中最晚的状态过期时间，包括未完成的消息，只增不减）；投递中的数量由 `ZCARD inflight` 得到，不单独计数。

`att` 的每一项是 JSON：`attempt`、`started_at`、`finished_at`、`result`（`success` / `retry` / `failed` / `interrupted`）、`error_code` 和 `error_summary`。新记录加在开头，只保留 20 条。成功的记录没有错误信息；中断的记录以恢复的时间作为 `finished_at`，开始时间和错误信息未知，不写入。

### 6.2 脚本

除 `reserve`、`replace`、`complete`、`saveTimeWheel` 和 `forget` 外，脚本都先检查任期，因此还访问 `epoch`；`forget` 不检查任期。

| 脚本 | 其他 key |
|---|---|
| `reserve`、`replace` | `idem` |
| `create` | `msg`、`st`、新的 `bkt`、`stat` |
| `claim` | `msg`、`st`、原来的 `bkt`、`inflight`、`stat` |
| `complete` | `msg`、`st`、`att`、`inflight`、新的 `bkt` 或 `failed`、`stat` |
| `recover` | `msg`、`st`、`att`、`inflight`、新的 `bkt`、`stat` |
| `cancel` | `msg`、`st`、`att`、原来的 `bkt`、`stat` |
| `redeliver` | `msg`、`st`、`att`、`failed`、新的 `bkt`、`stat` |
| `forget` | `inflight`、`st` |
| `takeOver` | — |
| `recount` | `stat`、范围内的全部 `bkt`（只读） |
| `saveTimeWheel` | `meta` |

`claim` 发现 `st` 或 `msg` 已经过期时，从时间桶中移除该成员、减少 `pending` 并返回空，插件记录告警，包含 `message_id`。`st` 已经过期时，不再知道 `next_attempt_at`，但时间桶可以推算出来：`st` 在 `next_attempt_at` + 7 天时过期，时间桶在该小时结束 + 7 天时过期，因此只可能是"当前时间 - 7 天"所在的小时。

`recount` 在一个脚本中检查任期，用 `ZCARD` 读取从"当前时间 - 7 天"到"`latest_state_expiry` - 7 天"所在小时的全部时间桶，并写入总数。范围之外不可能有未完成的消息，不需要用 `SCAN` 查找。

- **读取和写入不能分开**：两者之间创建或取得的消息已经改变了 `pending`，再写入旧的总数，`pending` 就会一直偏差到下一次 `recount`，即一天后或更换 Leader 时。偏大时，退役的时间轮会推迟删除。
- 脚本使用的 key 必须事先给出，因此插件先读取 `latest_state_expiry` 来确定范围。脚本发现它已经超出这个范围时不写入，插件重新确定范围再执行，最多 5 次，之后抛出 `StorageUnavailableException`。
- 脚本执行期间 Redis 不处理其他命令。key 最多约 (30 + 状态保留天数) × 384 个：默认保留 7 天时约 1.4 万个，实测约 4 毫秒；保留 365 天时约 15 万个，实测约 50 毫秒。它只在接管后、每天和删除时间轮前对每个时间轮执行，通常各一次；时间轮还不能删除时，每分钟重试一次。因此可以接受。

### 6.3 数值

- `shard = murmur3_32(message_id) % 16`，种子为 0，输入为 UTF-8 字节，结果按无符号整数处理：

| `message_id` | 哈希值 | 分片 |
|---|---|---|
| `1-1` | `0x7ce849a0` | 0 |
| `12-7312094817263616` | `0x62cc34ca` | 10 |
| `7-7312094817263617` | `0x7101fb24` | 4 |
| `40-9223372036854775807` | `0x5aa18608` | 8 |

- **写入 `epoch` 时使用传入的字符串**，不使用 Lua 的数字。Lua 会把 `9007199254740991` 转换为 `9.007199254741e+15`，时间轮的永久关闭因此失效。
- **每个操作都把涉及的 key 更新到新的过期时间**，包括新的时间桶，并用新的状态过期时间更新 `latest_state_expiry`：它偏小时，`recount` 会漏掉消息，时间轮也可能被提前删除。
- `deliver_at` + 7 天不晚于当前时间的消息不能创建（[迭代 01 §6.3](01-domain-model.md#63-保留时间)）。检查的顺序是 `epoch`、消息是否存在、到期时间，因此这项检查在脚本中进行。`PEXPIREAT` 收到过去的时间会立即删除 key。
- 过期时间都用 `PEXPIREAT` 设置绝对时间，由插件的时钟计算。`failed` 等由多条消息共用的 key，只在新的过期时间更晚时才更新；Redis 5 没有对应的选项，在脚本中比较。

### 6.4 连接参数

| 项 | 值 |
|---|---|
| 命令时限 | 1 秒 |
| 建立连接的时限 | 1 秒 |
| 重连间隔 | 100 毫秒开始，加倍，最长 1 秒（08 要求恢复后 3 秒内就绪） |
| Cluster 拓扑刷新 | 每 30 秒一次，遇到 `MOVED` 或断线时立即刷新 |

扫描和 `recount` 使用单独的连接，避免大量读取拖慢提交和投递；其余操作使用同一个连接（Cluster 模式下是每个主节点一个）。

---

## 7. 验收

**最可能出错的情况**：

- 重连后重放命令，创建或取得投递权执行两次；
- Lua 把大整数转换为科学计数法；
- 翻页时遗漏分数相同的消息，或扫描期间移出成员造成遗漏；
- `claim` 移出时间桶后没有更新计数，待投递数只增不减；
- 状态过期时间在取消、重试或重新投递后没有同步更新到 `msg`、`st` 和 `att`；
- 使用了传入的 `hash_tag`，而不是实际保存的值；
- `inflight` 中残留的成员挡住了真正需要恢复的投递；
- 只在单实例上测试，Cluster 模式下出现 `CROSSSLOT`。

运行 `./scripts/verify.sh 04`：

| 编号 | 验收项 | 判定方式 |
|---|---|---|
| 1 | 通过 `StoragePluginContract` 的全部场景 | 分别在 Redis 5.0 单实例、最新稳定版单实例和三主 Cluster 上运行 |
| 2 | 通过 `MinimalPathContract` | 用 Redis 替换存储环节，在三种模式上运行 |
| 3 | 命令最多执行一次 | 用 TCP 代理在响应返回前断开连接，重复 200 次，重连后检查每条消息和计数；Cluster 模式重复 50 次 |
| 4 | §4.4 的异常分类正确 | 停止 Redis、暂停进程、设置内存上限、切换为从节点，各一个用例；Sentinel 和 Cluster 主从切换后能够继续写入 |
| 5 | 脚本只访问传入的 key；key、字段和过期时间符合技术方案 §5.1 和本文 §6.1 | 用 `MONITOR` 对照每个脚本声明的和实际访问的 key，在 Cluster 上运行全部脚本，并直接读取 Redis |
| 6 | 分片计算符合 §6.3 | 对照测试 |
| 7 | 50 个线程持续提交、取消、投递和重试 1 分钟后，时间桶、`inflight`、状态和计数一致 | 扫描测试实例中的全部 key 并核对 |
| 8 | 扫描不遗漏：某一毫秒有 5,000 条消息，扫描期间有其他消息被取消 | 核对返回的集合 |
| 9 | Redis 重启后自动恢复，脚本重新加载；`close` 和失败的 `init` 不留下连接和线程 | 重启后继续执行操作；重复打开和关闭，比较线程和 `CLIENT LIST` |
| 10 | 命令统计中没有 `KEYS` 和 `SCAN`；日志和异常中没有密码、payload 和 `sink_config` | 运行时记录并搜索，包括 Redis 停止和暂停期间的操作 |

过期用例覆盖 `expiryTestStart`，返回"当前时间 - `lifetime` + 2 秒"，使 key 的过期时刻落在真实时间约 2 秒之后；并覆盖 `awaitExpiry`，等到该时刻之后再返回。

---

## 8. 边界

**不做**：消息列表的索引，以及投递记录的查询接口（14）；其他存储插件；Redis 自身的高可用。

**允许修改的路径**：

```text
delaymesh-storage-redis/**
```

**需要停止并由维护者决定的情况**：

- 契约测试无法在 Redis 上满足，需要修改 `StoragePlugin`；
- 需要改变技术方案 §5.1 的 key 结构。

---

## 9. 附加约束

- 每个脚本是一个独立的 `.lua` 文件，开头注明 `KEYS`、`ARGV` 和返回值。
- 脚本中不使用循环处理数量不确定的数据，不调用 `TIME`。
- 所有 key 由一个类生成，其他代码不拼接 key。
- `password` 不出现在 `toString()`、日志和异常信息中。

---

## 10. 交付物

- [ ] `RedisStoragePlugin`、Lua 脚本和 `ServiceLoader` 注册；
- [ ] 三种模式的连接、重连和异常分类；
- [ ] 契约测试、最小链路测试和故障测试；
- [ ] 模块的 `AGENTS.md`；
- [ ] `CHANGELOG.md` 中的变更说明。

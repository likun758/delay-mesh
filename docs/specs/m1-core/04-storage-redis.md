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

使用 01 的 `spi` 接口、`StoragePluginContract`，以及 02 的 `MinimalPathContract`。客户端使用 Lettuce。

产出 `RedisStoragePlugin`，通过 `META-INF/services/com.delaymesh.spi.storage.StoragePlugin` 注册，`type()` 为 `redis`，由 08 在 `server` 中加载。

---

## 4. 功能与流程

### 4.1 初始化

1. 按配置创建连接，`standalone`、`sentinel` 和 `cluster` 三种模式对上层没有区别；
2. 检查 Redis 版本不低于 5.0，否则启动失败；
3. 读取 `maxmemory-policy`，不是 `noeviction` 时输出告警。托管的 Redis 可能禁止 `CONFIG` 命令，此时只提示无法检查；
4. 加载全部脚本。执行时返回 `NOSCRIPT` 则改为发送脚本全文，例如 Redis 重启或主从切换之后。

Redis 暂时连接不上时不算启动失败，后台持续重连。

### 4.2 `hash_tag` 的查找

`tw_id` 对应的 `hash_tag` 从 `meta` 中读取并缓存，创建后不变，因此缓存不会过期。缓存中没有时重新读取一次 `meta`，仍然没有则视为不存在（[迭代 01 §5.3](01-domain-model.md#53-存储插件)）。

**重新读取最多每秒一次。** 否则用随机的 `message_id` 查询，会使每个请求都读取整个 `meta`。

### 4.3 扫描时间桶

`scanPending` 按小时从早到晚，读取每个小时的 16 个分片。每个分片用 `ZRANGEBYSCORE` 分页，每页 1,000 条，以上一页最后的分数作为下一页的起点，并去掉重复的成员。

- **不使用偏移量翻页**：扫描期间有成员移出时，后面的成员会前移，从而被跳过。
- 整页的分数都相同时，把页的大小加倍，直到能够前进。

### 4.4 异常情况

| 情况 | 抛出 |
|---|---|
| 未连接、连接被拒绝、命令没有写到网络 | `StorageUnavailableException` |
| 命令已写出，之后超时或连接断开 | `StorageTimeoutException` |
| `OOM`、`READONLY`、`LOADING`、`MASTERDOWN`、`CLUSTERDOWN`、`TRYAGAIN` | `StorageUnavailableException`，Redis 确认没有执行 |
| 脚本返回任期过期 | `StaleEpochException` |

主从切换期间可能连接到旧的主节点，它返回 `READONLY` 时应断开并重新获取主节点地址。

---

## 5. 接口

实现 `StoragePlugin` 的全部方法，不增加新的公开接口。`PluginContext.config()` 中使用以下配置：

| 键 | 默认值 | 对应的环境变量 |
|---|---|---|
| `mode` | `standalone` | `DELAYMESH_REDIS_MODE` |
| `nodes` | 必填 | `DELAYMESH_REDIS_NODES` |
| `username`、`password` | 空 | `DELAYMESH_REDIS_USERNAME`、`DELAYMESH_REDIS_PASSWORD` |
| `sentinel-master` | `mymaster` | `DELAYMESH_REDIS_SENTINEL_MASTER` |
| `status-retention` | `604800000` | `DELAYMESH_STATUS_RETENTION` |

---

## 6. 数据与规则

### 6.1 字段

`st` 的字段名使用[技术方案 §4.1](../../init/03-technical-design.md#41-领域模型) 中的名称，空值不写入。`msg` 是 JSON，包含 `sink_type`、`sink_config` 和 Base64 编码的 `payload`。

`stat` 包含 `pending` 和 `latest_state_expiry`；投递中的数量由 `ZCARD inflight` 得到，不单独计数。

`att` 的每一项是 JSON：`attempt`、`started_at`、`finished_at`、`result`（`success` / `retry` / `failed` / `interrupted`）、`error_code` 和 `error_summary`。新记录加在开头，只保留 20 条。

### 6.2 脚本

除 `reserve` 和 `replace` 外，脚本都访问 `epoch`；除 `complete` 外，都先检查任期。

| 脚本 | 其他 key |
|---|---|
| `reserve`、`replace` | `idem` |
| `create` | `msg`、`st`、新的 `bkt`、`stat` |
| `claim` | `msg`、`st`、原来的 `bkt`、`inflight`、`stat` |
| `complete` | `msg`、`st`、`att`、`inflight`、新的 `bkt` 或 `failed`、`stat` |
| `recover` | `msg`、`st`、`att`、`inflight`、新的 `bkt`、`stat` |
| `cancel` | `msg`、`st`、`att`、原来的 `bkt`、`stat` |
| `redeliver` | `msg`、`st`、`att`、`failed`、新的 `bkt`、`stat` |
| `takeOver` | — |

`claim` 发现 `st` 或 `msg` 已经过期时，从时间桶中移除该成员并返回空，插件记录告警。

### 6.3 数值

- `shard = murmur3_32(message_id) % 16`，种子为 0，输入为 UTF-8 字节，结果按无符号整数处理：

| `message_id` | 哈希值 | 分片 |
|---|---|---|
| `1-1` | `0x7ce849a0` | 0 |
| `12-7312094817263616` | `0x62cc34ca` | 10 |
| `7-7312094817263617` | `0x7101fb24` | 4 |
| `40-9223372036854775807` | `0x5aa18608` | 8 |

- **写入 `epoch` 时使用传入的字符串**，不使用 Lua 的数字。Lua 会把 `9007199254740991` 转换为 `9.007199254741e+15`，时间轮的永久关闭因此失效。
- 过期时间都用 `PEXPIREAT` 设置绝对时间，由插件的时钟计算。`failed` 等由多条消息共用的 key，只在新的过期时间更晚时才更新；Redis 5 没有对应的选项，在脚本中比较。

### 6.4 连接参数

| 项 | 值 |
|---|---|
| 命令时限 | 1 秒 |
| 建立连接的时限 | 1 秒 |
| 重连间隔 | 100 毫秒开始，加倍，最长 2 秒 |
| Cluster 拓扑刷新 | 每 30 秒一次，遇到 `MOVED` 或断线时立即刷新 |

扫描和 `recount` 使用单独的连接，避免大量读取拖慢提交和投递。

---

## 7. 验收

**最可能出错的情况**：

- 重连后重放命令，创建或取得投递权执行两次；
- Lua 把大整数转换为科学计数法；
- 翻页时遗漏分数相同的消息，或扫描期间移出成员造成遗漏；
- `claim` 移出时间桶后没有更新计数，待投递数只增不减；
- 状态过期时间在取消、重试或重新投递后没有同步更新到 `msg`、`st` 和 `att`；
- 只在单实例上测试，Cluster 模式下出现 `CROSSSLOT`。

运行 `./scripts/verify.sh 04`：

| 编号 | 验收项 | 判定方式 |
|---|---|---|
| 1 | 通过 `StoragePluginContract` 的全部场景 | 分别在 Redis 5.0 单实例、最新稳定版单实例和三主 Cluster 上运行 |
| 2 | 通过 `MinimalPathContract` | 用 Redis 替换存储环节 |
| 3 | 命令最多执行一次 | 用 TCP 代理在响应返回前断开连接，重复 200 次，重连后检查每条消息和计数 |
| 4 | §4.4 的异常分类正确 | 停止 Redis、暂停进程、设置内存上限、切换为从节点，各一个用例 |
| 5 | 脚本只访问传入的 key | 检查脚本源码中的 `redis.call` 参数，并在 Cluster 上运行全部脚本 |
| 6 | 分片计算符合 §6.3 | 对照测试 |
| 7 | 50 个线程持续提交、取消、投递和重试 1 分钟后，时间桶、`inflight`、状态和计数一致 | 扫描测试实例中的全部 key 并核对 |
| 8 | 扫描不遗漏：某一毫秒有 5,000 条消息，扫描期间有其他消息被取消 | 核对返回的集合 |
| 9 | Redis 重启后自动恢复，脚本重新加载 | 重启后继续执行操作 |
| 10 | `MONITOR` 中没有 `KEYS` 和 `SCAN`；日志中没有密码、payload 和 `sink_config` | 运行全部测试时记录并搜索 |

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

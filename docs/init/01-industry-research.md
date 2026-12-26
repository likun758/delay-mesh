# DelayMesh 行业调研

> **状态**：Draft · **适用版本**：1.0 · **最后更新**：2026-12-25
>
> 本文回答三个问题：延时投递为什么值得单独解决，现有方案各自的边界在哪里，DelayMesh 应该占据什么位置。功能范围见[需求文档](02-requirements.md)，设计取舍见[技术方案](03-technical-design.md)，开发方式见[开发流程与 AI 协作指引](04-ai-development-guide.md)。
>
> 第三方产品的能力与维护状态核对于 2026-12，之后可能变化，请以各项目官方文档为准。

## 目录

- [1. 问题定义](#1-问题定义)
  - [1.1 典型场景](#11-典型场景)
  - [1.2 共同的抽象](#12-共同的抽象)
  - [1.3 难点](#13-难点)
- [2. 现有方案](#2-现有方案)
  - [2.1 数据库轮询](#21-数据库轮询)
  - [2.2 Redis 延时队列与 SDK](#22-redis-延时队列与-sdk)
  - [2.3 消息中间件的延时能力](#23-消息中间件的延时能力)
  - [2.4 任务队列与调度平台](#24-任务队列与调度平台)
  - [2.5 云厂商托管服务](#25-云厂商托管服务)
  - [2.6 独立延时服务](#26-独立延时服务)
- [3. 横向比较](#3-横向比较)
- [4. 实现思路的取舍](#4-实现思路的取舍)
  - [4.1 调度结构](#41-调度结构)
  - [4.2 参考设计：QMQ 的两层时间轮](#42-参考设计qmq-的两层时间轮)
  - [4.3 DelayMesh 的选择](#43-delaymesh-的选择)
- [5. DelayMesh 的定位](#5-delaymesh-的定位)
  - [5.1 什么时候不该用 DelayMesh](#51-什么时候不该用-delaymesh)
- [6. 对产品设计的结论](#6-对产品设计的结论)
- [附录 A：术语](#附录-a术语)
- [附录 B：参考资料](#附录-b参考资料)

---

## 1. 问题定义

### 1.1 典型场景

| 领域 | 场景 | 主要要求 |
|---|---|---|
| 交易 | 订单超时未支付自动取消、退款超时确认、拼团到点结算 | 秒级精度，不能丢 |
| 通知 | 定时推送、优惠券到期提醒、注册后第 N 天触达 | 消息量大，到期时间集中 |
| 系统集成 | 失败后延迟重试、对账延时触发、审批超时流转 | 可靠，可查询、可取消 |
| 风控与运维 | 观察期结束后处理、设备离线延时告警、灰度回滚检查 | 可追溯，下游能幂等处理 |

### 1.2 共同的抽象

这些场景表面不同，本质是同一件事：**把一条消息可靠地保存到指定时刻，再投递到目标系统。**

![延时投递的问题空间](images/research-problem-space.svg)

消息在运行时由业务代码产生，每条消息的到期时间、内容和目标都不同。这是延时投递与定时任务的根本区别：定时任务是预先定义、按规则重复触发的。

### 1.3 难点

难的不是"等待 N 秒"，单机定时器就能做到。难的是同时满足以下要求：

- **可靠**：等待可能长达数周，期间节点重启、宕机、扩缩容都不能丢消息。
- **准时**：常规负载下达到秒级精度；大量消息集中到期、超出投递能力时有序排队，不丢失，延迟可观测。
- **可积压**：等待中的消息可达百万级以上，内存和存储开销必须可控。
- **下游多样**：目标可能是 HTTP 接口、Kafka 或其他系统，失败后需要重试。
- **可运维**：能查询、取消、监控，能定位某条消息为什么没有送达。

---

## 2. 现有方案

### 2.1 数据库轮询

在业务表中保存到期时间和状态，由定时任务扫描到期记录。

- **优势**：不引入新依赖；到期记录可以与业务数据在同一事务中写入，不会出现"业务成功但延时任务漏建"。这是独立服务都不具备的。
- **边界**：精度受扫描周期限制；数据量增长后，扫描和索引维护会给数据库带来压力；多实例抢占、重试和故障恢复都要自己实现，最终会演变成一套调度系统。

### 2.2 Redis 延时队列与 SDK

代表项目有 Redisson、[HDT3213/delayqueue](https://github.com/HDT3213/delayqueue)（Go）。常见做法是用 ZSet 保存消息索引，以到期时间为 score，由客户端取出到期消息。

- **优势**：接入快，适合单一语言团队的局部需求。
- **边界**：
  - 消息集中在少数 ZSet 中，容易形成大 Key 和热点；分片能缓解，但会引入路由和跨分片扫描。
  - 调度逻辑运行在业务进程里，升级、监控和跨语言支持都要由各业务方分别承担。
  - 延时数据与业务数据共用 Redis 时会互相影响，运维责任不清。
- **现状**：Redisson 已将开源的 `RDelayedQueue` 标记为弃用，推荐的替代品 [Reliable Queue](https://redisson.pro/blog/all-about-reliable-queue-for-valkey-and-redis.html) 只在商业版中提供。

### 2.3 消息中间件的延时能力

| 中间件 | 延时能力 | 限制 |
|---|---|---|
| RocketMQ 4.x | 18 个固定延时等级，最长 2 小时 | 不支持任意时间 |
| RocketMQ 5.x | [任意时间的延时消息](https://rocketmq.apache.org/docs/featureBehavior/02delaymessage/)，默认粒度 1 秒 | 默认最长 24 小时 |
| Pulsar | 原生支持 `deliverAfter` / `deliverAt` | 只对 Shared 和 Key_Shared 订阅生效 |
| RabbitMQ | 4.4 起，[quorum queue 原生支持指定投递时间](https://www.rabbitmq.com/blog/2026/10/20/rabbitmq-4.4-release)；更早的版本使用 TTL 加死信队列 | 需要升级到 4.4；此前常用的[延时消息插件](https://github.com/rabbitmq/rabbitmq-delayed-message-exchange)已停止维护 |
| NATS | 2.12 起，[JetStream 支持延时消息](https://docs.nats.io/release-notes/whats_new/whats_new_212) | 需要在 stream 上开启；只在 NATS 内部投递 |
| Kafka | 无原生能力；[KIP-1277](https://cwiki.apache.org/confluence/display/KAFKA/KIP-1277:+Support+Delayed+Message+in+Kafka) 提出了短时延方案，核对时仍处于讨论阶段 | 需要外部调度服务，或按延时档位建立多个 topic |

- **优势**：已经统一使用某种中间件时，直接用它的延时能力最经济。
- **边界**：延时能力绑定在特定中间件上，消费方必须接入它的客户端。HTTP 回调、其他 MQ 等下游还需要额外桥接。

### 2.4 任务队列与调度平台

| 类别 | 代表项目 | 解决的问题 |
|---|---|---|
| 任务队列 | BullMQ、Celery、Sidekiq | 把任务分发给 worker 执行，延时是附带功能 |
| 调度平台 | XXL-JOB、PowerJob、Quartz | 按 cron 或固定间隔触发预先定义的任务 |
| 应用运行时 | [Dapr Jobs](https://docs.dapr.io/reference/api/jobs_api/) | 通过 API 提交一次性或周期任务，到期后触发使用 Dapr 的应用；任务保存在 ETCD 中 |

- **优势**：擅长 worker 管理、周期任务和任务编排。
- **边界**：关注点是"什么时候执行一段代码"，任务与代码、执行器、特定语言或运行时绑定。以 Dapr 为例，它[保证任务不会提前触发，但不保证延后的上限](https://docs.dapr.io/developing-applications/building-blocks/jobs/jobs-overview/)。延时投递关注的是"什么时候把一份数据交给目标系统"，不关心下游如何处理。两者可以组合：到期后由延时投递触发，再由任务队列执行。

### 2.5 云厂商托管服务

| 服务 | 能力 | 限制 |
|---|---|---|
| [Amazon EventBridge Scheduler](https://docs.aws.amazon.com/scheduler/latest/UserGuide/what-is-scheduler.html) | 一次性和周期调度，可调用 270 多种 AWS 服务，内置重试 | 目标以 AWS 服务为主，绑定 AWS |
| [Google Cloud Tasks](https://cloud.google.com/tasks/docs/quotas) | 可指定执行时间的 HTTP 任务，最长 30 天 | 绑定 Google Cloud |

- **优势**：免运维，弹性好，适合已深度使用该云平台的团队。
- **边界**：无法私有部署；多云和混合云环境需要维护多套方案。

### 2.6 独立延时服务

| 项目 | 设计特点 | 边界 |
|---|---|---|
| [lmstfy](https://github.com/bitleak/lmstfy) | HTTP API，数据保存在 Redis，支持秒级延时、重试和死信；仍在维护 | 消费方主动拉取并确认消息，不会投递到 HTTP 接口或 Kafka |
| [Airbnb Dynein](https://github.com/airbnb/dynein) | 调度与队列分离 | 依赖 AWS SQS 和 DynamoDB；仓库已归档 |
| [Netflix Dyno-queues](https://github.com/Netflix/dyno-queues) | 基于 Dynomite 的延时与优先级队列 | 依赖 Dynomite；形态是客户端库，不是服务 |
| [滴滴 DDMQ](https://github.com/didi/DDMQ)（Chronos 模块） | 用 RocksDB 存储延时消息，精确到秒 | 是 DDMQ 的一个模块，需随整套系统部署；仓库已归档 |

这些项目证明了把存储和调度从业务应用中抽离出来是可行的。其中 **lmstfy 与 DelayMesh 最接近**，主要区别在投递方式：lmstfy 是延时任务队列，下游需要运行消费者来拉取；DelayMesh 主动投递，下游只需提供 HTTP 接口或 Kafka topic。其余项目依赖各自公司的基础设施，难以直接移植，两个已经停止维护。

---

## 3. 横向比较

| 方案 | 接入成本 | 跨语言 | 下游多样性 | 私有部署 | 可靠性由谁负责 | 适合场景 |
|---|---|---|---|---|---|---|
| 数据库轮询 | 低 | 中 | 低 | 支持 | 业务团队 | 消息量小、场景单一 |
| Redis / SDK | 低 | 低 | 中 | 支持 | 业务团队 | 单一语言、局部使用 |
| MQ 延时能力 | 中 | 中 | 低 | 支持 | MQ 平台团队 | 已统一消息中间件 |
| 任务队列 / 调度平台 | 中 | 中 | 中 | 支持 | 平台团队 | 执行代码、周期任务 |
| 云托管服务 | 低 | 高 | 中 | 不支持 | 云厂商 | 应用全部在同一朵云上 |
| 独立延时服务 | 中 | 高 | 取决于是否主动投递 | 支持 | 平台团队 | 多团队、多语言、多种下游 |

没有绝对最优的方案，选择取决于已有基础设施、消息规模、下游类型和私有化要求。

---

## 4. 实现思路的取舍

### 4.1 调度结构

| 结构 | 插入 / 取消 | 优点 | 代价 |
|---|---|---|---|
| 数据库索引扫描 | O(log n) | 天然持久化 | 精度受扫描周期限制，扫描给数据库带来压力 |
| Redis ZSet | O(log n) | 实现简单，自带持久化 | 大 Key 和热点 |
| 最小堆 | O(log n) | 取最近到期的消息很快 | 消息多时插入和取消变慢 |
| 固定档位 | O(1) | 实现简单，顺序消费即可 | 不支持任意时间 |
| 时间轮 | O(1) | 插入、取消和触发的开销稳定 | 本身不持久化，重启后需要重建 |

### 4.2 参考设计：QMQ 的两层时间轮

[去哪儿网 QMQ](https://github.com/qunarcorp/qmq/blob/master/docs/cn/arch.md) 用两层时间轮解决大跨度延时问题：

- **磁盘层**：每小时一个文件，默认支持 2 年内的任意时间。
- **内存层**：以 500 毫秒为刻度，只加载即将到期的那个小时的消息索引。

它有三点值得借鉴：

1. **存储与调度分离**：完整消息留在持久层，内存只保存索引。
2. **按到期时间分桶**：恢复时只需读取相关的时间段，不必扫描全部数据。
3. **只加载近期的索引**：内存占用取决于近期到期的消息数，与总积压量无关。

### 4.3 DelayMesh 的选择

**Redis 保存消息，内存时间轮负责调度，并且只加载近期到期的索引。** 时间轮随时可以从 Redis 重建，因此不承担可靠性责任；**消息是否会丢，取决于 Redis 的持久化和高可用配置**。

这个选择有明确的代价：

- **需要同时运维 Redis 和 ETCD。** 前者保存消息，后者负责集群协调。
- **所有未到期的消息都占用 Redis 内存。** 粗略估算，100 万条消息，每条 payload 1 KB 时约占 2 GB，每条 64 KB 时约占 85 GB，还不包括 Redis 副本。
- **Redis 主从复制是异步的。** 主节点故障时，最近写入的少量消息可能丢失。
- **实现上** 需要处理重建、时钟偏差和故障切换，并避免大 Key。

具体设计见[技术方案](03-technical-design.md)。

---

## 5. DelayMesh 的定位

![现有方案的边界与 DelayMesh 的定位](images/research-positioning.svg)

延时能力本身并不稀缺，已经有不少成熟的选择。DelayMesh 的差异在于两点：**主动投递到 HTTP 和 Kafka 等不同下游，以及内置多节点自动故障切换**。它还需要同时具备以下特性：

- 独立服务，不绑定特定的 MQ、云厂商或编程语言；
- 提供 HTTP API，任何语言都能提交、查询和取消消息；
- 投递目标以插件扩展；
- 可私有部署，并内置可观测能力；
- 只做延时投递，不扩展为消息队列或任务平台。

在本次调研的项目中，没有一个同时满足以上全部条件。调研范围有限，发现遗漏欢迎提交 Issue。

**DelayMesh 的定位：可私有部署的开源分布式延时投递服务。**

### 5.1 什么时候不该用 DelayMesh

| 情况 | 更合适的选择 |
|---|---|
| 已统一使用某种 MQ，且它的延时能力满足需要 | 直接使用该 MQ |
| 只有少量延时记录，分钟级精度即可 | 数据库轮询 |
| 需要执行代码、编排 DAG 或使用 cron | 任务队列、调度平台或工作流引擎 |
| 应用全部在同一朵公有云上，并接受绑定 | 云厂商托管服务 |
| 下游愿意运行消费者主动拉取，且只依赖 Redis | lmstfy |
| 延时任务必须与业务数据在同一事务中写入 | 数据库轮询；或用事务消息表记录，再用幂等键提交给 DelayMesh |
| 不愿意运维 Redis 和 ETCD | MQ 的延时能力或云厂商托管服务 |
| 大量接近 64 KB 的消息需要积压数周 | 把内容存放在对象存储中，延时消息只携带引用 |

DelayMesh 的价值在于：多个业务、多种语言、多种下游都需要延时投递，并希望由一套统一的基础设施负责可靠性和运维。

---

## 6. 对产品设计的结论

| # | 结论 | 依据 |
|---|---|---|
| 1 | 对外提供 HTTP API，不要求业务方引入 SDK | §2.2 |
| 2 | 投递目标插件化，1.0 内置 HTTP 和 Kafka | §2.3、§2.5 |
| 3 | 消息先持久化再确认，节点重启后可以恢复；可靠性的前提是 Redis 正确配置 | §1.3、§4.3 |
| 4 | 用内存时间轮调度，只加载近期的消息，支持 1 秒到 30 天的延时 | §4 |
| 5 | 从 1.0 开始支持多节点和自动故障切换 | §1.3 |
| 6 | 保证至少一次投递，下游用 `message_id` 去重 | §1.3 |
| 7 | 支持幂等提交，业务方可以在提交失败后安全重试 | §2.1 |
| 8 | 提供按 ID 查询、取消和管理台，能定位消息未送达的原因 | §1.3 |
| 9 | 不做 MQ、任务调度平台或工作流引擎 | §2.4 |

这些结论是[需求文档](02-requirements.md)的输入。

---

## 附录 A：术语

| 术语 | 含义 |
|---|---|
| 延时投递 | 把消息保存到指定时刻，再投递到目标系统 |
| 时间轮 | 由环形槽位和指针组成的调度结构，插入、取消和触发的时间复杂度为 O(1) |
| 大 Key | Redis 中元素过多或体积过大的单个 key，操作它可能阻塞实例 |
| 至少一次 | 消息不会丢，但可能重复投递的语义 |
| Sink | DelayMesh 对投递目标类型的称呼，如 HTTP、Kafka |

## 附录 B：参考资料

**消息中间件**

- [Apache RocketMQ：Delay Message](https://rocketmq.apache.org/docs/featureBehavior/02delaymessage/)
- [Apache Pulsar：Messaging](https://pulsar.apache.org/docs/next/concepts-messaging/)
- [RabbitMQ 4.4 发布说明](https://www.rabbitmq.com/blog/2026/10/20/rabbitmq-4.4-release)
- [RabbitMQ Delayed Message Plugin](https://github.com/rabbitmq/rabbitmq-delayed-message-exchange)
- [Kafka KIP-1277：Support Delayed Message in Kafka](https://cwiki.apache.org/confluence/display/KAFKA/KIP-1277:+Support+Delayed+Message+in+Kafka)
- [NATS 2.12：What's New](https://docs.nats.io/release-notes/whats_new/whats_new_212)
- [QMQ 架构概览](https://github.com/qunarcorp/qmq/blob/master/docs/cn/arch.md)

**SDK、任务队列与调度平台**

- [Redisson](https://github.com/redisson/redisson)
- [HDT3213/delayqueue](https://github.com/HDT3213/delayqueue)
- [BullMQ](https://github.com/taskforcesh/bullmq)
- [Celery](https://github.com/celery/celery)
- [Sidekiq](https://github.com/sidekiq/sidekiq)
- [XXL-JOB](https://github.com/xuxueli/xxl-job)
- [Dapr：Jobs overview](https://docs.dapr.io/developing-applications/building-blocks/jobs/jobs-overview/)

**云服务**

- [Amazon EventBridge Scheduler](https://docs.aws.amazon.com/scheduler/latest/UserGuide/what-is-scheduler.html)
- [Google Cloud Tasks 配额与限制](https://cloud.google.com/tasks/docs/quotas)

**独立延时服务**

- [lmstfy](https://github.com/bitleak/lmstfy)
- [Airbnb Dynein](https://github.com/airbnb/dynein)
- [Netflix Dyno-queues](https://github.com/Netflix/dyno-queues)
- [滴滴 DDMQ](https://github.com/didi/DDMQ)

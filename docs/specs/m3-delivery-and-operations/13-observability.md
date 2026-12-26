# 迭代 13：可观测

> **里程碑**：M3 · **依赖**：12 · **执行方式**：`loop` · **最后更新**：2026-12-26
>
> 指标、日志和链路追踪的设计见[技术方案 §13](../../init/03-technical-design.md#13-可观测)。

## 目录

- [1. 目标](#1-目标)
- [2. 设计说明](#2-设计说明)
- [3. 依赖](#3-依赖)
- [4. 功能与流程](#4-功能与流程)
  - [4.1 链路上下文的传递](#41-链路上下文的传递)
  - [4.2 日志](#42-日志)
  - [4.3 导出失败](#43-导出失败)
- [5. 接口](#5-接口)
- [6. 数据与规则](#6-数据与规则)
  - [6.1 直方图的边界（秒）](#61-直方图的边界秒)
  - [6.2 标签](#62-标签)
  - [6.3 告警示例](#63-告警示例)
- [7. 验收](#7-验收)
- [8. 边界](#8-边界)
- [9. 附加约束](#9-附加约束)
- [10. 交付物](#10-交付物)

---

## 1. 目标

运维人员可以用指标判断系统是否正常，用提交时的 `trace_id` 查到一条消息的全部过程，并收到有用的告警。

对应 FR-9。`/health` 和 `/ready` 已由 08 提供，本迭代只补充退出和依赖故障时的验证。

---

## 2. 设计说明

| 选择 | 理由 |
|---|---|
| 指标通过 01 的 `DelayMeshMetrics` 记录，本迭代提供 Micrometer 实现 | 名称和标签集中在一处，其他模块无法随意增加标签 |
| 链路追踪直接使用 OpenTelemetry API，不另外封装 | 它本身就是接口，没有 SDK 时不执行任何操作 |
| SDK 始终启用，没有配置导出地址时只是不导出 | 日志需要 `trace_id`，与是否导出链路数据无关 |
| 投递使用新的链路，用 Span Link 关联提交 | 提交与投递可能相隔 30 天，同一条链路无法正常显示 |
| 业务代码使用 SLF4J，JSON 格式由 `server` 配置 | 模块不依赖日志的实现 |

---

## 3. 依赖

使用 Micrometer 的 Prometheus 实现和 OpenTelemetry SDK。`DelayMeshMetrics` 的实现位于 `observability`；SDK、导出和日志格式位于 `server`。

修改范围包含所有模块，只允许增加埋点、日志和链路，不改变已有的行为。

---

## 4. 功能与流程

### 4.1 链路上下文的传递

![链路上下文](images/13-trace-context.svg)

| 位置 | 处理 |
|---|---|
| HTTP 入口 | 接受合法的 `traceparent`，否则新建 |
| 节点之间 | 通过 gRPC 的 metadata 传递 |
| 创建消息 | 把当前的 `traceparent` 写入 `CreateCommand.traceParent` |
| 投递 | 新建链路，把消息中保存的上下文作为 Link；`traceparent` 传给下游的是**本次投递**的上下文 |
| 异步任务 | 提交任务时传递上下文；任务结束后清除 |

`trace_parent` 无法解析时，忽略它并继续投递。

### 4.2 日志

每行一个 JSON 对象，固定字段见[技术方案 §13.2](../../init/03-technical-design.md#132-日志与链路追踪)。一条正常送达的消息产生以下日志：

| `event` | 级别 | 主要字段 |
|---|---|---|
| `message.submitted` | INFO | `message_id`、`trace_id`、`sink_type` |
| `message.created` | INFO | `message_id`、`trace_id`、`tw_id` |
| `delivery.succeeded` | INFO | `message_id`、`trace_id`、`origin_trace_id`、`attempt`、`duration_ms` |

其他事件：

| `event` | 级别 |
|---|---|
| `delivery.retry_scheduled` | WARN |
| `delivery.failed`、`delivery.recovered` | WARN |
| `message.cancelled`、`message.redelivered` | INFO |
| `timewheel.acquired`、`timewheel.lost`、`timewheel.fenced` | INFO |
| `timewheel.load_failed` | ERROR |
| `controller.elected`、`controller.assigned`、`controller.balanced` | INFO |
| `dependency.unavailable`、`dependency.recovered` | WARN |

同一种依赖故障每 10 秒最多输出一条，并附带被省略的数量，避免 Redis 故障时日志量随请求数增长。

### 4.3 导出失败

链路数据在后台批量导出，队列已满或导出失败时丢弃并计数。关闭时最多等待 3 秒导出剩余的数据。

---

## 5. 接口

`GET /metrics` 位于管理端口，返回 Prometheus 文本格式。指标的名称和标签以[技术方案 §13.1](../../init/03-technical-design.md#131-指标) 为准，另外输出 Micrometer 内置的 `jvm_*` 和 `process_*`。

`delaymesh_http_request_duration_seconds` 由 `server` 中的 HTTP 过滤器直接记录，不经过 `DelayMeshMetrics`。

包 `com.delaymesh.observability`：

```java
public final class MicrometerMetrics implements DelayMeshMetrics {
    public MicrometerMetrics(MeterRegistry registry) {
        Objects.requireNonNull(registry, "registry");
    }
}
```

---

## 6. 数据与规则

### 6.1 直方图的边界（秒）

| 指标 | 边界 |
|---|---|
| `delaymesh_delivery_lag_seconds` | 0.05、0.1、0.25、0.5、1、2、5、10、30、60、300 |
| `delaymesh_http_request_duration_seconds` | 0.005、0.01、0.025、0.05、0.1、0.25、0.5、1、3、10 |
| `delaymesh_delivery_duration_seconds` | 0.01、0.05、0.1、0.5、1、5、10、30 |
| `delaymesh_dependency_request_duration_seconds` | 0.001、0.0025、0.005、0.01、0.025、0.05、0.1、0.5、1、3 |
| `delaymesh_leader_failover_duration_seconds`、`delaymesh_takeover_load_seconds` | 0.1、0.5、1、2、5、10、30 |

边界固定，便于合并多个节点的数据。1 秒的边界直接对应投递精度的目标。

### 6.2 标签

- 标签的取值在代码中限定：`result`、`reason`、`operation`、`dependency` 使用枚举；`route` 使用路径模板；`sink_type` 只使用已安装的类型，其余记为 `unknown`。
- `tw_id` 只由当前的 Leader 输出，失去 Leader 或时间轮删除后立即停止。`delaymesh_timewheels{lifecycle}` 只由 Controller 输出。

### 6.3 告警示例

`observability/` 提供 Grafana 面板和以下告警规则：

| 告警 | 条件 |
|---|---|
| 投递延迟 | 5 分钟内 P99 超过 5 秒 |
| 加载落后 | `delaymesh_timewheel_load_horizon_seconds` 低于 1,800 |
| 时间轮接近上限 | 待投递数超过 40 万，持续 10 分钟 |
| 投递失败率 | 10 分钟内超过 5% |
| ETCD 断开 | `delaymesh_etcd_connected` 为 0，持续 1 分钟 |
| 频繁切换 | 10 分钟内切换超过 5 次 |
| Redis 不可用 | 依赖请求失败率超过 50%，持续 1 分钟 |

---

## 7. 验收

**最可能出错的情况**：

- 没有配置导出地址时没有启用 SDK，日志中没有 `trace_id`；
- 线程复用后没有清除上下文，日志带有上一条消息的 `message_id`；
- 重试的投递使用了上一次投递的链路；
- 用户传入的 `sink_type` 或路径直接成为标签，指标数量无限增长；
- 时间轮交接后，两个节点同时输出它的待投递数，合计加倍；
- 导出地址无法连接时，投递线程等待导出。

运行 `./scripts/verify.sh 13`：

| 编号 | 验收项 | 判定方式 |
|---|---|---|
| 1 | 技术方案 §13.1 的指标全部存在，类型和标签一致，并在相应的操作后变化 | 启动进程，执行每一种操作后检查 `/metrics` |
| 2 | 提交 10,000 条内容各不相同的消息后，时间序列的数量没有增加 | 包含随机的 `business_tag`、URL 和不存在的路径 |
| 3 | 用提交时的 `trace_id` 能查到转发、创建和每次投递的日志 | 双节点，提交到非 Leader 节点，并重试一次 |
| 4 | 每次投递是独立的链路，并关联到提交链路；下游收到的是本次投递的 `traceparent` | 内存中的导出器 |
| 5 | 没有配置导出地址、没有被采样时，日志仍有 `trace_id` | 进程测试 |
| 6 | 1,000 条消息并发处理后，日志中的 `message_id` 与 `trace_id` 对应正确 | 解析全部日志 |
| 7 | 导出地址没有响应时，投递吞吐下降不超过 5%，丢弃的数量有计数 | 对比测试 |
| 8 | 交接后只有新的 Leader 输出 `tw_id` 的指标 | 双节点 |
| 9 | Redis 故障 1 分钟，持续请求时，每个节点的相关日志不超过 20 条 | 进程测试 |
| 10 | 面板和告警引用的指标都存在，告警规则通过 `promtool` 检查 | 脚本 |
| 11 | 指标、日志和链路数据中没有 payload、`sink_config`、Token 和密钥 | 用特定的字符串提交后搜索 |

---

## 8. 边界

**不做**：日志、指标和链路的存储后端；运行时修改日志级别的接口；业务审计；用户自定义指标。

**允许修改的路径**：

```text
delaymesh-*/**
observability/**
```

其他模块只增加埋点、日志、链路和对应的测试。

**需要停止并由维护者决定的情况**：需要修改 `DelayMeshMetrics` 中已有的方法；为了埋点需要改变业务流程。

---

## 9. 附加约束

- 埋点代码抛出的异常不能影响业务。
- 日志不输出请求体、响应体和异常中的敏感内容；下游的错误只使用脱敏后的摘要。
- 指标的帮助文本使用英文，说明单位和含义。

---

## 10. 交付物

- [ ] `MicrometerMetrics` 和 `/metrics`；
- [ ] JSON 日志、上下文传递和 OpenTelemetry 导出；
- [ ] Grafana 面板、告警规则和说明；
- [ ] 单元测试和集成测试；
- [ ] `CHANGELOG.md` 中的变更说明。

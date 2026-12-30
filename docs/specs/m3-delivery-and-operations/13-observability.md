# 迭代 13：可观测

> **里程碑**：M3 · **依赖**：12 · **执行方式**：`loop` · **最后更新**：2026-12-30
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
| 模块通过 `GlobalOpenTelemetry` 取得 Tracer，`server` 在创建模块之前设置 | 不必修改每个模块的工厂方法。它在一个进程中只能设置一次，同一进程运行多个节点时的规则见 §4.3 |
| SDK 始终启用，没有配置导出地址时只是不导出 | 日志需要 `trace_id`，与是否导出链路数据无关 |
| 投递使用新的链路，用 Span Link 关联提交 | 提交与投递可能相隔 30 天，同一条链路无法正常显示 |
| 依赖的指标和故障日志由一层包装统一产生 | 所有调用都经过它，不会遗漏或重复，也便于限制日志数量 |
| 业务代码使用 SLF4J，JSON 格式由 `server` 配置 | 模块不依赖日志的实现 |

---

## 3. 依赖

| 模块 | 新增的依赖 |
|---|---|
| `observability` | `micrometer-core`、`slf4j-api` |
| `api`、`router`、`rpc`、`delivery` | `opentelemetry-api` |
| `server` | `micrometer-registry-prometheus`、`opentelemetry-sdk`、`opentelemetry-exporter-otlp`；测试使用 `opentelemetry-sdk-testing` |

版本都由 Spring Boot 的 BOM 管理。`DelayMeshMetrics` 的实现位于 `observability`；SDK、导出和日志格式位于 `server`。

修改范围包含所有模块，只允许增加埋点、日志和链路，不改变已有的行为。

---

## 4. 功能与流程

### 4.1 链路上下文的传递

![链路上下文](images/13-trace-context.svg)

| 位置 | 处理 |
|---|---|
| HTTP 入口 | 业务端口的每个请求创建一个 Span；接受合法的 `traceparent`，否则新建链路。`tracestate` 不保存，也不向下传递 |
| 节点之间 | 通过 gRPC 的 metadata 传递，接收方创建一个 Span |
| 创建消息 | `api` 把当前的 `traceparent` 写入 `SubmitRequest.traceParent`，它随消息保存。幂等键重复时，保留首次提交的上下文 |
| 投递 | 新建链路，把消息中保存的上下文作为 Link；`traceparent` 传给下游的是**本次投递**的上下文，也就是 `DeliveryRequest.traceParent` |
| 异步任务 | 提交任务时传递上下文；任务结束后清除 |

`trace_parent` 无法解析时，忽略它并继续投递。

| Span | 必须有的属性 | 可以有的属性 |
|---|---|---|
| HTTP 入口 | `http.request.method`、`http.route`、`http.response.status_code` | — |
| gRPC 接收方 | — | `message_id`、`tw_id`、`error_code` |
| 投递 | `message_id`、`tw_id`、`attempt`、`sink_type`、`result` | `error_code` |

`http.request.method` 和 `http.route` 的取值与指标的 `method` 和 `route` 标签相同。不使用其他属性。不为 Redis 和 ETCD 的调用创建 Span，它们的耗时由指标提供。

### 4.2 日志

每行一个 JSON 对象，固定字段见[技术方案 §13.2](../../init/03-technical-design.md#132-日志与链路追踪)：

- 字段都在顶层；`timestamp` 是 UTC 的 ISO 8601 时间，精确到毫秒；异常的堆栈是一个字符串字段 `exception`。
- `event` 只用于下面两张表中的日志，其他日志没有这个字段。读取配置之前的日志没有 `node_id`。
- `trace_id` 取自输出日志时的链路上下文。`message_id` 等字段随每条日志传入，不放在线程的上下文中，因此不会留给下一条消息。
- `DELAYMESH_LOG_LEVEL` 的规则沿用 [08](../m1-core/08-ingress-routing.md)，更换日志格式后，它和 Spring Boot 的 `logging.level.*` 仍然有效。
- 日志仍然同步写入标准输出，不丢弃。启动失败的原因也作为一条 ERROR 日志输出，然后以状态 1 退出；标准错误中没有输出。

一条正常送达的消息产生以下日志：

| `event` | 级别 | 主要字段 |
|---|---|---|
| `message.submitted` | INFO | `message_id`、`trace_id`、`sink_type`、`result`（`created` 或 `duplicate`） |
| `message.created` | INFO | `message_id`、`trace_id`、`tw_id` |
| `delivery.succeeded` | INFO | `message_id`、`trace_id`、`origin_trace_id`、`attempt`、`duration_ms` |

其他事件：

| `event` | 级别 |
|---|---|
| `delivery.retry_scheduled` | WARN |
| `delivery.failed` | WARN |
| `delivery.recovered` | WARN |
| `message.cancelled` | INFO |
| `timewheel.acquired`、`timewheel.lost`、`timewheel.fenced` | INFO |
| `timewheel.load_failed` | ERROR，同一个时间轮连续失败时每 10 秒最多一条；由依赖故障引起时不输出，只有 `dependency.unavailable` |
| `controller.elected`、`controller.assigned`、`controller.balanced` | INFO |
| `dependency.unavailable`、`dependency.recovered` | WARN |

`delivery.retry_scheduled` 和 `delivery.failed` 的字段与 `delivery.succeeded` 相同，另外包含 `error_code`；前者还包含 `next_attempt_at`（毫秒时间戳，与 API 相同）。`delivery.recovered` 每条消息一条，只包含 `message_id` 和 `tw_id`：为了日志再读取一次消息并不值得，它的下一次投递仍会记录 `origin_trace_id`。

`timewheel.*` 和 `controller.assigned` 包含 `tw_id` 和 `epoch`。节点因存储拒绝它的 `epoch` 而停止时间轮时，输出 `timewheel.fenced`，不论由提交、投递还是后台任务发现，每个 `epoch` 一条；因 ETCD 中的分配改变或注册失效而停止时，输出 `timewheel.lost`。`controller.assigned` 在分配写入 ETCD 之后输出，每个时间轮一条，也包括新时间轮的第一次分配。

**依赖故障**：`dependency.unavailable` 包含 `dependency`、`operation`、`error`（异常的类名）和 `suppressed`，对每个依赖每 10 秒最多输出一条，`suppressed` 是上一条之后省略的数量。输出过故障之后，第一次成功的调用输出一条 `dependency.recovered`；在最近一次失败之前就已开始的调用不算，它的成功不能说明依赖已经恢复。其他位置由依赖故障引起的日志降为 DEBUG，包括每个时间轮的重试和客户端库自身的重连日志，避免日志量随请求数、时间轮数和故障时长增长。

### 4.3 导出失败

链路数据在后台批量导出。以下两种情况都丢弃数据，并按 Span 的数量计入 `delaymesh_telemetry_dropped_total`：队列已满（2,048 个）；导出失败或超过 3 秒没有完成。

数据发送到 `OTEL_EXPORTER_OTLP_ENDPOINT` 后面加上 `/v1/traces` 的地址，与 OpenTelemetry 对这个变量的规定一致。

SDK 属于进程，不属于节点：第一个节点启动时按它的配置创建并设置为全局对象，同一进程中之后启动的节点沿用它。节点关闭时在其他模块之后导出剩余的数据，最多等待 3 秒，但不关闭 SDK，否则之后启动的节点没有链路。没有配置导出地址时不能留下线程，因为 08 要求节点关闭后没有剩余的线程。日志的 `node_id` 使用最近一次启动的节点。一个进程运行多个节点只用于测试，不影响正常部署。

`OTEL_TRACES_SAMPLER_ARG` 或导出地址不合法时启动失败。

---

## 5. 接口

`GET /metrics` 位于管理端口，返回 Prometheus 文本格式。指标的名称和标签以[技术方案 §13.1](../../init/03-technical-design.md#131-指标) 为准，另外输出 Micrometer 内置的 `jvm_*`、`process_*` 和 `system_*`。Micrometer 还会为每个耗时指标附带一个 `_max`，不属于约定的指标，告警和面板不使用。

`delaymesh_http_request_duration_seconds` 由 `server` 中的 HTTP 过滤器直接记录，不经过 `DelayMeshMetrics`，只统计业务端口。`delaymesh_telemetry_dropped_total` 也由 `server` 直接记录。

`server` 读取 Spring Boot 的 `management.metrics.enable.all`，为 `false` 时停用全部指标，`/metrics` 仍返回 200，内容为空；M3 的性能测量用它比较影响。不支持其他 `management.metrics.*`，也不为此引入 Spring Boot 的指标模块。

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

除 `_total` 结尾的计数器和上表的直方图外，其余都是 gauge。没有标签的计数器，以及 `delaymesh_leader_failover_total` 的两种 `reason`，从启动时起就输出 0，否则第一次增加无法被 `increase()` 发现；其他有标签的在第一次出现时输出。

边界固定，便于合并多个节点的数据。1 秒的边界直接对应投递精度的目标。

### 6.2 标签

标签的取值在代码中限定：

| 标签 | 取值 |
|---|---|
| `result`（提交） | `created`、`duplicate`，或小写的错误码 |
| `result`（投递） | `delivered`、`retry`、`failed`、`superseded`（结果没有被采用） |
| `result`（依赖） | `success`、`failure`。依赖已应答的业务结果，如消息不存在、`epoch` 过期、条件不满足，属于 `success` |
| `dependency` | 存储插件的 `type()`（`redis`）和 `etcd` |
| `operation` | `StoragePlugin` 和 `EtcdStore` 中访问依赖的方法名，使用下划线形式，如 `find_state`、`keep_alive`；不包括 `type`、`init`、`close` 和 `watch` |
| `reason` | 切换的原因，沿用 10 的 `SwitchReason`。新时间轮第一次取得 Leader 不是切换，不增加任何 `delaymesh_leader_failover_*`，否则集群启动和扩容会触发告警 |
| `route` | 路径模板，如 `/api/v1/messages/{message_id}`；没有匹配时为 `unknown` |
| `method` | 标准的 HTTP 方法，其余为 `other` |
| `status` | HTTP 状态码 |
| `sink_type` | 已安装的类型，其余为 `unknown` |

- `tw_id` 只由当前的 Leader 输出，失去 Leader 或时间轮删除后立即停止。同一名称和标签再次注册 gauge 时，新的取代旧的；之后关闭旧的注册不影响新的。`delaymesh_timewheels{lifecycle}` 只由 Controller 输出。

### 6.3 告警示例

| 文件 | 内容 |
|---|---|
| `observability/prometheus/alerts.yml` | 下表的告警规则，名称固定，每条都有 `severity` 标签和英文的 `summary` |
| `observability/grafana/delaymesh.json` | Grafana 面板，数据源用变量选择。包括提交数、投递结果、投递延迟、投递耗时、等待和进行中的投递、待投递数、加载进度、切换次数、依赖的请求结果、HTTP 请求耗时 |
| `observability/README.md` | 怎样导入，以及每条告警的含义和处理方法 |

| 告警 | 条件 |
|---|---|
| `DelayMeshDeliveryLate`：投递延迟 | 5 分钟内 P99 超过 5 秒 |
| `DelayMeshLoadingBehind`：加载落后 | `delaymesh_timewheel_load_horizon_seconds` 低于 1,800，持续 5 分钟 |
| `DelayMeshTimeWheelNearlyFull`：时间轮接近上限 | 待投递数超过 40 万，持续 10 分钟 |
| `DelayMeshDeliveriesFailing`：投递失败率 | 10 分钟内，`failed` 占 `delivered` 与 `failed` 之和的比例超过 5%，重试不计入 |
| `DelayMeshEtcdDisconnected`：ETCD 断开 | `delaymesh_etcd_connected` 为 0，持续 1 分钟 |
| `DelayMeshFrequentFailovers`：频繁切换 | 10 分钟内，整个集群因节点故障切换超过 5 次；均衡和正常退出不计入 |
| `DelayMeshRedisUnavailable`：Redis 不可用 | 对 `redis` 的请求失败率超过 50%，持续 1 分钟 |

---

## 7. 验收

**最可能出错的情况**：

- 没有配置导出地址时没有启用 SDK，日志中没有 `trace_id`；
- 线程复用后没有清除上下文，日志带有上一条消息的 `message_id`；
- 重试的投递使用了上一次投递的链路；
- 用户传入的 `sink_type` 或路径直接成为标签，指标数量无限增长；
- 时间轮交接后，两个节点同时输出它的待投递数，合计加倍；
- 导出地址无法连接时，投递线程等待导出；
- 指标只持有取值函数的弱引用，一次 GC 之后变为 `NaN`；
- 日志消息中的换行或引号破坏一行一个 JSON 的格式。

运行 `./scripts/verify.sh 13`：

| 编号 | 验收项 | 判定方式 |
|---|---|---|
| 1 | 技术方案 §13.1 的指标全部存在，类型和标签一致，并在相应的操作后变化 | 启动进程，执行每一种操作后检查 `/metrics`；包括断开 ETCD 后 `delaymesh_etcd_connected` 为 0，恢复后为 1 |
| 2 | 提交 10,000 条内容各不相同的消息后，时间序列的数量没有增加 | 先各提交一次以产生全部序列，再比较；包含随机的 `business_tag`、URL、不存在的路径、HTTP 方法和 Sink 类型 |
| 3 | 用提交时的 `trace_id` 能查到转发、创建和每次投递的日志 | 双节点，提交到非 Leader 节点，并重试一次 |
| 4 | 每次投递是独立的链路，并关联到提交链路；下游收到的是本次投递的 `traceparent` | 用测试程序接收 OTLP 数据，采样比例为 1 |
| 5 | 没有配置导出地址、没有被采样时，日志仍有 `trace_id` | 进程测试 |
| 6 | 1,000 条消息并发处理后，日志中的 `message_id` 与 `trace_id` 对应正确 | 解析全部日志 |
| 7 | 导出地址接受连接但不应答时，4,000 条消息仍全部送达，提交不等待导出，99% 在到期后 5 秒内开始投递（这里只检查投递不等待导出，1 秒的精度由里程碑验收检查）；丢弃的数量有计数；进程正常退出 | 进程测试，采样比例为 1 |
| 8 | 交接后只有新的 Leader 输出 `tw_id` 的指标 | 双节点 |
| 9 | Redis 故障 1 分钟，持续请求时，每个节点 INFO 及以上的日志不超过 20 条；恢复后有一条 `dependency.recovered` | 进程测试 |
| 10 | 面板和告警引用的指标都存在，告警规则通过 `promtool` 检查；每条告警在相应的数据下触发，正常时不触发 | `promtool test rules` |
| 11 | 指标、日志和链路数据中没有 payload、`sink_config`、Token 和密钥 | 日志级别为 DEBUG，用特定的字符串提交后搜索 |
| 12 | 每一行日志都是一个 JSON 对象，包含固定字段；包括启动、启动失败、异常堆栈和退出时的日志 | 解析进程的全部输出，标准错误必须为空 |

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
- 已有模块的工厂方法不变，之前各迭代的验收不需要修改。
- 日志不输出请求体、响应体和异常中的敏感内容；下游的错误只使用脱敏后的摘要。
- 指标的帮助文本使用英文，说明单位和含义。

---

## 10. 交付物

- [ ] `MicrometerMetrics` 和 `/metrics`；
- [ ] JSON 日志、上下文传递和 OpenTelemetry 导出；
- [ ] Grafana 面板、告警规则和说明；
- [ ] 单元测试和集成测试；
- [ ] `CHANGELOG.md` 中的变更说明。

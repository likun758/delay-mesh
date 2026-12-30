# 迭代 12：HTTP 和 Kafka Sink

> **里程碑**：M3 · **依赖**：11 · **执行方式**：`loop` · **最后更新**：2026-12-26
>
> 设计见[技术方案 §11](../../init/03-technical-design.md#11-sink-与重试)，插件接口见[迭代 01 §5.2](../m1-core/01-domain-model.md#52-sink-插件)。

## 目录

- [1. 目标](#1-目标)
- [2. 设计说明](#2-设计说明)
- [3. 依赖](#3-依赖)
- [4. 功能与流程](#4-功能与流程)
  - [4.1 HTTP 投递](#41-http-投递)
  - [4.2 目标检查](#42-目标检查)
  - [4.3 Kafka 投递](#43-kafka-投递)
  - [4.4 加载插件](#44-加载插件)
- [5. 接口](#5-接口)
- [6. 数据与规则](#6-数据与规则)
  - [6.1 HTTP](#61-http)
  - [6.2 Kafka](#62-kafka)
  - [6.3 错误摘要](#63-错误摘要)
- [7. 验收](#7-验收)
- [8. 边界](#8-边界)
- [9. 附加约束](#9-附加约束)
- [10. 交付物](#10-交付物)

---

## 1. 目标

消息可以送达真实的 HTTP 接口和 Kafka，并能从 `plugins/` 目录加载第三方 Sink。

对应 FR-5.1、FR-5.2、FR-5.3、FR-5.6、FR-5.7。取得投递权、重试和下游隔离已由 09 完成，本迭代不修改。

---

## 2. 设计说明

| 选择 | 理由 |
|---|---|
| 两个内置 Sink 与第三方插件使用相同的接口和加载方式 | 内置实现本身就是对插件接口的验证 |
| HTTP 状态码决定结果，读取响应体出错不改变结果 | 下游已经处理了请求，再次投递只会增加重复 |
| 关闭 OkHttp 的自动重试 | 它会在连接断开后重新发送请求，这次重复不会反映在 `attempt` 中 |
| Kafka 的每个 Producer 有自己的发送线程 | `send` 在获取元数据时会阻塞。共用线程时，一个不可用的 Kafka 集群会占满线程，影响其他集群 |
| 提交时只检查不需要访问网络的部分 | 提交不应受 DNS 的影响；解析结果在投递时检查 |

---

## 3. 依赖

使用 01 的 `Sink` 接口和 08 的 `SinkRegistry`。HTTP 使用 OkHttp，Kafka 使用 `kafka-clients`。

产出两个 Sink 模块，以及 `server` 中的插件加载。

---

## 4. 功能与流程

### 4.1 HTTP 投递

1. 检查目标（§4.2），解析域名并检查每一个地址；
2. 发送请求，附带[技术方案 §11.2](../../init/03-technical-design.md#112-http-sink) 的 Header；配置了签名密钥时计算签名；
3. 根据结果返回：

| 情况 | 结果 | 错误码 |
|---|---|---|
| 2xx | 成功 | — |
| 408、429、5xx | 可重试 | `HTTP_<状态码>` |
| 其他状态码，包括 3xx | 不可重试 | `HTTP_<状态码>` |
| 域名无法解析 | 可重试 | `HTTP_DNS_FAILED` |
| 连接失败、TLS 握手失败、连接中断或响应不符合 HTTP | 可重试 | `HTTP_CONNECT_FAILED`、`HTTP_TLS_FAILED`、`HTTP_IO_ERROR` |
| 超过 `timeout_ms` | 可重试 | `HTTP_TIMEOUT` |
| 目标不在允许范围内 | 不可重试 | `SINK_TARGET_NOT_ALLOWED` |

`timeout_ms` 是整个请求的时限，包括解析、连接、发送、读取响应头和响应体。响应体最多读取 64 KB，用于复用连接，内容不保存；收到响应头后，读取响应体超时或出错不改变结果。

以下几点由 OkHttp 的行为决定，只设置它的超时和重试开关并不够：

- **域名解析在单独的线程中进行**，等待不超过剩余的时限，超时返回 `HTTP_TIMEOUT`。OkHttp 的整体超时不能中断正在进行的解析。同一个域名同时只解析一次，其他请求等待同一个结果，否则一个很慢的域名会占满名额，影响其他下游。同时解析的域名最多 200 个，达到上限时返回 `HTTP_DNS_FAILED`。调用方如果提交大量解析很慢的不同域名，仍能占满名额，这需要用名单防止。
- **收到 `503` 和 `Retry-After: 0` 时，OkHttp 会立即再发送一次**，关闭自动重试也不能阻止，因此要在它处理响应之前去掉这个 Header。
- **有的响应会让 OkHttp 抛出异常而不是返回**：没有使用代理时的 `407`，以及 `Content-Length` 不为 0 的 `204`、`205`。后者在网络拦截器之前抛出。因此状态码从 `EventListener.responseHeadersEnd` 取得，只要取得了就由它决定结果，否则已经送达的消息会再次投递。
- **只使用 HTTP/1.1**。使用 HTTP/2 时，收到 `421` 可能自动再发送一次。
- **响应体读满 64 KB 还没有结束时，取消这次请求**，不再复用这个连接。只关闭响应时，OkHttp 会继续读取，最多 100 毫秒，数量没有限制。
- 域名有多个地址时，连接失败后尝试下一个，因为此时还没有发送请求。
- 解析和检查在建立连接时进行。复用已有连接时不重新解析，它连接的就是检查过的地址。

### 4.2 目标检查

| 时间 | 检查内容 |
|---|---|
| 提交 | 域名是否在名单内；目标是 IP 时，检查该地址 |
| 投递 | 以上全部，以及域名解析得到的每一个地址，任意一个不允许则拒绝 |

- **始终拒绝**：链路本地地址（`169.254.0.0/16`、`fe80::/10`）、`fd00:ec2::254`、未指定地址和组播地址。
- **默认拒绝**：回环地址。
- IPv6 中嵌入的 IPv4 地址先还原，再对两者都做上面的检查：`::ffff:0:0/96`、`::/96`（`::` 和 `::1` 除外）、`64:ff9b::/96` 和 `2002::/16`。与名单比较时，只使用还原出的 IPv4。`64:ff9b:1::/48` 始终拒绝。
- 配置了名单时，还必须满足以下之一：域名与名单中的某个域名匹配；目标地址（域名则为解析得到的每一个地址）都在名单的网段内。名单不能放行上面拒绝的地址，回环地址仍需要 `allow-loopback`。
- 名单中有网段，而目标域名不匹配任何域名时，提交时无法判断，直接接受，投递时按解析结果检查；名单中没有网段时，提交时就拒绝。
- 名单用逗号分隔，每项是域名、`*.` 加域名、IP 或 CIDR，忽略前后的空白，不区分大小写，不含端口。CIDR 中主机部分的位可以不为 0，比较时忽略。有不合法的项时启动失败。

**主机名的写法**：最后一段全是数字，或以 `0x` 开头时，必须是标准的四段十进制 IPv4，否则配置不合法。`127.1`、`2130706433`、`0177.0.0.1` 会被客户端当作 IP 直接连接。主机名也不能以点结尾，只能使用 ASCII 字符，不能有百分号编码和反斜杠；国际化域名写成 Punycode。OkHttp 会转换这些写法，检查的主机名必须与它实际使用的相同。

**目标是 IP 时，OkHttp 不会调用自定义的域名解析**，因此必须在发送前单独检查。同时关闭系统代理，否则由代理解析域名，检查过的地址不是实际连接的地址。

### 4.3 Kafka 投递

1. 检查 `bootstrap_servers` 是否全部在名单内。名单的每项是 `<主机>:<端口>`，完整匹配，忽略前后的空白，不区分大小写。地址是 IP 时，同样拒绝 §4.2 中始终拒绝的地址；回环地址只有在名单中写明时才允许；
2. 取得对应的 Producer，没有则创建。创建前在它的发送线程中解析所有域名，对得到的每个地址做同样的检查，不允许时返回 `SINK_TARGET_NOT_ALLOWED`，不创建 Producer。只要名单中有这个域名，就允许它指向回环地址；
3. 在该 Producer 的发送线程中调用 `send`，等待 Broker 确认；
4. 根据异常返回：

| 情况 | 结果 | 错误码 |
|---|---|---|
| Broker 确认写入 | 成功 | — |
| 超时、`RetriableException` | 可重试 | `KAFKA_TIMEOUT`、`KAFKA_UNAVAILABLE` |
| 发送线程的队列已满，或 Producer 达到上限 | 可重试 | `KAFKA_BUSY` |
| 认证、授权失败 | 不可重试 | `KAFKA_AUTH_FAILED` |
| 序列化错误、消息过大、topic 名称不合法 | 不可重试 | `KAFKA_INVALID_RECORD` |
| 其他异常 | 可重试 | `KAFKA_ERROR` |
| 目标不在允许范围内 | 不可重试 | `SINK_TARGET_NOT_ALLOWED` |

从进入队列算起，最多等待 10 秒，超过时返回 `KAFKA_TIMEOUT`，还没有开始的发送不再执行。已经开始的可能仍会写入，这符合至少一次。

创建 Producer 会解析域名，因此也在它自己的发送线程中进行，不持有锁；所有地址都无法解析时返回 `KAFKA_UNAVAILABLE`。

topic 不存在时，客户端表现为获取元数据超时，因此按可重试处理。

发生不可恢复的错误（如认证失败）后，Producer 不能继续使用，必须关闭并在下次重新创建，否则修正配置后仍然失败。关闭不能阻塞投递。

### 4.4 加载插件

1. 内置 Sink 在应用的 classpath 中，通过 `ServiceLoader` 加载，插件目录中只使用插件自己的 JAR 声明的 Sink；
2. `plugins/` 下的每个子目录是一个插件，使用独立的 ClassLoader 加载其中的 JAR。目录由系统属性 `delaymesh.plugins.dir` 指定，默认为工作目录下的 `plugins`；目录不存在表示没有插件；
3. ClassLoader 优先使用插件自带的类，`com.delaymesh.spi`、JDK 和 SLF4J 除外，它们始终来自服务端，即使插件的 JAR 中也有；
4. 对每个 Sink 调用 `init`；关闭服务时同时调用所有 Sink 的 `close`，最多等待 5 秒，再关闭 ClassLoader。一个 `close` 失败不影响其他的。启动失败时，也关闭已经调用过 `init` 的 Sink。

配置由服务端的 Jackson 转换，因此插件的配置类型上的 Jackson 注解不起作用，应使用 record，字段名按 `snake_case` 转换。

调用插件的任何方法时，线程的上下文 ClassLoader 都设为该插件的 ClassLoader，返回后恢复：很多库用它查找自己的实现。

`type()` 重复、不合法，子目录中没有 Sink，或初始化失败时，启动失败并指出插件的目录。

---

## 5. 接口

包 `com.delaymesh.sink.http` 和 `com.delaymesh.sink.kafka`，两个 Sink 都通过 `ServiceLoader` 提供：

```java
public record HttpSinkConfig(
        String url,
        String method,                 // POST（默认）、PUT、PATCH
        Map<String, String> headers,   // 可空
        Integer timeoutMs)             // 默认 5,000，范围 100 ~ 30,000
        implements SinkConfig {}

public record KafkaSinkConfig(
        String bootstrapServers,
        String topic,
        String key,                    // 可空，默认为 message_id
        Map<String, String> headers)   // 可空
        implements SinkConfig {}
```

`PluginContext.config()` 提供的配置项：

| Sink | 键 | 对应的环境变量 |
|---|---|---|
| `http` | `allowed-hosts`、`allow-loopback` | `DELAYMESH_SINK_HTTP_ALLOWED_HOSTS`、`DELAYMESH_SINK_HTTP_ALLOW_LOOPBACK` |
| | `signing-key` | `DELAYMESH_SINK_SIGNING_KEY` |
| `kafka` | `allowed-bootstrap`、`client-config` | `DELAYMESH_SINK_KAFKA_ALLOWED_BOOTSTRAP`、`DELAYMESH_SINK_KAFKA_CLIENT_CONFIG` |
| 第三方 | `<名称>` | `DELAYMESH_SINK_<TYPE>_<名称>`，转换为小写，下划线转换为连字符；`<TYPE>` 是 `type()` 的大写，连字符写成下划线 |

第三方的环境变量同时符合多个已加载的 `<TYPE>` 时，属于最长的一个。`DELAYMESH_SINK_SIGNING_KEY` 只提供给 `http`。

没有配置 `allowed-hosts` 或 `allowed-bootstrap` 时，启动时各输出一条警告，包含对应的环境变量名。正常启动时，其他日志中不出现它们。

两个配置类型的 `toString()` 不包含 URL、Kafka 的 `key` 和 Header。

---

## 6. 数据与规则

### 6.1 HTTP

- `url` 的协议是 `http` 或 `https`，不能包含用户名和密码，不能有片段（`#`）。`method` 区分大小写。
- 以下 Header 不允许由请求指定，不区分大小写：`Host`、`Content-Length`、`Transfer-Encoding`、`Connection`、`traceparent`、`tracestate` 和 `X-DelayMesh-*`。名称必须是合法的 HTTP Header 名称，值只能包含可见的 ASCII 字符、空格和制表符。
- 没有指定 `Content-Type` 时为 `application/octet-stream`。
- `destination` 为 `<协议>://<域名>:<端口>`，域名转换为小写，端口始终写出。
- 签名：`v1=` 加上 HMAC-SHA256 的小写十六进制，内容为 `<message_id>.<timestamp>.<body>`，`timestamp` 与 `X-DelayMesh-Timestamp` 相同，单位为毫秒，取自 `PluginContext.clock()`，密钥使用 UTF-8。

供接收方核对的例子：密钥 `example-signing-key`，`message_id` 为 `3-7`，时间为 `1750000000000`，请求体为 `{"order":1}`，签名为：

```text
v1=a7793944a9d2f21aa4d79d14ca8540ef31daaa6eeae48e0bdf7982333a0e26b9
```

所有请求共用一个客户端。空闲连接最多 200 个，保留 5 分钟。

### 6.2 Kafka

- `bootstrap_servers` 是逗号分隔的 `<主机>:<端口>`，至少一项；IPv6 地址写在方括号中，主机名的写法与 §4.2 相同。`topic` 为 1 ~ 249 个字母、数字、`.`、`_` 和 `-`，不能是 `.` 或 `..`。都在提交时检查。
- 请求不能指定 `traceparent`、`tracestate` 和以 `delaymesh-` 开头的 Header，不区分大小写。
- `bootstrap_servers` 去掉空白、转换为小写并排序后，作为 `destination` 和 Producer 的标识。
- Producer 最多 32 个，10 分钟没有使用时关闭。空闲时间用 `PluginContext.clock()` 计算，至少每 10 秒检查一次。达到上限时关闭最久没有使用且没有正在发送的；没有可以关闭的则返回 `KAFKA_BUSY`。
- 每个 Producer 有 4 个发送线程，队列最多 200 条。
- `client-config` 是一个 Java properties 文件的路径，内容是 Producer 的参数，启动时读取一次，文件不存在或无法读取时启动失败。包含任何 `sasl.` 开头的参数或 `ssl.keystore.` 开头的参数，而没有配置 `allowed-bootstrap` 时，启动失败，原因见[技术方案 §11.5](../../init/03-technical-design.md#115-目标限制)。
- Producer 配置文件不能覆盖[技术方案 §11.3](../../init/03-technical-design.md#113-kafka-sink) 列出的参数、序列化方式、`bootstrap.servers`、`bootstrap.resolve.timeout.ms` 和 `transactional.id`，出现时启动失败。合并后的参数在启动时检查，与固定参数冲突时启动失败，如 `retries=0`、`max.in.flight.requests.per.connection` 大于 5、`linger.ms` 大于 2000。
- 限制只针对 `bootstrap_servers`。Broker 返回的地址由 Kafka 集群决定，DelayMesh 无法检查，在部署文档中说明。

### 6.3 错误摘要

只包含固定的说明文字和状态码，不包含 URL、Header、响应体、异常原文和 Kafka 的连接配置。

无论日志级别如何设置，`org.apache.kafka` 的日志都关闭：它在 INFO 输出 Producer 的全部参数，在 WARN 和 ERROR 输出 Broker 的地址和 topic，这些都是 `sink_config` 的内容。失败的原因由错误码说明；返回 `KAFKA_ERROR` 时，Sink 自己记录异常及其原因的类名，不记录异常的内容。

---

## 7. 验收

**最可能出错的情况**：

- 自定义域名解析检查了地址，但目标是 IP 时没有经过它；
- 先解析检查，再由客户端重新解析并连接另一个地址；
- OkHttp 自动重发请求（包括 `503` 加 `Retry-After: 0`），下游收到两次相同的 `attempt`；
- 域名解析很慢，超过时限仍不返回；
- 3xx 被自动跟随，绕过目标检查；
- 每次投递都创建新的客户端或 Producer；
- 一个不可用的 Kafka 集群占满线程，其他集群的投递停止；
- 超时的总和超过 30 秒，接近投递租约。

运行 `./scripts/verify.sh 12`：

| 编号 | 验收项 | 判定方式 |
|---|---|---|
| 1 | §4.1 和 §4.3 表格的每一行都返回正确的结果和错误码 | 本地 HTTP 服务，以及真实的 Kafka；`KAFKA_ERROR` 用单元测试 |
| 2 | Header、签名和请求体正确，64 KB 的二进制内容不变 | 接收端逐字节比较 |
| 3 | §4.2 的地址全部被拒绝，包括 IPv6 嵌入形式、非标准写法的 IP，以及第二次解析时改变指向的域名 | 参数化测试，自定义解析结果 |
| 4 | 名单支持 IP、域名、`*.example.com` 和 CIDR；`*.example.com` 不匹配 `example.com` 和 `badexample.com` | 单元测试 |
| 5 | 每次 `deliver` 最多发送一次请求 | 接收端在不同阶段断开连接，并返回 `503` 和 `Retry-After: 0`，统计次数 |
| 6 | 响应体无限长或很慢时，在时限内结束，2xx 仍为成功 | 本地 HTTP 服务 |
| 7 | 1,000 次投递只创建一个 Producer；空闲后关闭；认证失败后会重新创建 | 统计创建和关闭的次数 |
| 8 | 一个 Kafka 地址不可用时，另一个的 500 条消息在 10 秒内送达 | 集成测试 |
| 9 | 任何情况下 `deliver` 都在 30 秒内返回 | 全部用例记录耗时 |
| 10 | 从 `plugins/` 加载示例插件，它使用与服务端不同版本的 Jackson | 进程测试 |
| 11 | 日志、错误摘要和 `toString()` 中没有 URL 路径、Header 的值、密钥和 payload | 日志级别设为 DEBUG，用特定的字符串提交后搜索 |

---

## 8. 边界

**不做**：其他类型的 Sink；按目标使用不同的 Kafka 认证信息；代理；自定义证书；修改重试次数和间隔。

**允许修改的路径**：

```text
delaymesh-sink-http/**
delaymesh-sink-kafka/**
delaymesh-server/**
```

**需要停止并由维护者决定的情况**：需要修改 `Sink` 接口，它在 1.0 后不能做不兼容的修改；需要让 Sink 知道消息的状态或存储。

---

## 9. 附加约束

- 两个 Sink 模块只依赖 `spi`、各自的客户端和日志接口 `slf4j-api`，不依赖 `common`。
- `validate` 不访问网络。
- 示例插件放在测试代码中，不发布。

---

## 10. 交付物

- [ ] `HttpSink`、`KafkaSink`、目标检查和签名；
- [ ] `plugins/` 的加载；
- [ ] 单元测试、集成测试和示例插件；
- [ ] 两个模块的 `AGENTS.md`；
- [ ] `CHANGELOG.md` 中的变更说明。

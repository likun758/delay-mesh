# 迭代 08：接入与路由

> **里程碑**：M1 · **依赖**：03、04、06、07 · **执行方式**：`loop` · **最后更新**：2026-12-26
>
> 设计见[技术方案 §10.1 ~ §10.3](../../init/03-technical-design.md#101-消息路由)、[§10.6](../../init/03-technical-design.md#106-查询与取消) 和 [§12](../../init/03-technical-design.md#12-http-api-与管理台)。

## 目录

- [1. 目标](#1-目标)
- [2. 设计说明](#2-设计说明)
- [3. 依赖](#3-依赖)
- [4. 功能与流程](#4-功能与流程)
  - [4.1 提交：校验](#41-提交校验)
  - [4.2 提交：没有幂等键](#42-提交没有幂等键)
  - [4.3 提交：有幂等键](#43-提交有幂等键)
  - [4.4 交给 Leader](#44-交给-leader)
  - [4.5 后台取消](#45-后台取消)
  - [4.6 查询与取消](#46-查询与取消)
  - [4.7 启动与停止](#47-启动与停止)
- [5. 接口](#5-接口)
  - [5.1 HTTP](#51-http)
  - [5.2 Java](#52-java)
  - [5.3 健康检查](#53-健康检查)
- [6. 数据与规则](#6-数据与规则)
  - [6.1 取值范围](#61-取值范围)
  - [6.2 Snowflake](#62-snowflake)
  - [6.3 哈希环](#63-哈希环)
  - [6.4 请求指纹](#64-请求指纹)
- [7. 验收](#7-验收)
- [8. 边界](#8-边界)
- [9. 附加约束](#9-附加约束)
- [10. 交付物](#10-交付物)

---

## 1. 目标

产出第一个可以运行的服务：通过 HTTP API 提交、查询和取消消息，请求可以发给任意节点。到期处理使用一个临时实现，只记录日志，消息保持 `pending`，由 09 替换。

对应 FR-1、FR-2、FR-3，以及 FR-9.4 的健康检查。

---

## 2. 设计说明

| 选择 | 理由 |
|---|---|
| `api` 只做协议转换，流程全部在 `router` 中 | 14 的管理接口复用相同的流程 |
| 提交流程先判断结果是否确定，再决定更换、重试还是报错 | 这是"不丢"和"不重复"的关键，规则集中在一处（§4.4） |
| 后台取消由接收请求的节点执行 | 只有它知道最终返回给调用方的是失败 |
| 哈希使用 SHA-256 的前 8 个字节 | JDK 自带，结果均匀且稳定；构建哈希环只在版本改变时进行，每次提交只计算一次 |
| 业务端口和管理端口由同一个应用监听，按端口限制路径 | 不需要维护两套 Web 容器和配置 |
| 只有 `server` 创建具体实现，其他模块通过构造参数得到依赖 | 装配关系集中在一处，测试可以替换任意一个 |
| 时限按"多久之后不再开始新的步骤"控制，不中断正在执行的步骤 | 中断只会把确定的结果变成不明的结果，见[03](03-internal-grpc.md) |
| 哈希环为空时不就绪 | 否则新集群在第一批时间轮创建之前就会接收流量，提交全部失败 |
| 配置项在 `application.yml` 中也使用环境变量的名称 | 只有一套名称，不需要记住两种写法的对应关系 |

---

## 3. 依赖

使用 01 的契约、03 的 `LeaderClients` 和 `RpcServer`、04 的 `RedisStoragePlugin`、06 的 `TimeWheelManager`、07 的 `ClusterMembership` 和 `ClusterController`。

| 产出 | 模块 | 使用者 |
|---|---|---|
| `Router`、`MessageService`、`LeaderOperations` 的本地实现 | `router` | 11、14 |
| 业务接口的 OpenAPI 文件和控制器 | `openapi`、`api` | 14、15 |
| `SinkRegistry`、配置、组装、启动与停止、健康检查 | `server` | 09 ~ 14 |

---

## 4. 功能与流程

### 4.1 提交：校验

第 1 步在 `api` 中执行，其余在 `router` 中执行：

1. 检查请求体的大小、字段类型、未知字段和取值范围（§6.1）；
2. 用 `SinkRegistry.prepare` 校验 `sink_config`，得到 `destination`；
3. 计算到期时间。一次请求只读取一次当前时间，`created_at`、`delay_seconds` 的换算和范围检查都使用它。`deliver_at` 不在允许范围内时，没有幂等键的直接返回 400；有幂等键的先查询 `idem`，存在且指纹相同则进入 §4.3，指纹不同返回 422，不存在返回 400；
4. 没有幂等键进入 §4.2，否则进入 §4.3。

| `prepare` 的异常 | 错误码 |
|---|---|
| `UnsupportedSinkException` | `INVALID_ARGUMENT` |
| `TargetNotAllowedException` | `SINK_TARGET_NOT_ALLOWED` |
| 其他 `InvalidConfigException` | `INVALID_SINK_CONFIG` |
| 插件抛出的其他异常 | `INTERNAL_ERROR`。日志只记录异常的类型，它的信息中可能有 `sink_config` |

前三种把异常的信息返回给调用方，契约保证其中没有字段的值；唯一的例外是 `UnsupportedSinkException` 的信息中有 `sink_type`，它的格式已经校验过。

### 4.2 提交：没有幂等键

最多尝试 3 次（首次加更换 2 次）：

1. 生成 Snowflake，用哈希环选择时间轮，跳过已经尝试过的和被标记为已满的；
2. 交给该时间轮的 Leader 创建（§4.4）；
3. 根据结果处理：

| 结果 | 处理 |
|---|---|
| `CREATED` | 返回 201 |
| `ID_CONFLICT` | 重新生成 Snowflake，计入尝试次数 |
| 没有 Leader、连接失败、`RETIRING`、`DELETING`、`CLOSED` | 确定没有写入，换一个时间轮 |
| `CAPACITY_EXCEEDED` | 标记该时间轮已满 10 秒，再换一个 |
| `STORAGE_UNAVAILABLE` | 返回 503，不更换：其他时间轮使用同一个 Redis |
| 结果不明 | 返回 503 `STORAGE_UNAVAILABLE`，不更换，并在后台取消（§4.5） |

没有可以选择的时间轮，或尝试次数用完时：尝试过的和跳过的全部因为已满，返回 `CAPACITY_EXCEEDED`；否则返回 `LEADER_UNAVAILABLE`，哈希环为空时也一样。全部时间轮都已标记为已满时，不再尝试，直接返回。

### 4.3 提交：有幂等键

1. 计算 `key_hash` 和请求指纹；选择时间轮并生成 `message_id`，调用 `reserve`。选不出时间轮时先查询 `idem`，存在则从第 2 步继续，否则按 §4.2 返回错误；
2. 返回的记录中指纹不同，返回 422；
3. 记录中的 `deliver_at` 早于 6 天前时，先查询消息的状态：存在并且属于这个幂等键，则按 `DUPLICATE` 返回；否则生成新的 ID，到期时间改为当前时间，用 `replace` 替换。替换失败时重新读取记录。按原来的时间创建会立即过期，`create` 会拒绝；
4. 按**记录中**的 `message_id` 和 `deliver_at` 创建，不使用本次计算的值；
5. 根据结果处理：

| 结果 | 处理 |
|---|---|
| `CREATED` | 返回 201 |
| `DUPLICATE` | 返回 200，以及已有消息的状态 |
| `ID_CONFLICT`、`CLOSED` | 生成新的 ID，用 `replace` 替换后重新创建；替换失败时重新读取记录。连同第 3 步的替换，一个请求最多创建 3 次 |
| `CAPACITY_EXCEEDED` | 标记该时间轮已满 10 秒，返回 503 `CAPACITY_EXCEEDED`，不更换 |
| 没有 Leader、连接失败、`RETIRING`、`DELETING` | 返回 503 `LEADER_UNAVAILABLE`，不更换 |
| `STORAGE_UNAVAILABLE` 和结果不明 | 返回 503 `STORAGE_UNAVAILABLE`，不更换，不取消 |

`reserve` 登记成功后，创建失败的键保留在 Redis 中，调用方重试时从第 2 步继续。

### 4.4 交给 Leader

1. `leaderOf` 为空时，结果为没有 Leader；
2. Leader 的 `nodeId` 与本节点相同时直接调用本地实现，否则通过 `LeaderClients` 转发；
3. 收到 `NOT_LEADER` 时，用附带的信息更新 `ClusterView`；对方告知的 `epoch` 更大时，向新的 Leader 重试一次，否则视为没有 Leader，但符合第 5 步的条件时先执行第 5 步；
4. 收到 `RETIRING` 时，用附带的哈希环更新 `ClusterView`；
5. **本地执行被拒绝为 `NOT_LEADER`，而 `leaderOf` 仍指向本节点时，询问另一个节点**：按 `HashRing.twIds` 的顺序，跳过没有 Leader 的时间轮，找到第一个由其他节点担任 Leader 的，把请求转发给这个节点。它正好是新的 Leader 时直接执行；它回答 `NOT_LEADER` 时按第 3 步处理。没有其他已知节点时视为没有 Leader。

第 5 步用于与 ETCD 断开的旧 Leader：时间轮已被接管，但它的副本不再更新，没有其他途径得知新的 Leader。`NOT_LEADER` 表示没有写入，因此可以再次转发。节点正在接管时间轮时也可能执行这一步，只是多一次会被拒绝的调用。

- **提交和取消都适用**。这里只借助哈希环列出其他节点，不重新选择时间轮，`message_id` 不变。
- **只由接收客户端请求的节点执行**。收到转发的节点直接返回拒绝，不会再次转发。
- **每次交给 Leader 最多执行 3 次**，其中第 5 步最多一次；达到上限仍为 `NOT_LEADER` 时视为没有 Leader。“每次”指 §4.2、§4.3 中对一个时间轮的一次尝试，或一次取消，不是整个 HTTP 请求。
- **仍然无法处理的情况**：被询问的节点无法连接，或它自己也是与 ETCD 断开的旧 Leader。这需要两个故障同时发生。取消和带幂等键的提交会失败，直到其中一个恢复；不带幂等键的提交仍按 §4.2 更换时间轮。

**结果不明**是指异常的 `maybeExecuted()` 为真。本地执行时，`StorageUnavailableException` 转换为拒绝 `STORAGE_UNAVAILABLE`；`StorageTimeoutException` 和没有预料到的异常转换为 `STORAGE_TIMEOUT`，后者同时记录错误日志：不能证明没有写入，就按结果不明处理。

拒绝时附带本节点所知的信息：`NOT_LEADER` 附带 `leaderOf` 的结果，`RETIRING` 附带哈希环。

**Leader 本地执行创建**的步骤：

1. 从 `TimeWheelRegistry` 取得时间轮，没有则拒绝 `NOT_LEADER`；
2. 从 `ClusterView.leaderOf` 读取生命周期，为空时视为 `active`；生命周期为 `deleting` 时拒绝；为 `retiring` 且没有幂等键时拒绝；
3. `hasCapacity()` 为假时拒绝；有幂等键的先查询消息是否已经存在，存在则继续；
4. 以 `TimeWheel.epoch()` 调用 `StoragePlugin.create`；
5. 创建成功，或已存在且仍为 `pending`，或**结果不明**时，登记到时间轮；
6. 收到 `StaleEpochException` 时调用 `fence`，`isClosed()` 为真拒绝 `CLOSED`，否则拒绝 `NOT_LEADER`。

**Leader 本地执行取消**只有第 1、4、6 步，成功后从时间轮移除；时间轮处于 `retiring` 或 `deleting` 时也可以取消。

### 4.5 后台取消

没有幂等键且结果不明时，在 1 秒、5 秒、15 秒后各尝试一次取消，得到"已取消"或"状态冲突"后停止；时间轮已经是 `CLOSED` 时也停止，不告警，因为消息不可能再被创建。"不存在"不能作为停止的依据，因为创建请求可能还没有执行。待取消的消息最多保留 10,000 条，超出时丢弃最早的并告警。时间从得到不明的结果时算起。关闭时放弃尚未执行的取消，并记录数量。

### 4.6 查询与取消

- **查询**：解析 `message_id`，格式不合法返回 404；直接读取 `StoragePlugin.findState`。
- **取消**：先读取状态，不存在返回 404；再交给 Leader 执行，规则与 §4.4 相同。结果按下表返回：

| 结果 | 返回 |
|---|---|
| 已取消 | 200，取消后的状态 |
| 状态冲突 | 409，错误信息中写明当前的状态。重复取消也是 409：调用方在上一次结果不明后重试时，由此得知消息已经取消 |
| 不存在、`CLOSED` | 404 |
| 没有 Leader、连接失败 | 503 `LEADER_UNAVAILABLE` |
| `STORAGE_UNAVAILABLE`、结果不明 | 503 `STORAGE_UNAVAILABLE` |

### 4.7 启动与停止

入口是 `com.delaymesh.server.DelayMeshServer`，用 `java -cp <classpath> com.delaymesh.server.DelayMeshServer` 启动。

启动顺序如下，任何一步失败都会释放已创建的资源，以状态 1 退出：

1. 读取并校验配置（§6.5），一次报告全部缺少或无效的配置项，只写名称和要求，不写它的值；
2. 创建存储、Sink、时间轮、投递和路由；
3. 启动管理端口，此时 `/health` 可用，`/ready` 返回 503；
4. 启动 gRPC；
5. 注册节点，参加选举；
6. 启动业务端口。

**ETCD 和 Redis 连接不上都不是启动失败。** ETCD 不可用时，节点停在第 5 步一直重试，`/health` 可用，`/ready` 返回 503（`NOT_JOINED`），恢复后继续；等待期间收到 `SIGTERM` 时正常退出。Redis 不可用时，节点完成启动，`/ready` 返回 503，直到 Redis 恢复（[04](04-storage-redis.md)）。同名节点超过 30 秒仍在使用时启动失败（[07](07-membership-election.md)）。

启动失败时不能用 `System.exit` 掩盖没有释放的线程，进程应该自行结束。

收到 `SIGTERM` 后依次停止：`/ready` 返回 503 → 停止业务端口（见下文），最多等待 10 秒让正在处理的请求完成 → 停止 Controller → 关闭 `membership`，它先对全部时间轮调用 `onLost`，再撤销注册 → 停止 gRPC → 关闭存储和其他资源。09 在关闭 `membership` 之前先等待投递完成，10 在此基础上加入交接。管理端口最后停止。

**停止业务端口时不接受新的连接，但已建立的连接上仍可能收到新的请求。** 对它们返回 503 `NODE_NOT_READY`，附带 `Connection: close`。直接断开的话，调用方不知道请求是否执行过，没有幂等键时重试可能产生重复的消息。

**临时的到期处理**只在 DEBUG 级别记录 `message_id`，返回 `true`。消息保持 `pending`，对账时会再次通知，因此不能使用更高的级别。

---

## 5. 接口

### 5.1 HTTP

`openapi/delaymesh-v1.yaml` 定义以下接口，字段见[需求文档 §4.2](../../init/02-requirements.md#42-消息字段)，错误码见[技术方案 §12.1](../../init/03-technical-design.md#121-通用约定)：

| 接口 | 成功 |
|---|---|
| `POST /api/v1/messages` | 201；重复的幂等提交为 200 |
| `GET /api/v1/messages/{message_id}` | 200 |
| `DELETE /api/v1/messages/{message_id}` | 200，返回取消后的状态 |

服务端的接口和数据类型在构建时由该文件生成，不提交到仓库。文件使用 OpenAPI 3.0.3，每个接口都列出可能返回的全部状态码，每个对象都写明必填字段，响应中不出现文件里没有的字段。验收程序直接读取这个文件，因此还要求：每个响应都写明 `X-Request-Id`；结构只用 `type`、`properties`、`required`、`nullable`、`enum` 和 `$ref` 描述，不用 `allOf` 等组合。

- **提交**的响应有 `message_id`、`status` 和 `deliver_at`，并带 `Location`，201 和 200 相同。
- **查询和取消**的响应是需求文档中"查询时返回"的全部字段。没有值的 `business_tag`、`delivered_at` 和 `last_error` 返回 `null`，不省略。
- **`X-Request-Id`** 接受 1 ~ 64 个字母、数字、`.`、`_` 或 `-`，否则重新生成。每个响应都带有它，包括错误响应和两个端口上的 404。
- **503** 附带 `Retry-After: 1`。
- 响应始终是 JSON，忽略 `Accept`，因此没有 406。
- 同时最多处理 2,000 个业务请求，超出时不读取请求体，返回 503 `NODE_NOT_READY`。否则 Redis 很慢时，积压的请求会占满内存。
- 业务端口的连接等待队列为 1,024。节点短暂停顿时，调用方会同时新建很多连接，超出队列的连接会被系统拒绝或推迟。实际长度还受操作系统限制：Linux 为 `net.core.somaxconn`，macOS 默认只有 128。
- 路径不存在、方法不允许、内容类型不支持时返回 404、405、415，`code` 为 `INVALID_ARGUMENT`，不使用框架自带的格式。请求行或请求头不合法时（如路径中有 `%zz` 或 `%2F`，请求头过大），由 Web 容器直接拒绝，不受上述格式约束，但响应中不能有产品名称、版本和堆栈。
- 请求的 `traceparent` 由 13 处理，这里忽略，`traceParent` 为空。

### 5.2 Java

包 `com.delaymesh.router`：

```java
public interface RouterModule extends AutoCloseable {
    static RouterModule create(
            StoragePlugin storage,
            SinkRegistry sinks,
            ClusterView cluster,
            TimeWheelRegistry timeWheels,
            LeaderClients clients,
            DelayMeshMetrics metrics,
            Clock clock) {
        throw new UnsupportedOperationException("implemented by iteration 08");
    }

    Router router();
    MessageService messageService();
    LeaderOperations localOperations();    // 交给 RpcServer
    @Override void close();                // 停止后台取消，不关闭传入的对象
}
```

`messageService()` 的方法在调用方的线程中执行，`api` 使用虚拟线程调用。`cancel` 的"不存在"和"状态冲突"用返回值表示，由 `api` 转换为错误响应；其他失败都以 `DelayMeshException` 报告，没有预料到的异常转换为 `INTERNAL_ERROR` 并记录日志。

包 `com.delaymesh.server`：

```java
public final class DelayMeshServer implements AutoCloseable {
    public static void main(String[] args) {}

    /** settings 的优先级高于环境变量和 application.yml。启动失败时抛出异常，不留下任何资源。 */
    public static DelayMeshServer start(Map<String, String> settings) {
        throw new UnsupportedOperationException("implemented by iteration 08");
    }

    /** 按 §4.7 停止。可以重复调用。 */
    @Override public void close() {}
}
```

`main` 调用 `start`，并在收到 `SIGTERM` 时调用 `close`。`start` 等待 ETCD 时也可能收到信号，因此不能在它返回之后才注册关闭处理。同一个进程中可以启动多个使用不同端口的实例，测试由此检查资源是否全部释放。

`SinkRegistry` 用 `ServiceLoader` 加载 classpath 中的 `Sink`，启动时依次 `init`，停止时 `close`。没有任何 Sink 时也能启动；`sink_type` 重复或格式不正确时启动失败。`sink_config` 转换为配置类型时，字段的 snake_case 名称对应 record 的 camelCase 名称，未知字段、重复字段和类型不匹配（包括 `"30"` 与 `30`）都抛出 `InvalidConfigException`。

### 5.3 健康检查

| 端点 | 响应 |
|---|---|
| `GET /health` | 200 `{"status":"up"}` |
| `GET /ready` | 200 `{"status":"ready"}`，或 503 `{"status":"not_ready","reasons":["REDIS_UNAVAILABLE"]}` |

原因代码：`NOT_JOINED`（没有成功注册过、哈希环为空，或业务端口还没有启动）、`REDIS_UNAVAILABLE`、`SHUTTING_DOWN`。Redis 的状态用 `loadMeta` 检查，每秒开始一次，不重叠；上一次超过 1 秒时，结束后立即开始下一次。连续 2 次失败视为不可用，成功 1 次即恢复；同一结果用 `updateStatus` 更新节点状态，它**不考虑哈希环**：新集群要有就绪的节点才会创建时间轮，否则两者互相等待。

业务端口只提供 `/api/v1`，管理端口只提供 `/health` 和 `/ready`，其他路径都返回 404。

---

## 6. 数据与规则

### 6.1 取值范围

| 字段 | 规则 |
|---|---|
| 请求体 | 不超过 128 KB，超出返回 413。没有 `Content-Length` 时，读到上限就不再保留后面的内容，内存占用不随请求体增大。后者适用于两个端口上的所有方法和内容类型，它们仍按 §5.1 返回 404、405 或 415；Spring Boot 默认会解析表单和 multipart，必须关闭 |
| `payload` | 标准 Base64，可以为空；解码后不超过 64 KB，超出返回 413 |
| `sink_type` | 1 ~ 32 个小写字母、数字或连字符 |
| `sink_config` | JSON 对象，规范化（§6.4）后不超过 16 KB，超出返回 `INVALID_SINK_CONFIG` |
| `business_tag` | 1 ~ 128 个字符（按 Java 的 `String.length()` 计算），不含控制字符 |
| `deliver_at`、`delay_seconds` | 只接受 JSON 整数，不接受字符串和小数；必须且只能有一个 |
| `Idempotency-Key` | 1 ~ 128 个可见的 ASCII 字符（`0x21` ~ `0x7E`） |

- 到期时间必须在当前时间之后 1 秒到 30 天之间，包括两端，以接收请求的节点的时间为准。`delay_seconds` 为 1 ~ 2,592,000。两者超出范围都返回 `INVALID_DELIVER_AT`。
- 不是合法的 JSON、有重复或未知的字段、JSON 之后还有内容、缺少必填字段、类型不正确，都返回 `INVALID_ARGUMENT`。请求中的字段值为 `null` 与没有这个字段相同，`sink_config` 内部的 `null` 则保留。
- 接口定义的字段不正确时，错误信息指出它的名称，不包含它的值。未知字段的名称来自调用方，信息中只说明有未知的字段。

### 6.2 Snowflake

- 起始时间为 2026-01-01T00:00:00Z（`1767225600000`），依次为 41 位毫秒、10 位 `worker_id`、12 位序号。
- 序号在每个新的毫秒从 0 开始；同一毫秒内用完时，等待下一毫秒。
- 时钟回拨不超过 1 秒时等待追平，超过则抛出 `NODE_NOT_READY` 并告警，直到追平。等待时反复读取 `Clock`，不按经过的时间推算。
- 节点尚未注册时抛出 `NODE_NOT_READY`。
- `worker_id` 每次从 `ClusterView.localNode()` 读取，重新注册后可能改变。

### 6.3 哈希环

- 哈希值为 SHA-256 的前 8 个字节，按无符号大端整数处理。
- 每个时间轮 512 个虚拟节点，内容为 `<tw_id>#<i>`，`i` 从 0 到 511。
- 消息的内容为 Snowflake 的十进制字符串，取第一个哈希值大于或等于它的虚拟节点，没有则回到开头。
- 换一个时间轮时，沿哈希环继续，直到遇到不在排除集合中的。

| 内容 | 哈希值 |
|---|---|
| `1#0` | `8df36cd4a027100a` |
| `12#511` | `f5d6a73796e75c4e` |
| `7312094817263616` | `bdecee72dc466e9a` |

时间轮为 1 ~ 12 时，Snowflake `7312094817263616` 选择 10 号。

### 6.4 请求指纹

依次写入以下内容后计算 SHA-256，每项前加上 4 字节的大端长度：到期时间使用的字段名和原始值、`sink_type`、`sink_config`、payload、`business_tag`。没有提供的 `business_tag` 用长度 -1 表示。`sink_config` 先规范化，字段顺序和空白不同的请求视为相同：

- 对象的字段按名称排序（比较 UTF-16 编码单元，即 Java 的 `String.compareTo`），包括嵌套的对象，数组的顺序不变；
- 去掉空白；字符串只转义 `"`、`\` 和 `0x20` 以下的字符，有短写法的用短写法，其余用 `\u` 加四位大写十六进制；其他字符直接写出；
- 数字按 `new BigDecimal(原文).toString()` 书写，因此 `1.50` 不变，不能先转换为 `double`。

写入时，文字使用 UTF-8，到期时间写十进制数字。没有提供的 payload 与空的相同。结果为小写的十六进制。相邻版本的节点必须得到相同的指纹，因此算法不能改变：

| 请求 | 指纹 |
|---|---|
| `delay_seconds` 为 30，`sink_type` 为 `test`，`sink_config` 为 `{"destination": "a", "fail_times": 1}`，payload 为 `hello` 的 UTF-8 编码，没有 `business_tag` | `a9656a080b3182e4f28877fdef6687cecbbf1eb39ff6bfbc8efdbda841cfbd5b` |
| `deliver_at` 为 1798000000000，`sink_type` 为 `test`，`sink_config` 为 `{"b":{"y":"\u00e9\n","x":1.50},"a":[2,1]}`，没有 payload，`business_tag` 为 `订单` | `23db743e4dc63362a2e3bcaf2d726ff4f62a6520005dddbf5992b164bb914adc` |
| `delay_seconds` 为 600，`sink_type` 为 `picky-sink`，`sink_config` 为 `{"text":"\u001f\/\ud83d\ude00","ratio":1e2,"mode":"fine"}`，规范化后为 `{"mode":"fine","ratio":1E+2,"text":"\u001F/😀"}`，没有 payload 和 `business_tag` | `e91ea242d9a7beef4e8e9076f6da440528081529add9b736684871e38a9aabe3` |

消息中保存的 `sink_config` 也是规范化之后的。`api` 把 `sink_config` 的原文交给 `router`，不能先解析为 `Map` 或 `Object` 再输出，否则数字会改变。

### 6.5 配置

使用[技术方案 §14.3](../../init/03-technical-design.md#143-配置) 中以下前缀的配置项：`DELAYMESH_CLUSTER_NAME`、`NODE_ID`、`ADVERTISED_HOST`、三个端口、`ETCD_*`、`REDIS_*`、`TIMEWHEEL*`、`STATUS_RETENTION`、`SINK_<TYPE>_*` 和 `LOG_LEVEL`。

- 在 `application.yml` 中使用相同的名称，如 `DELAYMESH_HTTP_PORT: 8080`。空字符串视为没有配置。密码要加引号，否则 YAML 会把 `0123`、`yes` 等转换成数字或布尔值。
- 配置的值按原样使用，不解析 `${...}`，也不去掉密码和 Sink 配置前后的空白，后者也可能是密钥。Spring 默认会解析占位符，密码中恰好有 `${` 时，它会改变密码，或在报错时输出密码。
- `DELAYMESH_STATUS_RETENTION` 是整数加单位 `s`、`m`、`h` 或 `d`，必须大于 0，不超过 365 天。
- `DELAYMESH_SINK_<TYPE>_<名称>` 提供给类型为 `<type>` 的 Sink，键是名称的小写形式，下划线转换为连字符。例如 `DELAYMESH_SINK_TEST_MAX_SIZE` 对应 `test` 的 `max-size`。
- `DELAYMESH_ETCD_ENDPOINTS` 中每个地址的格式是 `http://主机:端口`，`DELAYMESH_REDIS_NODES` 是 `主机:端口`。
- 端口为 1 ~ 65535，三个端口互不相同。
- `DELAYMESH_NODE_ID` 的格式见 [05](05-etcd-metadata.md)；`DELAYMESH_ETCD_USERNAME` 和 `DELAYMESH_ETCD_PASSWORD` 必须同时提供或同时省略。
- `DELAYMESH_TIMEWHEELS_PER_NODE` 为 1 ~ 64，两个 `DELAYMESH_TIMEWHEEL_MAX_*` 大于 0；`DELAYMESH_LOG_LEVEL` 为 `TRACE`、`DEBUG`、`INFO`、`WARN` 或 `ERROR`。
- 设置了尚未支持的 `DELAYMESH_API_TOKENS` 时，启动后记录一条警告，只写名称：否则使用者会误以为接口已受保护。14 实现后删除。

### 6.6 时限与指标

- 用 `System.nanoTime()` 计时，不受系统时间调整的影响。请求开始 6 秒后，不再开始新的步骤（访问存储、转发或更换时间轮），按尝试次数用完处理：下一步是访问存储时返回 `STORAGE_UNAVAILABLE`，否则返回 `LEADER_UNAVAILABLE`。单个步骤最长 3 秒，因此请求在 10 秒内结束。
- `submitted` 的 `result` 为 `created`、`duplicate` 或错误码的小写形式。`sink_type` 没有对应的 Sink 时记为 `unknown`，避免由请求决定标签的数量。`api` 直接拒绝的请求不计入。

---

## 7. 验收

**最可能出错的情况**：

- 结果不明时更换时间轮，产生两条消息；
- 幂等请求使用了本次计算的到期时间，而不是第一次登记的；
- 用 `delay_seconds` 重试时，指纹包含换算后的时间，得到 422；
- 收到转发的节点再次转发，请求在节点之间循环；
- 创建超时后没有登记到时间轮，消息实际已写入，却要等到对账才触发；
- 时间轮全部已满时，每个请求都尝试 3 次，放大了负载；
- 反序列化时，字符串 `"30"` 被自动转换为数字；
- Spring 在 DEBUG 级别记录请求对象，而生成的类型的 `toString()` 包含 payload 和 `sink_config`。

运行 `./scripts/verify.sh 08`：

| 编号 | 验收项 | 判定方式 |
|---|---|---|
| 1 | 三个接口的成功和每种错误码符合 OpenAPI 文件 | 启动进程，逐项请求；响应按 OpenAPI 校验。发送超过堆内存的 JSON 和表单后，节点仍然可用 |
| 2 | §4.2 ~ §4.4 表格中的每一行都有用例 | 用可以指定结果的 `LeaderOperations` 测试 |
| 3 | 100 个并发请求使用同一个幂等键，分别发给两个节点，只创建一条消息 | 真实的 Redis 和 ETCD |
| 4 | 在 `reserve` 和 `create` 之间中断后重试，返回原来的 `message_id` 和到期时间；登记的到期时间早于 6 天前时，返回新的 ID，到期时间为当前时间，幂等键随后对应新的 ID | 预先写入幂等记录，与中断后留下的数据相同 |
| 5 | 带幂等键的消息取消后，用同一个键重试，返回 200 和 `cancelled` | 集成测试 |
| 6 | 向非 Leader 节点提交、查询和取消都成功；收到转发的节点不再转发 | 两个节点；用替代的 `LeaderClients` 统计调用次数 |
| 7 | 断开节点持有旧信息时，根据拒绝中的信息找到新的 Leader | 让一个节点与 ETCD 断开 |
| 8 | 没有幂等键的请求超时后，消息被取消；创建晚于第一次取消时，仍能取消 | 用代理延迟请求 |
| 9 | 哈希环、Snowflake 和指纹符合 §6.2 ~ §6.4 的数值；12 个时间轮时，最忙的不超过平均值的 15% | 20 万个 ID |
| 10 | 时钟回拨 500 毫秒时等待，5 秒时返回 503，追平后恢复 | 可控时钟 |
| 11 | Redis 停止后 3 秒内 `/ready` 返回 503，ETCD 中的节点状态随之改变，恢复后 3 秒内返回 200；ETCD 停止时 `/ready` 保持 200 | 集成测试，允许 5 秒，因为同一台机器上同时运行多个节点 |
| 12 | 业务端口访问不到 `/ready`，管理端口访问不到 `/api/v1` | 集成测试 |
| 13 | 启动失败时，已创建的资源全部释放；停止后没有残留的非守护线程 | 分别让每一步失败；配置中有 `${` 时保持原样；停止期间，在已建立的连接上发送请求得到 503 |
| 14 | 日志和错误响应中没有 payload、`sink_config`、密码和内部地址 | 两个节点分别把所有日志的级别设为 DEBUG 和 TRACE（`LOGGING_LEVEL_ROOT`），并单独打开 §9 中的下级日志，用特定的字符串提交、查询和取消后搜索日志和全部响应，包括它的 Base64 和十六进制形式。Redis 和 ETCD 使用用户名和密码，密码中有 `${`，Redis 的密码以空格结尾 |

以下规则由模块自己的单元测试验证：同时最多 2,000 个业务请求；连接等待队列的长度；Redis 没有响应时检查的间隔；后台取消遇到 `CLOSED`；multipart 已关闭。

---

## 8. 边界

**不做**：真实的投递（09）；Token 和管理接口（14）；从 `plugins/` 目录加载插件（12）；退出前的交接（10）；增减时间轮（11）。

**允许修改的路径**：

```text
delaymesh-router/**
delaymesh-api/**
delaymesh-server/**
openapi/**
pom.xml
```

**需要停止并由维护者决定的情况**：HTTP 字段或错误码与需求文档、技术方案不一致；需要修改 `spi`、`common` 或 proto。

---

## 9. 附加约束

- `router` 不依赖 Spring；`api` 不包含路由和存储的判断。
- 每个请求都在 10 秒内返回（§6.6）。
- `test-support` 只以测试范围依赖。验收脚本启动进程时，才把它加入 classpath。
- `router` 可以使用 `jackson-databind` 和 `slf4j-api`；`api` 和 `server` 可以使用 `spring-boot-starter-webmvc`、`spring-boot-starter-validation` 和构建插件 `openapi-generator-maven-plugin`（7.29.0），不增加其他依赖。生成的代码不受"警告视为错误"的限制，手写的代码仍然受限。
- 缺少必填配置时直接失败，不使用 `localhost` 代替。
- `DELAYMESH_LOG_LEVEL` 只影响 `com.delaymesh`，其他库使用 INFO，由部署方按 Spring Boot 的方式调整。
- 无论怎样设置，包括单独设置某个下级日志，以下包中的日志都不低于 INFO，因为它们在 DEBUG 或 TRACE 级别输出消息的内容：
  - gRPC 的 `NettyClientHandler` 和 `NettyServerHandler`（包名以 `io.grpc.netty` 开头，或以 `io.grpc.netty.shaded` 开头）：以十六进制输出完整的帧；
  - Lettuce（`io.lettuce`）：输出命令的返回值；
  - Tomcat 的连接器（`org.apache.coyote` 和 `org.apache.tomcat`）：输出完整的请求，包括请求头。

---

## 10. 交付物

- [ ] `router`：ID 生成、哈希环、提交、查询、取消和本地执行；
- [ ] `api`：业务控制器、参数校验和错误映射；
- [ ] `openapi/delaymesh-v1.yaml` 和代码生成配置；
- [ ] `server`：配置、`SinkRegistry`、组装、启动与停止、健康检查；
- [ ] `router`、`api` 模块的 `AGENTS.md`；
- [ ] 单元测试、双节点集成测试和故障测试；
- [ ] `CHANGELOG.md` 中的变更说明。

# 迭代 03：内部 gRPC 接口

> **里程碑**：M1 · **依赖**：02 · **执行方式**：`loop` · **最后更新**：2026-12-27
>
> 转发的规则见[技术方案 §10.2](../../init/03-technical-design.md#102-提交)，节点断开后的处理见 [§8.5](../../init/03-technical-design.md#85-与-etcd-断开)。

## 目录

- [1. 目标](#1-目标)
- [2. 设计说明](#2-设计说明)
- [3. 依赖](#3-依赖)
- [4. 功能与流程](#4-功能与流程)
  - [4.1 正常流程](#41-正常流程)
  - [4.2 结果的分类](#42-结果的分类)
  - [4.3 停止](#43-停止)
- [5. 接口](#5-接口)
- [6. 数据与规则](#6-数据与规则)
- [7. 验收](#7-验收)
- [8. 边界](#8-边界)
- [9. 附加约束](#9-附加约束)
- [10. 交付物](#10-交付物)

---

## 1. 目标

任意节点收到提交或取消请求后，可以交给时间轮的 Leader 执行，并准确知道结果属于以下哪一种：**已执行、确定没有执行、不确定**。

这三种结果决定了调用方能否安全地更换时间轮或重试，是本迭代的核心。对应 FR-1.7、FR-3。

本接口只用于节点之间，不对外承诺兼容。对外的 HTTP API 由 08 提供。

---

## 2. 设计说明

| 选择 | 理由 |
|---|---|
| 只有"创建"和"取消"两个操作 | 查询直接读 Redis，不经过 Leader；重新投递和减少时间轮由 14 增加 |
| 业务上的拒绝放在响应中，不使用 gRPC 状态码 | 拒绝时要附带当前的 Leader 或哈希环；状态码只表示传输问题 |
| `sink_config` 以 JSON 字符串传输 | 为每种 Sink 定义消息，新增 Sink 时就要修改 proto，不满足 FR-5.7 |
| Leader 使用自己的任期，请求中不携带 | 转发方的信息可能过期，不能由它决定写入使用的任期 |
| 本地调用和远程调用实现同一个接口 | `router` 的流程只写一遍，单节点的测试也能覆盖转发的判断 |

---

## 3. 依赖

使用 01 的 `CreateCommand`、`CreateResult`、`CancelResult`、`MessageRef`、`Leadership`、`HashRing` 和 `NodeEndpoint`。

| 产出 | 使用者 |
|---|---|
| `LeaderOperations` | 08 实现本地执行的部分 |
| `LeaderClients` | 08 用来转发 |
| `RpcServer` | 08 在 `server` 中启动和停止 |

需要的库和插件：

| 名称 | 版本来自 |
|---|---|
| `grpc-protobuf`、`grpc-stub`、`grpc-netty-shaded` | 根 `pom.xml` 已有的 `grpc-bom` |
| `protobuf-java` 和编译器 `protoc` | Spring Boot 管理的 `protobuf-java.version`，两者相同，不另外声明 |
| `protoc-gen-grpc-java` | 根 `pom.xml` 的 `grpc.version` |
| Maven 插件 `io.github.ascopes:protobuf-maven-plugin` | 在根 `pom.xml` 中加入 |

传输层使用 `grpc-netty-shaded`，它自带 Netty，不受 Lettuce 和 jetcd 所用 Netty 版本的影响。生成的代码不参与编译警告、格式和覆盖率检查。

---

## 4. 功能与流程

### 4.1 正常流程

1. 转发方根据 `NodeEndpoint` 取得连接，每个目标节点复用一个连接；
2. 发送请求，最长等待 3 秒；
3. 服务端把 proto 转换为领域对象，在虚拟线程中调用 `LeaderOperations`；
4. 转换结果并返回。

### 4.2 结果的分类

| 现象 | 结果 | 转发方看到 |
|---|---|---|
| 返回创建或取消的结果 | 已执行 | 正常返回 |
| 返回拒绝，原因不是 `STORAGE_TIMEOUT` | 确定没有执行 | `LeaderRejectedException` |
| 返回拒绝，原因是 `STORAGE_TIMEOUT` | 不确定 | 同上，`maybeExecuted()` 为真 |
| 连接无法建立，请求没有发出 | 确定没有执行 | `LeaderCallException`，`maybeExecuted()` 为假 |
| 服务端在执行前拒绝：并发已满、参数不合法或正在停止 | 确定没有执行 | 同上 |
| `LeaderClients` 已关闭，或该地址已被同一节点的新地址取代 | 确定没有执行 | 同上 |
| `LeaderOperations` 抛出其他异常，包括 `IllegalArgumentException`，或返回空 | 不确定 | `LeaderCallException`，`maybeExecuted()` 为真 |
| 请求已发出，之后超时、断开或返回其他错误状态 | 不确定 | `LeaderCallException`，`maybeExecuted()` 为真 |
| 响应无法识别，如未知的拒绝原因、类型或状态，缺少必填字段（对方版本较新） | 按不确定处理 | `LeaderCallException`，`maybeExecuted()` 为真 |

**不能只看 gRPC 状态码。** 连接被拒绝和请求发出后连接断开，返回的都是 `UNAVAILABLE`。请求一旦交给某个连接，就按已发出处理，用 `ClientStreamTracer.streamCreated` 是否被调用来判断。不能等到观察到请求头写出（`outboundHeaders`）：对方停止读取时，请求还在本地缓冲区中，超时之后仍然可能发出并被执行。服务端在执行前拒绝时，在 trailer 中附加 `delaymesh-not-executed: 1`，转发方只据此认定没有执行，不根据状态码推测。

### 4.3 停止

停止时不再接受新请求，最多等待 5 秒让正在执行的操作完成，包括调用方已经超时的，然后强制关闭。`close` 可以重复调用。客户端的连接在服务端之后关闭。

本模块创建的平台线程名称以 `delaymesh-rpc-` 开头，不使用 gRPC 默认的共享线程。服务端和客户端都关闭后，这些线程在 5 秒内全部结束。

调用方超时或断开后，**服务端不中断正在执行的操作**：操作可能已经写入，中断只会让结果更不明确。

---

## 5. 接口

`delaymesh-rpc/src/main/proto/delaymesh/internal/v1/leader.proto`：

```protobuf
syntax = "proto3";

package delaymesh.internal.v1;

option java_package = "com.delaymesh.rpc.proto";
option java_multiple_files = true;

service LeaderService {
  rpc Create(CreateRequest) returns (CreateReply);
  rpc Cancel(CancelRequest) returns (CancelReply);
}

message CreateRequest {
  string message_id = 1;
  string sink_type = 2;
  string sink_config = 3;
  string destination = 4;
  bytes payload = 5;
  optional string business_tag = 6;
  int64 created_at = 7;
  int64 deliver_at = 8;
  optional string idempotency_hash = 9;
  optional string trace_parent = 10;
}

message CreateReply {
  oneof outcome {
    Created created = 1;
    Rejection rejection = 2;
  }
}

message Created {
  enum Type {
    TYPE_UNSPECIFIED = 0;
    CREATED = 1;
    DUPLICATE = 2;
    ID_CONFLICT = 3;
  }
  Type type = 1;
  optional MessageState state = 2;
}

message CancelRequest {
  string message_id = 1;
}

message CancelReply {
  oneof outcome {
    Cancelled cancelled = 1;
    Rejection rejection = 2;
  }
}

message Cancelled {
  enum Type {
    TYPE_UNSPECIFIED = 0;
    CANCELLED = 1;
    STATE_CONFLICT = 2;
    NOT_FOUND = 3;
  }
  Type type = 1;
  optional MessageState state = 2;
}

message MessageState {
  string message_id = 1;
  string status = 2;
  string sink_type = 3;
  string destination = 4;
  optional string business_tag = 5;
  int64 created_at = 6;
  int64 deliver_at = 7;
  int64 next_attempt_at = 8;
  optional int64 delivered_at = 9;
  int32 retry_count = 10;
  optional string last_error = 11;
  int32 attempt = 12;
  optional string idempotency_hash = 13;
  optional string trace_parent = 14;
}

message Rejection {
  enum Reason {
    REASON_UNSPECIFIED = 0;
    NOT_LEADER = 1;
    RETIRING = 2;
    DELETING = 3;
    CLOSED = 4;
    CAPACITY_EXCEEDED = 5;
    STORAGE_UNAVAILABLE = 6;
    STORAGE_TIMEOUT = 7;
  }
  Reason reason = 1;
  optional Leadership leadership = 2;
  optional HashRing ring = 3;
}

message Leadership {
  string tw_id = 1;
  string node_id = 2;
  string host = 3;
  int32 grpc_port = 4;
  int64 epoch = 5;
  string lifecycle = 6;
}

message HashRing {
  int64 version = 1;
  repeated string tw_ids = 2;
}
```

包 `com.delaymesh.rpc`：

```java
/** 由时间轮的 Leader 执行的操作。本地执行和远程调用都实现它。 */
public interface LeaderOperations {
    CreateResult create(CreateCommand command);
    CancelResult cancel(MessageRef ref);
}

public class LeaderRejectedException extends RuntimeException {
    public enum Reason {
        NOT_LEADER, RETIRING, DELETING, CLOSED, CAPACITY_EXCEEDED, STORAGE_UNAVAILABLE, STORAGE_TIMEOUT
    }

    private final Reason reason;
    private final transient Leadership leadership;     // 对方所知的 Leader，可空
    private final transient HashRing ring;             // 对方所知的哈希环，可空

    public LeaderRejectedException(Reason reason, Leadership leadership, HashRing ring) {
        super("rejected by leader: " + reason);
        this.reason = reason;
        this.leadership = leadership;
        this.ring = ring;
    }

    public Reason reason() { return reason; }
    public Optional<Leadership> leadership() { return Optional.ofNullable(leadership); }
    public Optional<HashRing> ring() { return Optional.ofNullable(ring); }
    public boolean maybeExecuted() { return reason == Reason.STORAGE_TIMEOUT; }
}

public class LeaderCallException extends RuntimeException {
    private final boolean maybeExecuted;

    public LeaderCallException(boolean maybeExecuted, Throwable cause) {
        super("call to leader failed", cause);
        this.maybeExecuted = maybeExecuted;
    }

    public boolean maybeExecuted() { return maybeExecuted; }
}

public interface LeaderClients extends AutoCloseable {
    static LeaderClients create() {
        throw new UnsupportedOperationException("implemented by iteration 03");
    }

    LeaderOperations forNode(NodeEndpoint endpoint);
    @Override void close();
}

public interface RpcServer extends AutoCloseable {
    /** 监听全部网卡，operations 在虚拟线程中调用；port 为 0 时由系统选择端口。创建后还没有开始监听。 */
    static RpcServer create(int port, LeaderOperations operations) {
        throw new UnsupportedOperationException("implemented by iteration 03");
    }

    void start() throws IOException;
    int port();                                        // 配置为 0 时返回实际端口
    @Override void close();                            // 按 §4.3 停止
}
```

---

## 6. 数据与规则

| 项 | 值 |
|---|---|
| 调用时限 | 3 秒，长于 Redis 命令的 1 秒，使 Leader 有机会返回确定的结果 |
| 建立 TCP 连接的时限 | 1 秒；之后没有响应时，由调用时限限制 |
| 重新连接 | 连接失败后最多间隔 1 秒再次尝试，不使用 gRPC 默认的、最长 2 分钟的退避 |
| 保活 | 客户端每 10 秒探测一次，5 秒没有响应则断开；没有请求时也探测。服务端允许最短 5 秒一次，否则会以 `too_many_pings` 断开正常的连接 |
| 单条消息上限 | 1 MB |
| 空闲连接 | 30 分钟没有使用时关闭；同一 `node_id` 的地址改变后，旧连接在请求完成后关闭 |
| 服务端并发 | 虚拟线程；同时执行的请求最多 2,000 个，超出时在执行前拒绝 |

- **关闭 gRPC 的自动重试**，重试由 `router` 决定，否则一次提交可能执行两次。
- proto 只新增字段，不复用编号；从第二个使用它的版本起，由 CI 检查兼容性。
- 异常信息和本模块的日志不包含 payload 与 `sink_config`。
- `status` 使用 `MessageStatus.value()`，`lifecycle` 使用枚举名的小写形式，如 `active`。
- `MessageState` 不传输 `attempt_id`、`attempt_epoch` 和 `lease_until`，它们只在 Leader 内部使用。

---

## 7. 验收

**最可能出错的情况**：

- 把所有 `UNAVAILABLE` 都当作"没有执行"，请求发出后断开连接时，转发方更换时间轮，产生两条消息；
- 超时后，服务端仍在执行，转发方却认为失败；
- 可空字段转换后变成空字符串或 0，例如 `delivered_at` 显示为 1970 年；
- 节点重启后地址改变，仍使用旧连接；
- 对方停机一段时间后恢复，但客户端还在长时间的退避中；
- 异常信息或 gRPC 日志中出现 payload 或 `sink_config`。

运行 `./scripts/verify.sh 03`：

| 编号 | 验收项 | 判定方式 |
|---|---|---|
| 1 | 领域对象与 proto 相互转换后，除 §6 说明不传输的字段外完全相等，包括全部可空字段为空和 64 KB 的 payload | 参数化测试 |
| 2 | §4.2 的各种结果分类正确 | 使用真实的服务端和 TCP 代理，分别制造拒绝连接、发出后断开、响应丢失、超时、并发已满和无法识别的响应 |
| 3 | 拒绝时，当前的 Leader 和哈希环能传回转发方 | 每种原因一个用例 |
| 4 | 一次调用最多执行一次 | 服务端计数，在 1,000 次随机断开连接的调用中，计数不超过调用次数 |
| 5 | 目标节点更换地址后，新请求发往新地址，正在执行的旧请求不受影响；同一节点复用一个连接；空闲 35 秒的连接仍然可用；没有响应的连接在 20 秒内断开；对方恢复后 3 秒内可以调用成功 | 使用 TCP 代理统计连接 |
| 6 | 停止时等待正在执行的请求，之后没有残留的线程 | 检查线程名 |
| 7 | 日志和异常信息中没有 payload 和 `sink_config` | 用特定的字符串提交，开启全部日志后搜索原文 |

---

## 8. 边界

**不做**：选择时间轮、更换和重试（08）；重新投递和减少时间轮的操作（14）；链路上下文的传递（13）；加密和身份验证，1.0 依赖网络隔离。

**允许修改的路径**：

```text
delaymesh-rpc/**
pom.xml
```

**需要停止并由维护者决定的情况**：需要在 proto 中表示具体的 Sink 类型；需要修改 01 的领域模型。

---

## 9. 附加约束

- 生成的代码不提交到仓库，也不出现在 `rpc` 模块之外，其他模块只使用第 5 节的 Java 接口。
- 转换代码遇到缺少的必填字段时报错，不使用默认值代替。proto3 不区分没有设置和默认值，因此规则如下：
  - 字符串 `message_id`、`sink_type`、`sink_config`、`destination`、`status`、`tw_id`、`node_id`、`host`、`lifecycle` 不能为空；
  - `created_at`、`deliver_at`、`next_attempt_at`、`grpc_port`、`epoch` 不能为 0；
  - 其他数值可以是 0，例如新消息的 `attempt` 和 `retry_count`，以及哈希环的版本。
- 结果中的 `state` 没有设置时传递为空，不检查它与结果类型是否匹配。

---

## 10. 交付物

- [ ] `leader.proto` 和构建配置；
- [ ] 转换代码、`RpcServer`、`LeaderClients` 的实现；
- [ ] 单元测试和使用 TCP 代理的集成测试；
- [ ] `CHANGELOG.md` 中的变更说明。

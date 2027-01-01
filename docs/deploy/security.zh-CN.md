# 安全

[English](security.md) | 简体中文

默认情况下，任何能访问节点的人都可以使用它，它也会投递到能访问的任何地址。节点启动时会对此告警。**生产环境必须设置 Token 和允许投递的目标，并隔离网络。**

## Token

| 配置项 | 保护的接口 |
|---|---|
| `DELAYMESH_API_TOKENS` | 业务 API，8080 端口的 `/api/v1` |
| `DELAYMESH_ADMIN_TOKENS` | 管理 API，8081 端口的 `/admin/v1` |

```console
openssl rand -hex 32
```

- 请求中携带 `Authorization: Bearer <token>`。两种 API 的 Token 不能互换。
- 每个 Token 为 16 ~ 256 个可见的 ASCII 字符，不能包含逗号。所有节点的 Token 必须相同。
- DelayMesh 不区分使用 Token 的人。持有业务 API Token 的任何人，只要知道消息 ID，就可以查询和取消该消息。
- `/health`、`/ready` 和 `/metrics` 始终不需要 Token，应通过网络限制访问。
- 请求不加密。DelayMesh 与调用方之间的网络不可信时，请在前面部署提供 TLS 的网关。

不中断服务更换 Token：

1. 在逗号后添加新的 Token，逐个重启节点；
2. 让所有调用方改用新的 Token；
3. 删除旧的 Token，逐个重启节点。

## 允许投递的目标

节点向哪里发送请求，由提交消息的人决定。没有名单时，可能被用来访问内部网络中的系统。**两份名单都必须设置**，即使只使用其中一种目标：

```yaml
DELAYMESH_SINK_HTTP_ALLOWED_HOSTS: "orders.example.internal,*.callbacks.example.internal,192.0.2.0/24"
DELAYMESH_SINK_KAFKA_ALLOWED_BOOTSTRAP: "kafka-1.example.internal:9092,kafka-2.example.internal:9092"
```

HTTP：

- 每项是域名、`*.` 加域名、IP 地址或网段，不含端口。`*.example.com` 不包括 `example.com` 本身。
- 填写域名时，无论它解析为哪个地址都允许；填写网段时，目标的全部地址都必须在网段内。
- 始终拒绝链路本地地址，其中包括云厂商提供凭证的 `169.254.169.254`。
- 只有设置了 `DELAYMESH_SINK_HTTP_ALLOW_LOOPBACK`，才允许投递到 `127.0.0.1` 等回环地址。**节点的其他地址不会被拦截**，因此名单不能包含节点，包括它们的域名和所在的网段，否则消息可以访问节点的 API。
- 不跟随重定向。

Kafka：

- 每项是 `host:port`，必须与请求中的完全一致。
- 只检查 bootstrap 地址。Broker 的地址由 Kafka 集群告知客户端，DelayMesh 无法检查。**只允许可信的 Kafka 集群。**
- 所有目标共用 `DELAYMESH_SINK_KAFKA_CLIENT_CONFIG` 指定的文件。其中有登录信息时，必须设置名单，否则任何人都可以用自己的服务器取得登录信息。

完全不使用 HTTP 或 Kafka 时，把对应的名单设为不存在的地址，如 `none.invalid` 或 `none.invalid:9092`。

## 签名

设置 `DELAYMESH_SINK_SIGNING_KEY` 后，接收方可以确认 HTTP 请求来自 DelayMesh，并且没有被修改。`X-DelayMesh-Signature` 的内容为：

```text
v1=<HMAC-SHA256 of "<message ID>.<timestamp>.<body>" in lowercase hexadecimal>
```

- 消息 ID 在 `X-DelayMesh-Message-Id` 中，时间戳在 `X-DelayMesh-Timestamp` 中，单位为毫秒。
- 用收到的请求体的原始字节计算签名，并使用固定时间的比较方法。
- 拒绝时间戳过旧的请求，例如超过 5 分钟，以限制他人重放看到的请求。
- 每次投递都重新签名，因此重试时的时间戳不同。用消息 ID 识别已经收到过的消息。

完整的接收程序见[接收消息](../guide/receiving.zh-CN.md)。测试自己的实现时，以下命令的结果应为 `a7793944a9d2f21aa4d79d14ca8540ef31daaa6eeae48e0bdf7982333a0e26b9`：

```console
printf '%s' '3-7.1750000000000.{"order":1}' | openssl dgst -sha256 -hmac 'example-signing-key'
```

所有目标共用一个密钥：知道密钥的接收方也能为其他接收方生成签名。更换密钥时，在全部节点重启完成之前，接收方需要同时接受新旧两个密钥。

## 隔离网络

- **9080 端口（gRPC）只对其他节点开放。** 它不加密，也没有 Token：能访问它的人都可以创建和取消消息。
- **8081 端口只对管理员和 Prometheus 开放。**
- Redis 和 ETCD 只对节点开放。Redis 中的内容都是明文：payload、请求的地址和 Header。
- 不要把任何端口直接暴露到公网。

在 Kubernetes 中，清单用 NetworkPolicy 实现前两项，只有网络插件支持时才有效。在主机上使用防火墙。

## 敏感配置

- 密码、Token 和密钥只能写入 Secret、环境变量，或其他人不能读取的 `conf/application.yml`。[配置](configuration.zh-CN.md)中标明了哪些配置项是敏感的。
- 日志不包含 payload、Token、密码和目标的配置。
- 投递目标需要认证信息时，它是消息的一部分，写在 `headers` 中，保存在 Redis 中，直到消息送达或被清除。

## 进程

- 镜像以用户 10001 运行，没有任何特权，只需要 `/tmp` 可写。清单符合 Kubernetes 的 `restricted` 标准。
- 插件在节点的进程中运行，拥有节点的全部权限，只应安装可信的插件。

请按照 [`SECURITY.md`](../../SECURITY.md) 报告漏洞。

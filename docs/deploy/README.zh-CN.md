# 部署 DelayMesh

[English](README.md) | 简体中文

DelayMesh 可靠地保存消息，到期时投递到 HTTP 或 Kafka 目标。投递语义是**至少一次**：接收方可能多次收到同一条消息，需要用消息 ID 识别重复。

## 选择部署方式

| 方式 | 适用场景 | 文档 |
|---|---|---|
| Docker Compose | 在一台电脑上试用和开发。启动三个节点和它们需要的全部依赖。**不能用于生产** | [快速开始](quick-start.zh-CN.md) |
| 主机安装包 | 装有 Java 21 的 Linux 服务器，例如由 systemd 管理 | [主机部署](host.zh-CN.md) |
| Kubernetes | 已有的集群，使用 Kustomize | [Kubernetes 部署](kubernetes.zh-CN.md) |

三种方式使用相同的程序和相同的配置项。主机和 Kubernetes 部署需要自行准备 Redis 和 ETCD；要投递到 Kafka 时，还需要 Kafka。DelayMesh 不包含它们。

生产环境至少运行三个节点。单个节点也能工作，但它停止期间不会投递任何消息。

## 用于生产之前

1. [运行要求](requirements.zh-CN.md)：对 Redis、ETCD、Kafka、时钟和网络的要求，以及容量估算。**Redis 配置错误会丢失消息。**
2. [安全](security.zh-CN.md)：Token、投递目标的名单、签名和网络隔离。**不配置 Token 和名单时，一切都是开放的。**
3. [配置](configuration.zh-CN.md)：全部配置项。
4. [运维](operations.zh-CN.md)：升级、扩容和缩容。
5. [运维手册](../runbooks/README.zh-CN.md)：出现故障时怎么处理。请在需要之前先读一遍。

Prometheus 告警和 Grafana 面板在 [`observability/`](../../observability/README.md) 中。应用怎样使用 DelayMesh，见[使用文档](../guide/README.zh-CN.md)。

## 发布内容

| 文件 | 内容 |
|---|---|
| `delaymesh-server-<version>.tgz` | 服务端和启动脚本 |
| `delaymesh-admin-web-<version>.tgz` | 管理台，静态网页 |
| `delaymesh-server-<version>.cdx.json`、`delaymesh-admin-web-<version>.cdx.json` | 安装包中的第三方库，CycloneDX 格式的 SBOM |
| `SHA256SUMS` | 以上文件的校验和 |

镜像与服务端安装包的文件相同。`docker-compose.yml` 和 `deploy/k8s/` 不单独打包，请从相同版本的标签的源码中取得。

也可以自己构建全部内容，需要仓库的克隆、JDK 21、Node.js 22.12 或更高版本，以及 Docker：

```console
./build/package.sh
./build/image.sh
./build/verify-dist.sh
```

完成后，文件在 `target/dist` 中，Docker 中有镜像 `delaymesh-server:<version>`。

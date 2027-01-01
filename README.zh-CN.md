# DelayMesh

[![CI](https://github.com/likun758/delay-mesh/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/likun758/delay-mesh/actions/workflows/ci.yml)
[![License](https://img.shields.io/badge/license-Apache%202.0-blue.svg)](LICENSE)
![Java 21](https://img.shields.io/badge/Java-21-blue.svg)

[English](README.md) | 简体中文

**可私有部署的延时投递服务。** 提交一条消息，指定到期时间和投递目标，DelayMesh 会可靠地保存它，到期后发送到 HTTP 接口或 Kafka topic。

[快速开始](#快速开始) · [工作原理](#工作原理) · [文档](#文档) · [参与贡献](#参与贡献)

> [!WARNING]
> **DelayMesh 尚不能用于生产。** 1.0 计划的功能都已实现并通过测试，但还没有在多台主机上测量性能，没有发布任何版本，也没有已知的生产使用。详见[项目状态](#项目状态)。

## 为什么需要 DelayMesh

很多业务需要在之后的某个时间做一件事：30 分钟后关闭未支付的订单、明天发送提醒、稍后重试失败的回调。常见的做法是反复扫描数据库表，或者使用消息队列的延时功能，但后者要求所有消费方都接入这个队列。

使用 DelayMesh，只需要一个 HTTP 请求：

```console
curl http://delaymesh.example.internal:8080/api/v1/messages \
  -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: close-order:12345' \
  -d '{
    "delay_seconds": 1800,
    "sink_type": "http",
    "sink_config": {"url": "https://shop.example.com/orders/close"},
    "payload": "eyJvcmRlcl9pZCI6MTIzNDV9"
  }'
```

`payload` 使用 Base64 编码，这里的内容是 `{"order_id":12345}`。投递目标收到的是解码后的内容。

## 特性

- **不限语言**：通过简单的 HTTP API 提交、查询和取消消息，可以请求任意节点。
- **延时 1 秒到 30 天**：每条消息都可以指定自己的到期时间。
- **先保存，再确认**：节点重启或故障后，消息仍然存在。
- **投递到 HTTP 和 Kafka**：失败后自动重试，最多 5 次；HTTP 请求可以签名。其他目标可以通过[插件](docs/guide/plugins.zh-CN.md)支持。
- **可以放心重试提交**：使用相同的 `Idempotency-Key`，只会创建一条消息。
- **高可用**：节点故障后，其他节点在约 10 秒内接管；新增节点会自动分担工作。
- **便于运维**：提供管理台、Prometheus 指标、Grafana 看板、告警规则、JSON 日志、OpenTelemetry 链路追踪和[故障处理手册](docs/runbooks/README.zh-CN.md)。

![管理台的消息列表](docs/images/admin-console.zh-CN.png)

## 是否适合你

| 你的需求 | 适合的工具 |
|---|---|
| 每条消息在各自的时间触发一个操作 | **DelayMesh** |
| 周期性的操作，例如"每周一" | 支持 cron 的调度平台 |
| 严格有序的消息，或消费组 | 消息队列 |
| 运行代码，或多个步骤的流程 | 任务队列或工作流引擎 |

选择之前需要了解：

- **投递语义是至少一次。** 接收方可能多次收到同一条消息，需要[根据消息 ID 识别重复](docs/guide/receiving.zh-CN.md#识别重复)。
- **不保证消息的顺序。**
- 消息内容最大 64 KB。
- 需要自行准备 Redis 和 ETCD。消息只保存在 Redis 中，因此 Redis 的[配置](docs/deploy/requirements.zh-CN.md#redis)决定了消息有多安全。
- DelayMesh 自身不提供 TLS，访问令牌和投递目标的名单默认都没有启用。请部署在可信的网络中，并阅读[安全文档](docs/deploy/security.zh-CN.md)。

与其他方案的比较见[行业调研](docs/init/01-industry-research.md)。

## 快速开始

以下步骤在本机启动三个节点和全部依赖。需要 Git、`curl`、Docker 25 和 Docker Compose 2.24 或更新的版本（4 GB 内存）、JDK 21、Node.js 22.12 或更新的版本，并且端口 8080、8088 和 8089 没有被占用。

1. 构建并启动 DelayMesh：

   ```bash
   git clone https://github.com/likun758/delay-mesh.git
   cd delay-mesh
   ./build/package.sh
   ./build/image.sh
   docker compose up --wait
   ```

2. 提交一条 5 秒后到期的消息。投递目标 `echo` 是一个 HTTP 服务，会记录收到的每个请求；`payload` 是 `Hello, DelayMesh!` 的 Base64 编码：

   ```bash
   curl http://127.0.0.1:8080/api/v1/messages \
     -H 'Content-Type: application/json' \
     -d '{
       "delay_seconds": 5,
       "sink_type": "http",
       "sink_config": {"url": "http://echo/orders"},
       "payload": "SGVsbG8sIERlbGF5TWVzaCE="
     }'
   ```

3. 5 秒后查看收到的内容，或打开管理台 <http://127.0.0.1:8088>：

   ```bash
   docker compose logs echo
   ```

4. 停止全部服务并删除消息：

   ```bash
   docker compose down --volumes
   ```

[完整版本](docs/deploy/quick-start.zh-CN.md)还介绍了 Kafka。这种方式没有设置密码，仅供试用。在主机或 Kubernetes 上安装，见[部署文档](docs/deploy/README.zh-CN.md)。

## 工作原理

![架构：业务系统向任意节点提交消息，Redis 保存消息，ETCD 协调节点，消息到期后投递](docs/images/architecture.zh-CN.svg)

1. 业务系统向任意节点提交消息。节点为消息选择一个**时间轮**；如果这个时间轮由其他节点负责，就把请求转发过去。
2. 消息写入 **Redis** 之后，才向业务系统确认。
3. 时间轮的 Leader 把未来一到两小时内到期的消息加载到内存，到期时投递，并把结果写回 Redis。

有两个或更多节点时，每个时间轮都有一个 Leader 和一个 Follower，位于不同的节点。节点通过 **ETCD** 选举出一个 Controller，由它分配时间轮，把故障节点上的时间轮交给其他节点，并保持各节点均衡。内存中的数据随时可以从 Redis 重建。

细节见[技术方案](docs/init/03-technical-design.md)。

## 文档

| 文档 | 内容 |
|---|---|
| [快速开始](docs/deploy/quick-start.zh-CN.md) | 在一台电脑上试用 DelayMesh |
| [使用文档](docs/guide/README.zh-CN.md) | API、幂等提交、接收消息、投递目标、插件和常见问题 |
| [部署文档](docs/deploy/README.zh-CN.md) | 主机和 Kubernetes 部署、运行要求、配置、安全和运维 |
| [故障处理手册](docs/runbooks/README.zh-CN.md) | 出现故障时怎么处理 |
| [可观测](observability/README.md)（英文） | 指标、告警和看板 |
| [OpenAPI](openapi/delaymesh-v1.yaml) | HTTP API 的完整契约 |
| [更新日志](CHANGELOG.md)（英文） | 每个版本的变化 |

设计文档：[需求](docs/init/02-requirements.md)、[技术方案](docs/init/03-technical-design.md)、[开发流程](docs/init/04-ai-development-guide.md)和[规格](docs/specs/README.md)。

## 项目状态

| 里程碑 | 内容 | 状态 |
|---|---|---|
| M0～M3 | 核心功能、高可用、HTTP 和 Kafka 投递、可观测、管理台 | 已完成 |
| M4 | 打包、部署和文档 | 已完成 |
| | 发布 beta、用户试用、多台主机上的性能测量 | 未完成 |
| 1.0 | 第一个稳定版本 | 计划中 |

1.0 发布之前，API 和配置项仍可能改变。

## 参与贡献

欢迎用中文或英文提问、报告问题和提交 PR，问题请提在 [issue](https://github.com/likun758/delay-mesh/issues) 中。现阶段最有帮助的，是按快速开始试用，并告诉我们你在哪一步遇到了困难。

构建和测试需要 JDK 21，集成测试还需要 Docker：

```bash
./mvnw verify
```

参与方式见 [CONTRIBUTING.md](CONTRIBUTING.md)，决策方式见 [GOVERNANCE.md](GOVERNANCE.md)。安全漏洞请按 [SECURITY.md](SECURITY.md) 私下报告。

## 许可证

[Apache License 2.0](LICENSE)

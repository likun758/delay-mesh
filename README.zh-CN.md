# DelayMesh

[English](README.md) | 简体中文

DelayMesh 是一个可私有部署的开源延时投递服务。提交一条消息，指定到期时间和投递目标，DelayMesh 的设计目标是可靠地保存它，并在到期后投递。

> [!WARNING]
> **DelayMesh 正在开发中，尚不能用于生产。** 目前集群可以保存消息，到期时通过 HTTP 和 Kafka 投递，并提供管理台。安装包和镜像需要自行构建，尚未发布任何版本。

## 当前状态

| 里程碑 | 目标 | 状态 |
|---|---|---|
| M0 | 工程基线：构建、规则和 CI | 已完成 |
| M1 | 单机核心：在单个节点上提交、查询、取消和投递 | 已完成 |
| M2 | 高可用：故障切换、交接和负载均衡 | 已完成 |
| M3 | HTTP 和 Kafka 投递、可观测、管理台 | 已完成 |
| M4 | 打包、部署，发布 1.0 | 进行中 |

1.0 做什么、不做什么，见[需求文档](docs/init/02-requirements.md)。

## 是否适合你

DelayMesh 用于在之后的某个时间执行一次的操作：30 分钟后关闭未支付的订单、发送提醒、重试回调。

它不是消息队列、定时任务平台或工作流引擎。投递语义是至少一次，因此接收方必须能处理重复消息。

## 构建

需要 Git 和 JDK 21。

```bash
git clone https://github.com/likun758/delay-mesh.git
cd delay-mesh
./mvnw verify
```

## 文档

| 文档 | 内容 |
|---|---|
| [快速开始](docs/deploy/quick-start.zh-CN.md) | 用 Docker Compose 在一台电脑上试用 DelayMesh |
| [使用文档](docs/guide/README.zh-CN.md) | 提交、取消和接收消息，编写插件 |
| [部署文档](docs/deploy/README.zh-CN.md) | 主机和 Kubernetes 部署、运行要求、配置、安全和运维 |
| [运维手册](docs/runbooks/README.zh-CN.md) | 出现故障时怎么处理 |

设计文档：

| 文档 | 内容 |
|---|---|
| [行业调研](docs/init/01-industry-research.md) | 现有方案，以及 DelayMesh 的位置 |
| [需求文档](docs/init/02-requirements.md) | 范围、功能和验收标准 |
| [技术方案](docs/init/03-technical-design.md) | 架构和关键机制 |
| [开发流程](docs/init/04-ai-development-guide.md) | 里程碑、迭代、评审和发布 |
| [规格](docs/specs/README.md) | 每个里程碑和迭代的规格 |

## 参与贡献

现阶段最需要的是对设计的反馈。参与方式见 [CONTRIBUTING.md](CONTRIBUTING.md)，报告安全漏洞见 [SECURITY.md](SECURITY.md)。

## 许可证

[Apache License 2.0](LICENSE)

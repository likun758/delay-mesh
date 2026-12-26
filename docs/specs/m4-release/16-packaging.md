# 迭代 16：打包与部署

> **里程碑**：M4 · **依赖**：15 · **执行方式**：`loop` · **最后更新**：2026-12-26
>
> 产物、Kubernetes 资源和配置见[技术方案 §14](../../init/03-technical-design.md#14-部署与运行)。

## 目录

- [1. 目标](#1-目标)
- [2. 设计说明](#2-设计说明)
- [3. 依赖](#3-依赖)
- [4. 功能与流程](#4-功能与流程)
  - [4.1 构建](#41-构建)
  - [4.2 TGZ](#42-tgz)
  - [4.3 镜像](#43-镜像)
  - [4.4 Kubernetes](#44-kubernetes)
  - [4.5 docker-compose](#45-docker-compose)
  - [4.6 部署文档](#46-部署文档)
- [5. 接口](#5-接口)
- [6. 数据与规则](#6-数据与规则)
- [7. 验收](#7-验收)
- [8. 边界](#8-边界)
- [9. 附加约束](#9-附加约束)
- [10. 交付物](#10-交付物)

---

## 1. 目标

一条命令从源码得到全部发布产物，并能用三种形态部署。完成后可以发布 `1.0.0-beta.1`。

对应 FR-10.1 ~ FR-10.4，以及 FR-10.5 所需的部署文档。

---

## 2. 设计说明

| 选择 | 理由 |
|---|---|
| 服务端打包为 `lib/` 中的多个 JAR，不使用单个可执行 JAR | 便于检查依赖和许可证，插件的 ClassLoader 也不需要处理嵌套的 JAR |
| 镜像直接使用 TGZ 的内容 | 保证两种形态的文件和启动方式一致 |
| 启动脚本使用 `exec` 启动 Java | 进程直接收到 SIGTERM，才能完成交接 |
| StatefulSet 而不是 Deployment | Pod 名稳定，可以作为 `node_id`；重启后能识别同名的旧进程 |
| 清单不包含自动扩缩容 | 减少节点后需要人工判断是否减少时间轮，自动缩容会造成反复交接 |
| 打包内容使用明确的清单 | 按排除规则打包，容易带上本地配置和测试依赖 |

---

## 3. 依赖

使用 08 的配置和健康检查、10 的退出过程、12 的插件目录和 15 的静态文件。

产出供 17 和发布工作流使用。

---

## 4. 功能与流程

### 4.1 构建

| 命令 | 产出（位于 `target/dist/`） |
|---|---|
| `build/package.sh <version>` | 两个 TGZ、SBOM 和 `SHA256SUMS` |
| `build/image.sh <version>` | 本地的多架构镜像（amd64、arm64），使用上一步的 TGZ |
| `build/verify-dist.sh <version>` | 检查全部产物，并各启动一次 |

脚本只在本地生成产物，不推送、不发布。版本号必须与 `pom.xml` 一致，工作目录有未提交的修改时拒绝构建正式版本。

### 4.2 TGZ

```text
delaymesh-server-1.0.0/
├── bin/delaymesh
├── conf/
│   ├── application.yml      # 全部配置项的示例，敏感项为空
│   └── delaymesh.env        # 环境变量示例
├── lib/
├── plugins/                 # 空目录
├── LICENSE、NOTICE、THIRD-PARTY.txt
└── VERSION
```

| `bin/delaymesh` | 行为 |
|---|---|
| `run` | 前台运行，日志输出到标准输出；容器使用它 |
| `start` | 后台运行，`/ready` 返回 200 后退出；60 秒内未就绪则返回失败并显示日志 |
| `stop` | 发送 SIGTERM，最多等待 60 秒。仍未退出时返回失败，不强制终止 |
| `status` | 0 表示就绪，1 表示运行但未就绪，3 表示没有运行 |

PID 文件记录进程的启动时间，`stop` 前先核对，避免终止碰巧使用了相同 PID 的其他进程。

### 4.3 镜像

- 基础镜像为只包含 JRE 21 的官方镜像，固定到摘要。
- 以 UID 10001 运行，根文件系统只读，只需要写入 `/tmp`。
- `ENTRYPOINT` 为 `bin/delaymesh run`。JVM 的堆默认为容器内存的 60%，可以用 `JAVA_TOOL_OPTIONS` 覆盖。

### 4.4 Kubernetes

`deploy/k8s/base` 包含[技术方案 §14.2](../../init/03-technical-design.md#142-kubernetes) 的资源，`deploy/k8s/overlays/example` 演示怎样设置地址、副本数和 Secret。

| 项 | 值 |
|---|---|
| `podManagementPolicy` | `Parallel`，节点之间没有启动顺序的要求 |
| `DELAYMESH_NODE_ID` | Pod 名 |
| `DELAYMESH_ADVERTISED_HOST` | `<Pod 名>.<Headless Service>.<命名空间>.svc` |
| 启动探针 | `/health`，最长 60 秒 |
| 就绪探针 | `/ready`，每 2 秒，失败 2 次 |
| 存活探针 | `/health`，每 10 秒，失败 6 次 |
| `terminationGracePeriodSeconds` | 60 |
| `PodDisruptionBudget` | `maxUnavailable: 1` |
| ServiceAccount | 不挂载令牌，DelayMesh 不访问 Kubernetes API |
| NetworkPolicy | 示例：gRPC 端口只对同一 StatefulSet 开放，管理端口只对指定的命名空间开放 |

存活探针不能使用 `/ready`，否则 Redis 故障会让所有节点反复重启。

### 4.5 docker-compose

启动三个 DelayMesh 节点、Redis、ETCD、Kafka、管理台和一个显示收到请求的 HTTP 服务。文件开头注明只用于试用和开发。允许访问的目标限制为这个 HTTP 服务和 Kafka。

### 4.6 部署文档

`docs/deploy/` 包含：快速开始、主机部署、Kubernetes 部署、配置参考、外部依赖的要求和容量估算、升级和扩缩容、安全。每一篇的命令都由验收脚本执行。

---

## 5. 接口

本迭代不增加 Java 或 HTTP 接口。对使用者公开的接口是 `bin/delaymesh` 的命令和退出码、配置项名称，以及清单中的资源名称。

---

## 6. 数据与规则

- TGZ 中的文件按固定顺序排列，时间戳取自提交时间，所有者为 0。同一提交构建两次，结果逐字节相同。
- `THIRD-PARTY.txt` 列出全部依赖和许可证。出现不兼容的许可证时构建失败。
- SBOM 使用 CycloneDX 格式，服务端和管理台各一份。
- 配置参考由示例文件和代码中的定义核对，缺少或多余时验收失败。
- 必填的配置没有默认值。清单和示例中使用明显的占位内容，如 `redis.example.internal`。
- 启动脚本能在 Linux 和 macOS 自带的 Bash 上运行，不依赖 systemd。

---

## 7. 验收

**最可能出错的情况**：

- 启动脚本没有使用 `exec`，SIGTERM 只发给了 Shell，节点没有交接就被强制终止；
- 存活探针依赖 Redis 或 ETCD；
- 镜像中的文件属于 root，以非 root 用户运行时无法读取插件目录；
- Headless Service 没有设置 `publishNotReadyAddresses`，节点启动时互相无法解析；
- `application.yml` 中的默认值与代码不一致；
- 打包时带上了 `test-support` 或本地的 `.env`。

运行 `./scripts/verify.sh 16`：

| 编号 | 验收项 | 判定方式 |
|---|---|---|
| 1 | 在干净的克隆中构建两次，校验和相同 | 脚本 |
| 2 | 产物的内容与清单一致；没有 Redis、ETCD、Kafka、`test-support`、密钥和本机路径 | 列出并搜索全部文件 |
| 3 | TGZ 在只有 JRE 的环境中，`start`、`status`、`stop` 正常，退出码符合 §4.2 | 容器中执行 |
| 4 | 镜像以非 root 用户、只读根文件系统运行；两种架构都能启动 | 容器中执行 |
| 5 | 清单通过 `kubectl apply --dry-run=server`，在 kind 中部署三个节点并投递一条消息 | kind |
| 6 | 删除一个 Pod 时完成交接，没有重复投递；退出耗时小于 60 秒 | kind |
| 7 | 停止 Redis 2 分钟，Pod 没有重启 | kind |
| 8 | 三种形态中，同一个配置项的名称和效果相同 | 对全部配置项执行 |
| 9 | `docker compose up --wait` 后，快速开始中的命令可以直接执行 | 脚本从文档中提取命令 |
| 10 | 缺少必填配置时，1 秒内退出并指出名称 | 三种形态 |

---

## 8. 边界

**不做**：Helm chart 和 Operator；自动扩缩容；部署 Redis、ETCD 和 Kafka 的生产清单；发布工作流和推送镜像（由维护者完成）；Windows 的启动脚本。

**允许修改的路径**：

```text
build/**
deploy/**
docs/deploy/**
delaymesh-server/pom.xml
Dockerfile
.dockerignore
docker-compose.yml
pom.xml
```

**需要停止并由维护者决定的情况**：需要修改业务代码才能部署；依赖的许可证不兼容；需要增加新的配置项。

---

## 9. 附加约束

- 脚本使用 `set -euo pipefail`，通过 ShellCheck。
- 下载的工具固定版本并核对校验和。
- 中文和英文的部署文档内容一致。

---

## 10. 交付物

- [ ] `build/` 中的脚本、启动脚本和示例配置；
- [ ] `Dockerfile`、`docker-compose.yml`；
- [ ] `deploy/k8s/`；
- [ ] `docs/deploy/` 的中英文文档；
- [ ] `CHANGELOG.md` 中的变更说明。

# 迭代 16：打包与部署

> **里程碑**：M4 · **依赖**：15 · **执行方式**：`loop` · **最后更新**：2026-12-31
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
| 只有一个配置文件 `conf/application.yml` | 环境变量可以覆盖其中的每一项，不需要第二个文件 |
| 长期在主机上运行时，由 systemd 等工具执行 `run` | `start` 不负责日志轮转和故障后重启，只用于试用和简单的场景 |

---

## 3. 依赖

使用 08 的配置和健康检查、10 的退出过程、12 的插件目录和 15 的静态文件。

产出供 17 和发布工作流使用。

---

## 4. 功能与流程

### 4.1 构建

| 命令 | 作用 |
|---|---|
| `build/package.sh` | 在 `target/dist/` 产出两个 TGZ、两份 SBOM 和 `SHA256SUMS`，并把管理台解压到 `target/dist/admin-web/` |
| `build/image.sh` | 用上一步的 TGZ 构建当前架构的镜像 `delaymesh-server:<version>` 并载入本机的 Docker。`--platform linux/amd64` 或 `linux/arm64` 指定架构，标签为 `<version>-amd64` 或 `<version>-arm64` |
| `build/verify-dist.sh` | 核对校验和与内容清单，再用 TGZ 和镜像各启动一次，检查 `/health` |

- 版本号取自根目录的 `pom.xml`，不作为参数。版本号不以 `-SNAPSHOT` 结尾，而工作目录有未提交的修改时，拒绝构建。
- `Dockerfile` 只复制文件，不执行命令，因此构建另一种架构不需要模拟器。维护者发布时分别推送两种架构，再合并为一个多架构标签。
- 脚本只在本地生成产物，不推送、不发布。产物不包含构建所在的路径和主机名。
- 任何一步失败时，不留下看似完整的 `SHA256SUMS`。
- `package.sh` 不运行测试，也不执行 Maven 的 `install`：`com.delaymesh` 的产物不能留在使用者的本地仓库中。
- `verify-dist.sh` 在产物的文件与 §4.2 的清单不同时失败，即使校验和正确。
- 脚本使用的文件放在 `build/package/`，其中 `application.yml` 就是产物中的 `conf/application.yml`，`delaymesh` 就是 `bin/delaymesh`。不能放在名为 `dist` 的目录中，`.gitignore` 会忽略它们。

### 4.2 TGZ

```text
delaymesh-server-<version>/
├── bin/delaymesh
├── conf/application.yml     # 全部配置项及默认值，都已注释；敏感项为空
├── lib/                     # 本项目和第三方的 JAR
├── plugins/                 # 空目录
├── LICENSE、NOTICE、THIRD-PARTY.txt
└── VERSION                  # 版本号和提交
```

`delaymesh-admin-web-<version>.tgz` 的顶层目录为 `delaymesh-admin-web-<version>/`，包含 15 的静态文件、`nginx/default.conf`、`LICENSE`、`NOTICE` 和 `THIRD-PARTY.txt`。

| `bin/delaymesh` | 行为 |
|---|---|
| `run` | 前台运行，日志输出到标准输出，不写入安装目录；容器和 systemd 使用它 |
| `start` | 后台运行，`/ready` 返回 200 后退出，返回 0。进程提前结束时立即返回 1；60 秒内未就绪时也返回 1，但**不终止进程**：它可能在等待 ETCD。两种情况都显示日志的最后 20 行。已经在运行时返回 1，不启动第二个 |
| `stop` | 发送 SIGTERM，最多等待 60 秒，退出后返回 0。仍未退出时返回 1，不强制终止。没有运行时返回 0 |
| `status` | 0 表示就绪，1 表示运行但未就绪，3 表示没有运行 |

- 无法识别的命令或多余的参数返回 2，并显示以 `Usage:` 开头的用法。`start` 和 `status` 就绪时输出 `Ready, process <PID>`；`start` 未就绪时输出日志的完整路径。
- 目录和 `bin/delaymesh` 的权限为 0755，其他文件为 0644。
- 除 Java 21 外，只使用 Bash 和 Linux、macOS 都自带的命令，不需要 `curl`。设置了 `JAVA_HOME` 时只使用它，否则使用 `PATH` 中的 Java。找不到或版本低于 21 时返回 1，错误信息包含 `Java 21`。
- 从任何目录、通过符号链接、安装路径含有空格时，都能运行。
- PID 和日志在安装目录的 `run/delaymesh.pid` 和 `logs/delaymesh.log`，由 `start` 创建。PID 文件的第一行是 PID，第二行是进程的启动时间；`stop` 和 `status` 先核对，避免把碰巧使用相同 PID 的其他进程当作 DelayMesh。
- `start` 和 `status` 需要知道管理端口：依次取环境变量 `DELAYMESH_MANAGEMENT_PORT`、`conf/application.yml` 中位于行首的同名项、8081。
- JVM 的参数通过环境变量 `JAVA_OPTS` 传入。不使用 `JAVA_TOOL_OPTIONS` 说明覆盖方法：命令行上的参数优先于它，无法用它覆盖脚本中的默认值。

### 4.3 镜像

- 基础镜像为官方的 `eclipse-temurin:21-jre`，固定到多架构的摘要。
- `Dockerfile` 只有一个阶段，`USER 10001:10001`。
- 以 UID 和 GID 10001 运行。根文件系统可以只读，只需要写入 `/tmp`。安装目录在 `/opt/delaymesh`，文件属于 root，其他用户可读，不可写。
- 入口为 `/opt/delaymesh/bin/delaymesh run`，Java 是 1 号进程，直接收到 SIGTERM。
- `JAVA_OPTS` 的默认值为 `-XX:MaxRAMPercentage=60`，可以用同名的环境变量替换。
- 添加插件时，把它的目录挂载到 `/opt/delaymesh/plugins/<名称>`。
- 带有 OCI 标准标签：标题 `DelayMesh`、描述、版本、提交、许可证和源码地址。没有设置的标签会继承基础镜像的值，例如标题 `ubuntu`。

### 4.4 Kubernetes

`deploy/k8s/base` 包含[技术方案 §14.2](../../init/03-technical-design.md#142-kubernetes) 的资源，`deploy/k8s/overlays/example` 演示怎样设置地址、副本数和 Secret。

| 项 | 值 |
|---|---|
| 名称 | StatefulSet、ConfigMap、Secret、ServiceAccount、PodDisruptionBudget 和 NetworkPolicy 都是 `delaymesh`。Service 有三个：`delaymesh`（8080）、`delaymesh-management`（8081）和 Headless 的 `delaymesh-nodes`（9080） |
| 镜像 | base 中是不带标签的 `delaymesh-server`，example 使用 `delaymesh-server:<version>`，由 overlay 用 `images` 替换为实际的仓库和版本 |
| `podManagementPolicy` | `Parallel`，节点之间没有启动顺序的要求 |
| `DELAYMESH_NODE_ID` | Pod 名 |
| `DELAYMESH_ADVERTISED_HOST` | `<Pod 名>.<Headless Service>.<命名空间>.svc` |
| `enableServiceLinks` | `false`。否则 Kubernetes 为每个 Service 注入环境变量，例如名为 `delaymesh-http` 的 Service 会使 `DELAYMESH_HTTP_PORT` 变成 `tcp://…`，与配置项冲突 |
| 配置 | ConfigMap 和 Secret 通过 `envFrom` 传入，键名就是配置项的名称。base 不包含必填项和 ConfigMap，example 用 `configMapGenerator` 生成，名称带内容的哈希，因此修改配置会触发滚动更新，其他 overlay 也可以合并。Secret 只引用，不创建 |
| 反亲和 | 优先分散到不同主机，不强制：只有一台主机时也能部署 |
| 资源 | 请求 1 核、2 GiB，内存上限 2 GiB，不限制 CPU |
| 安全上下文 | 非 root、只读根文件系统、禁止提升权限、去掉全部 capabilities，seccomp 为 `RuntimeDefault`；`/tmp` 为 `emptyDir` |
| 启动探针 | `/health`，最长 60 秒 |
| 就绪探针 | `/ready`，每 2 秒，失败 2 次 |
| 存活探针 | `/health`，每 10 秒，超时 5 秒，失败 6 次 |
| `terminationGracePeriodSeconds` | 60 |
| `PodDisruptionBudget` | `maxUnavailable: 1` |
| ServiceAccount | 在 Pod 上设置不挂载令牌，DelayMesh 不访问 Kubernetes API |
| NetworkPolicy | gRPC 端口只对同一 StatefulSet 开放，管理端口只对带有标签 `delaymesh.com/management: "true"` 的命名空间开放，业务端口不限制 |

存活探针不能使用 `/ready`，否则 Redis 故障会让所有节点反复重启。

滚动更新时，下一个 Pod 在前一个就绪后才停止；`minReadySeconds` 为 10，留出时间轮交接回来的时间。清单在 `restricted` 级别的 Pod 安全标准下可以部署。

### 4.5 docker-compose

`docker compose up --wait` 启动三个 DelayMesh 节点、Redis、ETCD、Kafka、管理台和一个在日志中显示收到的请求的 HTTP 服务。

- 使用本机已有的产物：镜像 `delaymesh-server:<version>`，以及 `target/dist/admin-web/` 中的管理台。它们可以由 §4.1 的脚本构建，也可以从发布页下载。环境变量 `DELAYMESH_IMAGE` 可以换成仓库中的镜像。
- 管理台使用 15 的 Nginx 示例，不另做镜像。
- 服务名为 `echo`（80 端口）、`kafka`（9092）、`redis`、`etcd`、`admin-web` 和 `delaymesh-1` ~ `delaymesh-3`。每个服务都使用带版本的镜像。
- `echo` 在日志中用一行显示消息的 ID 和内容。
- DelayMesh 节点以只读根文件系统运行，健康检查使用 `/ready`。
- 只有第一个节点的业务端口（8080）、管理台（8088）和 HTTP 服务（8089）对外开放，并且只绑定 `127.0.0.1`。
- 允许访问的投递目标限制为这个 HTTP 服务和 Kafka。
- 数据保存在命名卷中，`docker compose down` 后仍在，`down --volumes` 清除。
- 文件开头注明只用于试用和开发。
- `docker-compose.yml` 和 `deploy/k8s/` 不单独打包，使用者从对应标签的源码包中取得，部署文档中说明。

### 4.6 部署文档

`docs/deploy/` 中每篇都有英文 `<name>.md` 和中文 `<name>.zh-CN.md`：

| 文件 | 内容 |
|---|---|
| `README` | 三种形态怎样选择，以及各篇的入口 |
| `quick-start` | 从 docker-compose 启动，到投递并查询一条消息 |
| `host` | TGZ、systemd 示例、管理台和 Nginx |
| `kubernetes` | 准备 Secret 和 overlay、部署、验证、添加插件 |
| `configuration` | 全部配置项：名称、默认值、说明、是否敏感 |
| `requirements` | Redis、ETCD、Kafka、时钟和网络的要求，容量估算 |
| `operations` | 升级、扩容和缩容 |
| `security` | Token、投递目标的名单、签名、网络隔离 |

需要执行的命令写在标记为 `bash` 的代码块中，验收脚本直接从文档提取 `quick-start`、`host` 和 `kubernetes` 的命令并执行。只作说明、不应执行的命令使用标记 `console`。`host` 中提交消息的 `console` 代码块是例外：它以一行包含 `<message_id>` 的 `curl` 结束，验收填入真实的 ID 后执行，直到消息送达。

- 每篇的全部 `bash` 代码块按顺序在同一个 Shell 中执行，前一条失败时停止。`quick-start` 和 `kubernetes` 从仓库的根目录开始，`host` 从下载产物的目录开始；`quick-start` 最后清理全部容器和数据。
- 示例地址使用 `redis.example.internal:6379` 和 `http://etcd.example.internal:2379`，验收环境提供这两个名称。
- `host` 以 root 用户在只有 JRE 的 Linux 中执行，没有 `sudo` 和 `unzip`，文件名中直接写出版本号。它启动一个节点并显示状态。
- `kubernetes` 创建命名空间 `delaymesh`，对它启用 `restricted` 级别；创建名为 `delaymesh` 的 Secret，其中 `DELAYMESH_API_TOKENS` 和 `DELAYMESH_ADMIN_TOKENS` 各有一个随机的 Token；最后在集群中投递一条消息。接收消息的服务部署在另一个命名空间，不申请 CPU。Pod 就绪后，Service 的地址要稍后才生效，因此第一个请求在连接被拒绝时重试。最后不清理，清理的命令标记为 `console`。
- `quick-start` 从启动开始，构建镜像的命令标记为 `console`。`quick-start` 和 `host` 各在 5 分钟内执行完，`kubernetes` 在 10 分钟内。
- `quick-start` 和 `kubernetes` 显示消息的查询结果，其中包含 `"status":"delivered"`。
- `configuration` 的表格第一列是名称，第二列是默认值。英文用 `empty`、`required` 和 `host name` 表示空、必填和主机名，敏感项的说明包含 `secret`。
- 中文和英文的代码块逐字相同，包括注释。

---

## 5. 接口

本迭代不增加 Java 或 HTTP 接口。对使用者公开的接口是 `bin/delaymesh` 的命令和退出码、`JAVA_OPTS`、TGZ 的目录结构、配置项名称，以及清单中的资源名称。

---

## 6. 数据与规则

- TGZ 中的文件按固定顺序排列，时间戳取自提交时间，所有者为 0。同一提交在同一台电脑上构建两次，两个 TGZ 和 SBOM 逐字节相同。镜像不要求相同。
- `THIRD-PARTY.txt` 列出全部依赖和许可证。允许的许可证与 `.github/workflows/ci.yml` 中的相同；有多个可选时，其中一个在范围内即可。出现其他许可证时构建失败。jetcd 带入的 `javax.annotation-api`（CDDL 或 GPL）只在编译时需要，在根目录的 `pom.xml` 中排除。
- SBOM 使用 CycloneDX 的 JSON 格式，服务端和管理台各一份：`<产物名>.cdx.json`。不包含随机的序列号和构建时间。
- 许可证清单和 SBOM 列出的库和版本必须与产物中的一致：服务端以 `lib/` 中的 JAR 为准，管理台以 Vite 生成的 `licenses.txt` 为准。`npm sbom` 会漏掉同时被开发依赖使用的库，不能使用。
- `THIRD-PARTY.txt` 每个库一行，包含名称、版本和括号中的 SPDX 许可证标识，有多个时各用一对括号，例如 `(EPL-2.0) (LGPL-2.1-only) ch.qos.logback:logback-core 1.6.8`。内容来自 SBOM，不需要另外的插件。
- 新增的 Maven 插件只有 `maven-dependency-plugin` 和 `cyclonedx-maven-plugin`，版本在根目录的 `pom.xml` 中声明。它们不增加运行时的依赖。
- `conf/application.yml`、`configuration` 和[技术方案 §14.3](../../init/03-technical-design.md#143-配置) 中的配置项和默认值相同，缺少或多余时验收失败。
- 必填的配置没有默认值。清单和示例中使用明显的占位内容，如 `redis.example.internal`。
- 启动脚本能在 Linux 和 macOS 自带的 Bash（3.2）上运行，不依赖 systemd。

---

## 7. 验收

**最可能出错的情况**：

- 启动脚本没有使用 `exec`，SIGTERM 只发给了 Shell，节点没有交接就被强制终止；
- 存活探针依赖 Redis 或 ETCD；
- 镜像中的文件属于 root，以非 root 用户运行时无法读取插件目录；
- Service 的名称使 Kubernetes 注入了与配置项同名的环境变量；
- 启动脚本把其他进程当作 DelayMesh 终止；
- `PodDisruptionBudget` 或 `NetworkPolicy` 的选择器为空，对命名空间内的所有 Pod 生效：kustomize 不会填充它们；
- 示例或文档中的配置项名称写错：服务不会报告不认识的名称；
- Headless Service 没有设置 `publishNotReadyAddresses`，节点启动时互相无法解析；
- `application.yml` 中的默认值与代码不一致；
- 打包时带上了 `test-support` 或本地的 `.env`。

运行 `./scripts/verify.sh 16`，需要 Docker（包括 Compose，至少 4 个处理器和 9 GiB 内存）、Node.js 22.12、kind、kubectl、yq、`unzip`、`curl` 和 Perl。8080、8088 和 8089 端口必须空闲：

| 编号 | 验收项 | 判定方式 |
|---|---|---|
| 1 | 在干净的克隆中构建两次，TGZ 和 SBOM 的校验和相同；有未提交的修改时，拒绝构建正式版本 | 脚本 |
| 2 | 产物的内容与 §4.2 一致；没有 Redis、ETCD、Kafka 的服务端、`test-support`、测试依赖、密钥和本机路径；许可证和 SBOM 覆盖 `lib/` 中的全部第三方 JAR | 列出并搜索全部文件 |
| 3 | TGZ 在只有 JRE 的环境中，四个命令的行为和退出码符合 §4.2，包括提前结束、未就绪、PID 被其他进程使用、路径含有空格和重复启动 | 容器中执行 |
| 4 | 镜像以非 root 用户、只读根文件系统、去掉全部 capabilities 运行；收到 SIGTERM 后正常退出，退出码 143；`JAVA_OPTS` 可以替换。两种架构都能构建 | 容器中执行；另一种架构只检查架构和内容 |
| 5 | 清单通过 `kubectl apply --dry-run=server`，按文档在 kind 中部署三个节点并投递一条消息，节点所在的命名空间使用 `restricted` 级别 | kind |
| 6 | 持续提交和投递时删除一个 Pod，之后再滚动替换全部 Pod：完成交接，消息全部送达，没有重复投递；退出耗时小于 60 秒 | kind |
| 7 | 停止 Redis 2 分钟：Pod 没有重启，变为未就绪；恢复后自动就绪 | kind |
| 8 | 每个配置项在环境变量和 `conf/application.yml` 中的名称和效果相同，环境变量优先 | 对全部配置项执行：两种方式各设置一个有效值和一个无效值 |
| 9 | `docker compose up --wait` 后，快速开始中的命令可以直接执行；对外的端口只绑定 `127.0.0.1` | 从文档中提取命令 |
| 10 | 缺少必填配置时，退出并指出全部缺少的名称；容器在 10 秒内退出，Kubernetes 中包括调度在内不超过 60 秒 | TGZ、镜像和 kind |
| 11 | 中文和英文文档的代码块、配置项和链接相同 | 脚本比较 |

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

**需要停止并由维护者决定的情况**：需要修改业务代码才能部署；依赖的许可证不兼容；需要增加新的配置项；需要上面没有列出的依赖。

---

## 9. 附加约束

- 脚本使用 `set -euo pipefail`，通过 ShellCheck。
- 构建脚本不下载 Maven、npm 和 Docker 以外的工具。
- 中文和英文的部署文档内容一致。

---

## 10. 交付物

- [ ] `build/` 中的脚本、启动脚本和示例配置；
- [ ] `Dockerfile`、`docker-compose.yml`；
- [ ] `deploy/k8s/`；
- [ ] `docs/deploy/` 的中英文文档；
- [ ] `CHANGELOG.md` 中的变更说明。

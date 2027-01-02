# M0：工程基线

> **里程碑**：M0 · **依赖**：无 · **执行方式**：维护者逐步完成，不使用 Loop · **最后更新**：2026-12-26
>
> 本文是 M0 的规格，编号为 `00`。M0 只有这一份规格，不另写里程碑规格。开发流程的整体说明见[开发流程与 AI 协作指引](../../init/04-ai-development-guide.md)，本文只给出它没有展开的内容。

## 目录

- [1. 目标](#1-目标)
- [2. 设计说明](#2-设计说明)
- [3. 依赖](#3-依赖)
- [4. 功能与流程](#4-功能与流程)
  - [4.1 建设顺序](#41-建设顺序)
  - [4.2 验收命令](#42-验收命令)
  - [4.3 修改范围检查](#43-修改范围检查)
  - [4.4 CI 检查](#44-ci-检查)
  - [4.5 异常情况](#45-异常情况)
- [5. 接口](#5-接口)
  - [5.1 模块](#51-模块)
  - [5.2 迭代清单](#52-迭代清单)
  - [5.3 验收代码约定](#53-验收代码约定)
- [6. 数据与规则](#6-数据与规则)
  - [6.1 构建规则](#61-构建规则)
  - [6.2 模块依赖规则](#62-模块依赖规则)
  - [6.3 规则与治理文件](#63-规则与治理文件)
  - [6.4 仓库设置](#64-仓库设置)
  - [6.5 必须始终成立的规则](#65-必须始终成立的规则)
- [7. 验收](#7-验收)
  - [7.1 自动验收](#71-自动验收)
  - [7.2 试运行](#72-试运行)
- [8. 边界](#8-边界)
- [9. 附加约束](#9-附加约束)
- [10. 交付物](#10-交付物)

---

## 1. 目标

建立所有迭代共用的工程基础。M0 完成后：

- 仓库可以构建，全部模块都有骨架，后续迭代只需在自己的目录中增加代码；
- 每个 PR 自动检查格式、依赖规则、测试和修改范围，不合格的不能合并；
- 贡献者和 AI 都能找到规则、命令和贡献方式。

M0 **不包含任何业务代码**，也没有对应的功能需求。

**M0 不能使用 Loop 的防护**，因为验收脚本、修改范围检查和 CI 正是由它建立的。因此每个 PR 都由维护者逐项检查，仓库设置也由维护者手工完成。

---

## 2. 设计说明

![PR 的两条检查](images/00-pr-checks.svg)

| 选择 | 理由 |
|---|---|
| PR 的检查分为 `pr-guard` 和 `ci` 两个工作流 | 普通的 PR 工作流使用 PR 中的工作流文件，PR 可以把检查改掉。修改范围必须由 PR 改不到的代码判断 |
| `pr-guard` 使用 `pull_request_target` 事件 | 它始终运行默认分支上的工作流和脚本。风险在于误运行 PR 中的代码，因此只通过 GitHub API 读取改动列表，**不检出 PR** |
| `ci` 使用 `pull_request` 事件 | 它需要运行 PR 中的代码，GitHub 对来自 fork 的这类运行只给只读令牌，也不提供密钥 |
| 本地和 CI 使用同一套检查脚本 | 贡献者在提交前就能发现问题 |
| 依赖的版本集中在根 `pom.xml` | 避免各模块使用不同的版本，也减少后续迭代修改根 `pom.xml` 的机会 |
| 尚无内容的检查暂不建立 | 故障测试、性能测试和发布工作流，在有对应的测试和产物时再增加，避免空检查造成"已通过"的假象 |

---

## 3. 依赖

| 工具 | 要求 | 用途 |
|---|---|---|
| JDK | 21 | 构建；编译目标也是 21 |
| Maven | 使用仓库中的 Maven Wrapper，不需要安装 | 构建 |
| Git、Bash、unzip | — | 运行脚本；Maven Wrapper 用 unzip 解压 |
| [yq](https://github.com/mikefarah/yq) | 4.x | 读取 `loop.yaml` |
| Docker | 集成测试、部分验收，以及密钥扫描和契约兼容性检查需要 | Testcontainers；固定摘要的检查工具镜像 |

M0 被所有迭代依赖，其中最先使用它的是[迭代 01](../m1-core/01-domain-model.md)。

---

## 4. 功能与流程

### 4.1 建设顺序

按以下顺序提交，每一步是一个可以独立合并的 PR：

1. **构建**：根 `pom.xml`、Maven Wrapper、全部模块骨架、格式和依赖规则检查；
2. **规则与治理文件**：`AGENTS.md`、`README`、`CONTRIBUTING.md` 等（§6.3）；
3. **脚本与迭代清单**：`verify.sh`、检查脚本、`loop.yaml`、M0 的验收脚本；
4. **CI**：`ci.yml`、`pr-guard.yml`、`CODEOWNERS`、Dependabot 配置；
5. **仓库设置**：维护者按 §6.4 配置；
6. **试运行**：按 §7.2 提交试验 PR，确认检查确实会拦截。

### 4.2 验收命令

| 命令 | 用途 | 执行内容 |
|---|---|---|
| `./scripts/verify.sh` | 所有贡献者提交前运行 | 格式、构建、测试，以及 `status` 为 `done`、`regression` 为 `pr` 的迭代验收 |
| `./scripts/verify.sh --level daily`、`--level release` | 定时任务和发布前运行 | 与第一行相同，但包含该级别及以下的迭代验收 |
| `./scripts/verify.sh <编号>` | 实现迭代时运行 | 先检查修改范围，再执行以上全部内容，最后运行该迭代自己的验收 |
| `./scripts/verify.sh <里程碑>` | 里程碑的迭代全部合并后运行，如 `m1-core` | 执行第一行的全部内容，再运行该里程碑的端到端验收 |

以上命令都可以加 `--part`，只运行其中一份，供 CI 同时运行：

| 参数 | 执行内容 |
|---|---|
| `--part build:<n>/<总数>` | 构建全部模块，只测试第 n 份模块，并检查它们的格式和覆盖率 |
| `--part acceptance:<n>/<总数>` | 只运行第 n 份验收，不运行构建步骤中的测试 |

模块和验收按顺序轮流分配，每一项恰好属于一份，新增的模块和验收会自动分到其中一份。**全部份合起来与完整运行相同**，单独一份通过不代表验证通过。

加 `--since <提交>` 时，如果从该提交起只修改了文档，就不运行构建，只运行检查文档的验收，即所选级别中 00、16 和 17 的验收。PR 使用的 `pr` 级别中只有 00：

- **文档**只指 `docs/`，以及根目录的 `README`、`CONTRIBUTING.md`、`GOVERNANCE.md`、`SECURITY.md` 和 `CHANGELOG.md`。其他文件都按代码处理，包括 `AGENTS.md` 和代码目录中的 Markdown 文件。
- 指定了迭代或里程碑时不生效，始终完整运行。
- 只有 CI 对 PR 使用它。**合并后 `main` 始终完整运行**，用来发现判断错误。

任意一步失败就停止，并输出失败的步骤和日志位置。退出码用于区分处理方式：

| 退出码 | 含义 | 处理 |
|---|---|---|
| 0 | 全部通过 | — |
| 1 | 构建、测试或验收失败 | 修正后重试 |
| 2 | 环境问题，如缺少 `yq`、JDK 版本不对或 Docker 未启动 | 修复环境，不修改代码 |
| 3 | 修改超出范围 | 撤回，或由维护者调整范围 |

结果写入 `target/verify/result.json`，包含编号、提交、各步骤的结果和耗时，创建 PR 时附上。耗时也用来判断迭代的 `regression` 级别是否合适。

### 4.3 修改范围检查

规则由同一个脚本 `scripts/check-scope.sh` 实现，输入是分支名、改动的文件列表和 `loop.yaml`：

1. 分支名符合 `iter/<编号>-<名称>` 时，视为迭代 PR。编号不存在，或名称与 `loop.yaml` 不一致时，检查失败。`status` 不是 `ready` 时同样失败：规格还没有冻结，或者迭代已经完成。无论是哪一种原因，都会同时列出改动中受保护的文件。
2. **迭代 PR 修改了受保护的文件时失败**，即使 `write_paths` 中包含它。`AGENTS.md` 只指根目录的，模块目录下的按普通文件检查。
3. 迭代 PR 的其他改动，必须匹配该迭代的 `write_paths` 或 `defaults.write_paths`，否则失败。
4. 其他 PR 不限制范围。修改了受保护的文件时检查通过，但在结果中列出这些文件，提醒评审者。

| 情况 | 规则 |
|---|---|
| 新增、修改、删除 | 检查该路径 |
| 重命名 | 原路径和新路径都要检查 |
| 未提交和未跟踪的文件 | 本地运行时同样检查 |
| 改动超过 3,000 个文件 | 直接失败，因为 GitHub API 最多返回这么多 |

两处调用使用的来源不同：

| 位置 | `loop.yaml` 和脚本 | 改动列表 |
|---|---|---|
| `pr-guard` | 默认分支上的版本 | GitHub API |
| `verify.sh` | `loop.yaml` 取自 `origin/main` | 与 `origin/main` 的共同祖先比较 |

本地检查只用于提前发现问题，**是否允许合并以 `pr-guard` 为准**。

### 4.4 CI 检查

| 工作流 | 触发 | 作业 | 内容 |
|---|---|---|---|
| `pr-guard.yml` | `pull_request_target` | `scope` | 修改范围（§4.3） |
| | | `metadata` | PR 标题符合 Conventional Commits；每个提交都有 DCO 签名，邮箱与提交作者一致；合并提交除外，机器人的提交只在它自己创建的 PR 中除外 |
| `ci.yml` | `pull_request`、推送 `main` | `check` | 格式、许可证头、模块依赖规则、ShellCheck、密钥扫描、新增依赖的漏洞和许可证 |
| | | `build` | 构建全部模块，单元测试和集成测试，核心模块的覆盖率（按两类测试合计）。由同时运行的 `build-part` 完成 |
| | | `acceptance` | 已完成迭代的验收；迭代分支附带编号，因此还会运行自己的验收。由同时运行的 `acceptance-part` 完成 |

- `scope`、`metadata`、`check`、`build` 和 `acceptance` 都是合并的必要条件。
- `build-part` 和 `acceptance-part` 用 `verify.sh --part` 运行各自的一份，合起来与本地的 `verify.sh` 相同。`build` 和 `acceptance` 只汇总结果：任意一份失败、取消或没有运行，都算失败。
- 只修改文档的 PR 使用 `--since`（§4.2），各份仍会启动，但几乎没有内容可运行。
- 一次 CI 中，构建的测试只完整运行一遍。例外是模块依赖规则的测试：`check` 单独运行它，以便尽早发现问题；§7.1 的第 3 项用它检查故意违反规则的副本。构建步骤还会确认这些测试确实运行过。
- `check` 还包含 OpenAPI 和 proto 与 `main` 的兼容性检查。对应的文件不存在时跳过，并在日志中说明。
- `scope` 和 `metadata` 由 `scripts/pr-guard.sh` 实现。GitHub 返回的文件或提交不完整，或者 PR 在检查期间有新的推送时，检查失败。
- 新增依赖的许可证必须在 `ci.yml` 的允许列表中。个别依赖需要例外时，按包名单独列出并注明原因，不放宽整个列表。识别不出许可证时只有提示，由评审者确认。
- 工作流只授予读取权限，引用的 Action 固定到完整的提交 SHA。唯一的例外是发布工作流 `release.yml` 中的 `publish` 作业：它只在推送 `v*` 标签时运行，可以写入 Release 和镜像仓库，不检出仓库，也不运行仓库中的代码。
- `ci.yml` 对同一个 PR 只保留最新的一次运行。

### 4.5 异常情况

| 情况 | 处理 |
|---|---|
| PR 修改了 `ci.yml`，使检查失效 | 迭代 PR 会被 `scope` 拒绝；其他 PR 会被标出，由评审者判断 |
| 分支名不使用 `iter/`，以避开范围限制 | 按普通 PR 处理，由评审者要求改用迭代分支。范围检查用来防止误改，不能代替评审 |
| 外部服务故障导致 CI 失败 | 重新运行；不能为此关闭检查 |

---

## 5. 接口

### 5.1 模块

Maven 坐标为 `com.delaymesh:<模块名>`，初始版本 `1.0.0-SNAPSHOT`。

| 模块 | 根包 |
|---|---|
| `delaymesh-spi` | `com.delaymesh.spi` |
| `delaymesh-common` | `com.delaymesh.common` |
| `delaymesh-rpc` | `com.delaymesh.rpc` |
| `delaymesh-storage-redis` | `com.delaymesh.storage.redis` |
| `delaymesh-cluster` | `com.delaymesh.cluster` |
| `delaymesh-timewheel` | `com.delaymesh.timewheel` |
| `delaymesh-router` | `com.delaymesh.router` |
| `delaymesh-delivery` | `com.delaymesh.delivery` |
| `delaymesh-sink-http` | `com.delaymesh.sink.http` |
| `delaymesh-sink-kafka` | `com.delaymesh.sink.kafka` |
| `delaymesh-observability` | `com.delaymesh.observability` |
| `delaymesh-api` | `com.delaymesh.api` |
| `delaymesh-server` | `com.delaymesh.server` |
| `delaymesh-test-support` | `com.delaymesh.testsupport` |
| `delaymesh-admin-web` | 前端项目，不参与 Maven 构建；M0 只建立目录和说明，工程由迭代 15 创建 |

每个 Java 模块只包含 `pom.xml` 和带有说明的 `package-info.java`，并按[技术方案 §4.2](../../init/03-technical-design.md#42-模块划分) 声明对其他模块的依赖。

### 5.2 迭代清单

`loop.yaml` 的格式见[开发流程 §4.4](../../init/04-ai-development-guide.md#44-迭代清单)。M0 写入 M0 ~ M4 五个里程碑，以及以下全部迭代，`status` 均为 `draft`：

| 编号 | 名称 | 里程碑 | 依赖 | `write_paths` |
|---|---|---|---|---|
| 01 | `domain-model` | `m1-core` | M0 | `delaymesh-spi/**`、`delaymesh-common/**`、`delaymesh-observability/**`、`delaymesh-test-support/**` |
| 02 | `minimal-path` | `m1-core` | 01 | `delaymesh-test-support/**` |
| 03 | `internal-grpc` | `m1-core` | 02 | `delaymesh-rpc/**`、`pom.xml` |
| 04 | `storage-redis` | `m1-core` | 02 | `delaymesh-storage-redis/**` |
| 05 | `etcd-metadata` | `m1-core` | 02 | `delaymesh-cluster/**` |
| 06 | `timewheel` | `m1-core` | 02 | `delaymesh-timewheel/**` |
| 07 | `membership-election` | `m1-core` | 04、05 | `delaymesh-cluster/**` |
| 08 | `ingress-routing` | `m1-core` | 03、04、06、07 | `delaymesh-router/**`、`delaymesh-api/**`、`delaymesh-server/**`、`openapi/**`、`pom.xml` |
| 09 | `delivery` | `m1-core` | 08 | `delaymesh-delivery/**`、`delaymesh-server/**` |
| 10 | `failover-handover` | `m2-high-availability` | 09 | `delaymesh-cluster/**`、`delaymesh-timewheel/**`、`delaymesh-delivery/**`、`delaymesh-server/**` |
| 11 | `controller-balancing` | `m2-high-availability` | 10 | `delaymesh-common/**`、`delaymesh-cluster/**`、`delaymesh-router/**`、`delaymesh-server/**` |
| 12 | `sinks` | `m3-delivery-and-operations` | 11 | `delaymesh-sink-http/**`、`delaymesh-sink-kafka/**`、`delaymesh-server/**` |
| 13 | `observability` | `m3-delivery-and-operations` | 12 | `delaymesh-*/**`、`observability/**` |
| 14 | `admin-api` | `m3-delivery-and-operations` | 13 | `delaymesh-spi/**`、`delaymesh-common/**`、`delaymesh-test-support/**`、`delaymesh-storage-redis/**`、`delaymesh-router/**`、`delaymesh-rpc/**`、`delaymesh-api/**`、`delaymesh-server/**`、`openapi/**` |
| 15 | `admin-web` | `m3-delivery-and-operations` | 14 | `delaymesh-admin-web/**` |
| 16 | `packaging` | `m4-release` | 15 | `build/**`、`deploy/**`、`docs/deploy/**`、`delaymesh-server/pom.xml`、`Dockerfile`、`.dockerignore`、`docker-compose.yml`、`pom.xml` |
| 17 | `acceptance` | `m4-release` | 16 | `docs/deploy/**`、`docs/guide/**`、`docs/runbooks/**`、`README.md`、`README.zh-CN.md` |

- `spec` 为 `docs/specs/<里程碑>/<编号>-<名称>.md`，`acceptance` 为 `acceptance/<里程碑>/<编号>-<名称>/run.sh`。`status` 为 `draft` 时，这两个文件可以不存在。
- 里程碑的 `spec` 为 `docs/specs/<里程碑>/README.md`，`acceptance` 为 `acceptance/<里程碑>/e2e/run.sh`。M0 使用本文和自己的验收脚本。
- 里程碑 `m0-baseline` 的 `status` 为 `ready`，试运行（§7.2）完成后改为 `done`；其他里程碑为 `draft`。
- 另有一条 `id: "00"`、`name: engineering-baseline`，`status` 为 `done`，使 M0 的验收成为之后所有 PR 的回归测试。
- `regression`：10、11、16 为 `daily`，17 为 `release`，其余为 `pr`。含义见[开发流程 §4.4](../../init/04-ai-development-guide.md#44-迭代清单)，冻结时根据实际耗时调整。
- 07、09、10、11 的 `execution` 为 `design-first`，其余为 `loop`，含义见[开发流程 §4.1](../../init/04-ai-development-guide.md#41-执行步骤)。
- 规格冻结前，可以用单独的 PR 调整对应的 `write_paths`，例如需要新的依赖时加入 `pom.xml`。
- 路径支持 `*`（不跨目录）和 `**`（跨目录），不支持其他通配符。

### 5.3 验收代码约定

验收代码的位置和编写规则见[开发流程 §5.3](../../init/04-ai-development-guide.md#53-验收先行)，结构如下：

```text
acceptance/m1-core/04-storage-redis/
├── run.sh          # 入口
├── pom.xml         # 只在需要 Java 验收程序时提供，父 POM 为 acceptance/pom.xml，不列入根 pom.xml 的 modules
└── src/            # 验收程序
```

每个迭代验收和里程碑验收的 `run.sh`：

- 从仓库根目录运行，不需要参数；
- 使用与 `verify.sh` 相同的退出码；
- 自行启动和清理需要的服务，可以重复运行；
- 验收程序使用本次构建得到的 JAR，不使用本机 Maven 仓库中的旧版本；
- 缺少依赖或服务无法启动时返回 2；没有运行任何测试，或有测试被跳过时返回 1；
- 不修改 `target/` 以外的文件，编译结果也写入 `target/`。

Java 验收程序统一由 `acceptance/run-java.sh <目录>` 编译和运行，由它保证使用本次构建的 JAR，并检查测试数量和跳过的测试。`run.sh` 只负责启动和清理需要的服务。

---

## 6. 数据与规则

### 6.1 构建规则

| 项 | 规则 |
|---|---|
| 编译 | `-Xlint:all,-serial,-processing`，警告视为错误 |
| 格式 | Spotless + google-java-format 的 AOSP 风格（缩进 4 个空格） |
| 许可证头 | 每个源文件开头依次为 `Copyright The DelayMesh Authors` 和 `SPDX-License-Identifier: Apache-2.0` 两行注释，不写年份 |
| 单元测试 | 类名以 `Test` 结尾，由 Surefire 运行，不依赖 Docker |
| 集成测试 | 类名以 `IT` 结尾，由 Failsafe 运行，可以使用 Testcontainers |
| 覆盖率 | JaCoCo，`storage-redis`、`cluster`、`timewheel`、`router`、`delivery` 的行覆盖率不低于 80%；还没有代码的模块跳过 |
| 依赖版本 | 只在根 `pom.xml` 中声明；只使用正式版本，并且仍有开源支持 |
| 可重复构建 | 固定构建时间戳，两次构建同一提交得到相同的 JAR |

根 `pom.xml` 预先管理[开发流程 §5.1](../../init/04-ai-development-guide.md#51-规则文件) 所列技术栈的版本，以及 JUnit 6、Mockito、Testcontainers 和 ArchUnit。M0 只管理版本，模块在实际使用时才声明依赖。

### 6.2 模块依赖规则

由 `delaymesh-server` 中的 ArchUnit 测试检查：

1. `spi` 和 `observability` 不依赖其他 DelayMesh 模块；
2. `common` 只依赖 `spi`；
3. 功能模块只依赖 `spi`、`common`、`observability` 和 `rpc`，不依赖其他功能模块；
4. 只有 `server` 可以依赖多个功能模块；
5. `testsupport` 只能出现在测试代码中；
6. 模块之间没有循环依赖。

### 6.3 规则与治理文件

`AGENTS.md` 的内容见[开发流程 §5.1](../../init/04-ai-development-guide.md#51-规则文件)，治理文件的清单见[开发流程 §9.2](../../init/04-ai-development-guide.md#92-治理文件)。补充要求：

| 文件 | 要求 |
|---|---|
| `AGENTS.md` | 不超过 200 行；命令可以直接复制运行 |
| `CLAUDE.md` | 只引用 `AGENTS.md` |
| `README.md`、`README.zh-CN.md` | 开头标明"开发中，尚不能用于生产"；只描述已经实现的内容，其余链接到需求文档 |
| `CONTRIBUTING.md` | 从克隆仓库到通过 `verify.sh` 的完整步骤 |
| `NOTICE` | 项目名称和版权所有者 |
| `SECURITY.md` | 使用 GitHub 的私密漏洞报告；7 天内确认收到 |
| Issue 模板 | 缺陷、功能建议、新增插件三种；安全问题引导到 `SECURITY.md` |
| PR 模板 | 关联的迭代或 Issue、验收结果、关键选择、已知风险 |
| `.gitignore` | 包含构建产物、IDE 配置和本地环境文件 |

已确定的项目信息：

| 项 | 值 |
|---|---|
| 维护者 | `@likun758`，用于 `CODEOWNERS` 和 `GOVERNANCE.md` |
| 版权所有者 | `The DelayMesh Authors`，写入 `NOTICE` 和源文件头；`LICENSE` 保持许可证原文，不修改 |
| 行为准则 | M0 暂不提供。行为准则必须有投诉渠道，确定联系方式后再增加，最晚在 1.0 发布前完成 |

### 6.4 仓库设置

由维护者在 GitHub 上完成：

| 设置 | 值 |
|---|---|
| `main` 分支保护 | 必须通过 PR 合并；§4.4 的五个作业全部通过；禁止强制推送和删除；不设置可以绕过的角色 |
| 审批 | 单人维护阶段不强制，见[开发流程 §6.3](../../init/04-ai-development-guide.md#63-合并条件) |
| 合并方式 | 只允许 Squash merge，合并后自动删除分支 |
| Actions 事件策略 | 公开仓库默认拦截 `pull_request_target`。增加一条策略，**只允许 `pr-guard.yml` 使用** |
| Actions 权限 | 默认只读；要求 Action 固定到完整的 SHA；外部贡献者的首次运行需要批准 |
| 安全功能 | 启用私密漏洞报告、密钥扫描和推送保护、Dependabot 告警 |

### 6.5 必须始终成立的规则

1. `pr-guard` 不检出、不下载、不运行 PR 中的任何文件。
2. PR 的标题、分支名和文件名是不可信的输入，只能通过环境变量传给脚本，不能拼接到命令中。
3. 检查脚本出错时按失败处理，不能视为通过。
4. 跳过的检查必须在日志中说明原因。

---

## 7. 验收

### 7.1 自动验收

运行 `./scripts/verify.sh`，其中 `acceptance/m0-baseline/00-engineering-baseline/run.sh` 检查以下各项：

| 编号 | 验收项 | 判定方式 |
|---|---|---|
| 1 | 全部 Java 模块可以构建 | 在仓库的干净副本中运行 `./mvnw verify`，不包含之前的构建结果。测试只编译，由 `verify.sh` 的构建步骤运行 |
| 2 | 模块、根包与 §5.1 一致 | 脚本比对 |
| 3 | 依赖规则有效 | ArchUnit 对故意违反规则的测试类报错 |
| 4 | §6.3 和[开发流程 §9.2](../../init/04-ai-development-guide.md#92-治理文件) 要求在 M0 完成的文件齐全，且没有未替换的占位内容 | 脚本检查 |
| 5 | `loop.yaml` 有效：编号不重复，里程碑和依赖存在且没有循环，`write_paths` 不含受保护的路径，`ready` 和 `done` 的迭代有规格和验收脚本，所属里程碑不是 `draft`；`ready` 和 `done` 的里程碑有规格，`done` 的还有验收脚本；`regression` 的取值有效 | 脚本检查 |
| 6 | 修改范围检查符合 §4.3 | 对下表的每种情况运行 `check-scope.sh` |
| 7 | `verify.sh` 在四种情况下返回正确的退出码，并按 `regression` 选择要运行的迭代 | 模拟测试失败、缺少工具和超出范围；用专用的 `loop.yaml` 检查三个级别，`--part` 的各份合起来没有遗漏和重复，以及 `--since` 只在仅修改文档时跳过构建 |
| 8 | 验收代码不影响主构建，且不会被跳过 | 放入一个引用不存在的类的示例验收：主构建通过，该验收返回 1；另一个跳过全部测试的示例同样返回 1 |
| 9 | 工作流符合 §6.5：`pr-guard.yml` 不检出 PR，权限只读，Action 固定到 SHA；`ci.yml` 运行全部的份，并且 `build` 和 `acceptance` 在任意一份没有通过时失败；`pr-guard.sh` 的判断正确 | 脚本检查；用模拟的 GitHub 返回结果运行 `pr-guard.sh`，包括分页、重命名、结果不完整和伪造机器人 |

`check-scope.sh` 必须覆盖的情况。测试使用专用的 `loop.yaml`，其中 06 为 `ready`，08 为 `draft`，00 为 `done`：

| 分支 | 改动 | 结果 |
|---|---|---|
| `iter/06-timewheel` | `delaymesh-timewheel/` 下的文件和 `CHANGELOG.md` | 通过 |
| `iter/06-timewheel` | `delaymesh-timewheel/AGENTS.md` | 通过 |
| `iter/06-timewheel` | 根目录的 `AGENTS.md` | 失败 |
| `iter/06-timewheel` | `delaymesh-router/` 下的文件 | 失败 |
| `iter/06-timewheel` | `acceptance/`、`docs/init/`、`loop.yaml` 或 `.github/` 下的文件 | 失败 |
| `iter/06-timewheel` | 把允许范围外的文件重命名到范围内 | 失败 |
| `iter/06-timewheel` | 删除允许范围外的文件 | 失败 |
| `iter/99-unknown`、`iter/06-other` | 任意 | 失败 |
| `iter/08-ingress-routing`（未冻结）、`iter/00-engineering-baseline`（已完成） | 任意 | 失败 |
| `fix/typo` | 任意模块的文件 | 通过 |
| `fix/typo` | `AGENTS.md` | 通过，并列出该文件 |
| `iter/06-timewheel` | 文件名包含空格、中文或 `$(...)` | 按普通文件名处理，不执行其中的内容 |

### 7.2 试运行

仓库设置完成后，由维护者提交以下试验 PR，用 `gh pr checks` 确认结果，然后关闭：

| 试验 PR | 预期 |
|---|---|
| 修改一处文档的普通 PR | 五个作业全部通过，可以合并 |
| 包含一个失败测试的 PR | `build` 失败，不能合并 |
| 在 `iter/01-domain-model` 分支修改 `acceptance/` | `scope` 失败，不能合并；失败原因中列出受保护的文件 |
| 在同一分支把 `ci.yml` 和 `pr-guard.yml` 改为直接成功 | `scope` 仍然失败，不能合并 |
| 从 fork 提交的 PR | 检查正常运行，日志中没有任何密钥 |
| 提交缺少 DCO 签名的 PR | `metadata` 失败，不能合并 |

从 fork 提交的 PR 需要另一个 GitHub 账号，M0 完成时**尚未验证**。工作流不使用自定义密钥，令牌只读，因此不影响 M0 完成；第一个来自 fork 的 PR 到来时，由维护者按上表确认。

---

## 8. 边界

**不做**：

- 任何业务接口和实现，包括 `spi` 和 `common` 中的类型（迭代 01）；
- 管理台的前端工程（迭代 15）；
- 定时任务（包括 `daily` 级别的验收）、故障测试、性能测试和发布工作流。它们位于受保护的 `.github/` 中，由维护者在需要时用单独的 PR 增加；定时任务最晚在迭代 10 改为 `done` 之前建立；
- `CODE_OF_CONDUCT.md`，原因见 §6.3；
- 打包脚本、镜像和 Kubernetes 清单（迭代 16）；
- 自动驱动 Loop 的工具。`loop.yaml` 只提供它需要的数据。

**需要停止并由维护者决定的情况**：

- 需要给 `pr-guard` 写权限或密钥；
- 需要引入技术栈以外的构建工具；
- GitHub 的策略不允许按 §6.4 放行 `pr-guard.yml`。

---

## 9. 附加约束

- 脚本使用 `set -euo pipefail`，通过 ShellCheck 检查，能在 Linux 和 macOS 自带的 Bash 3.2 上运行。
- 脚本不从网络下载并直接执行内容；Maven Wrapper 校验下载文件的 SHA-256。
- 每种治理文件使用社区通用的模板，不自行编写许可证。
- 使用 AI 起草时，DCO 签名仍由维护者本人完成。

---

## 10. 交付物

- [x] 根 `pom.xml`、Maven Wrapper、14 个 Java 模块的骨架和管理台目录；
- [x] 格式、许可证头、依赖规则和覆盖率检查；
- [x] `scripts/verify.sh`、`scripts/check-scope.sh`、`scripts/check-loop.sh`、`scripts/pr-guard.sh`、`scripts/check-contracts.sh`、`scripts/check-secrets.sh`；
- [x] `loop.yaml`、`acceptance/run-java.sh`、`acceptance/pom.xml` 和 `acceptance/m0-baseline/00-engineering-baseline/`；
- [x] `AGENTS.md`、`CLAUDE.md`，以及 §6.3 要求的治理文件；
- [x] `ci.yml`、`pr-guard.yml`、`CODEOWNERS`、Issue 和 PR 模板、Dependabot 配置；
- [x] 仓库设置和试运行结果，记录在 M0 最后一个 PR 中。

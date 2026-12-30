# 迭代 15：管理台

> **里程碑**：M3 · **依赖**：14 · **执行方式**：`loop` · **最后更新**：2026-12-30
>
> 页面内容见[需求文档 §3.8](../../init/02-requirements.md#38-管理台fr-8)，技术选型见[技术方案 §12.5](../../init/03-technical-design.md#125-管理台)。

## 目录

- [1. 目标](#1-目标)
- [2. 设计说明](#2-设计说明)
- [3. 依赖](#3-依赖)
- [4. 功能与流程](#4-功能与流程)
  - [4.1 页面](#41-页面)
  - [4.2 状态与操作](#42-状态与操作)
  - [4.3 异常情况](#43-异常情况)
  - [4.4 刷新](#44-刷新)
- [5. 接口](#5-接口)
- [6. 数据与规则](#6-数据与规则)
- [7. 验收](#7-验收)
- [8. 边界](#8-边界)
- [9. 附加约束](#9-附加约束)
- [10. 交付物](#10-交付物)

---

## 1. 目标

管理员在浏览器中完成日常操作：找到一条消息，了解它为什么失败，处理后重新投递；查看时间轮和节点是否正常；节点永久减少后减少时间轮。

对应 FR-8。

---

## 2. 设计说明

| 选择 | 理由 |
|---|---|
| 管理台只是管理 API 的界面，不在浏览器中推断状态 | 避免与服务端的规则不一致 |
| 请求和类型由 `openapi/delaymesh-v1.yaml` 生成 | 接口变化时，构建直接失败 |
| 筛选条件保存在 URL 中，Token 和游标除外 | 可以收藏和分享查询，刷新后不丢失；刷新后回到第一页 |
| 路由放在 `#` 之后，如 `/#/messages` | 只需要能提供静态文件的服务，子路径和对象存储都不需要额外配置 |
| 点击"查询"或按回车后才查询，不随输入变化 | 减少请求，也不会显示只输入了一半的条件的结果 |
| 列表只提供"上一页 / 下一页" | 服务端使用游标，没有总数和页码 |
| 页面跟随浏览器语言显示中文或英文，默认英文 | 面向开源用户 |

---

## 3. 依赖

使用 14 的管理 API。构建需要 Node.js 22.12 或更高版本，浏览器测试使用本机已安装的 Chrome，不另外下载浏览器。

| 用途 | 依赖 |
|---|---|
| 页面 | `vue`、`vue-router`、`element-plus`、`openapi-fetch` |
| 构建 | `vite`、`@vitejs/plugin-vue`、`typescript` 5、`vue-tsc`、`openapi-typescript` |
| 检查和测试 | `oxlint`、`prettier`、`vitest`、`happy-dom`、`@playwright/test`、`@axe-core/playwright`、`@types/node` |

- 本迭代只能引入以上依赖。它们的全部间接依赖必须使用 CI 允许的许可证（`.github/workflows/ci.yml`）。`openapi-typescript` 间接依赖的 `argparse` 2 不符合，用 `package.json` 的 `overrides` 固定为 `^1.0.10`；它只用于 `js-yaml` 的命令行，这里不使用。
- 产出静态文件 `delaymesh-admin-web/dist/`，由 16 打包。

---

## 4. 功能与流程

### 4.1 页面

![管理台页面](images/15-admin-web.svg)

| 页面 | 路径（`#` 之后） | 说明 |
|---|---|---|
| 消息列表 | `/messages` | 筛选、翻页、按 `message_id` 直接打开详情、取消、单条和批量重新投递 |
| 消息详情 | `/messages/<message_id>` | 状态、时间、错误和最近 20 次投递（时间、结果、耗时和错误）；取消和重新投递 |
| 时间轮 | `/timewheels` | 分布、状态、生命周期和消息数；减少时间轮 |
| 集群 | `/cluster` | 节点、就绪状态、启动时间、Leader 数和 Follower 数，当前的 Controller |

其他路径转到 `/messages`。

**消息列表的查询**：

- 条件为到期时间的起止、状态、Sink 类型、业务标签和每页条数（20、50、100），对应 URL 参数 `from`、`to`、`status`、`sink_type`、`business_tag`、`limit`，名称和格式与 API 相同。没有填写的不出现在 URL 中，也不发送。
- 起止时间都为空时，由服务端使用默认范围，页面说明"过去 24 小时到未来 24 小时"。起止时间必须同时填写或同时为空，开始早于结束，跨度不超过 7 天；不符合时在输入框旁说明，不发送请求。URL 中的参数不合法时，忽略不合法的那一项；`from` 和 `to` 作为一组，`limit` 只接受页面上的三个值。
- 查询把条件写入 URL，再由 URL 触发，因此浏览器的后退、直接打开链接和点击"查询"的行为相同。条件没有变化时点击"查询"，重新加载第一页。
- 下一页使用服务端返回的游标，并带上与第一页相同的条件。页面在内存中记录已翻过的游标，用于"上一页"。条件改变后从第一页开始，不使用旧的游标。返回 `INVALID_CURSOR` 时回到第一页。
- 从详情页返回时回到原来的一页，并重新查询。

### 4.2 状态与操作

| 消息状态 | 可用的操作 |
|---|---|
| `pending` | 取消 |
| `failed` | 重新投递 |
| 其他 | 无 |

不可用的操作不显示按钮。选择框始终显示，不能选择时禁用。

- 批量操作只能选择当前页中 `failed` 的消息。完成后逐条显示结果，并重新查询当前页；失败且仍在当前页的保留选中，成功的取消选中。翻页或修改条件后清除全部选中，否则会重新投递已经看不到的消息。
- 取消、批量重新投递和减少时间轮需要二次确认，默认焦点不在确认按钮上。减少时间轮时，管理员必须自己填写节点数，页面只提示当前就绪的数量，不自动填入；填写不合法时，确认按钮仍可点击，点击后说明原因，不发送请求。完成后显示将要退出的时间轮，没有时说明"没有多余的时间轮"。
- 写操作进行中，禁用同一页面中的写操作按钮；消息列表和消息详情页在查询期间也禁用，两者之间没有间隙。否则写操作得到回答后、列表刷新前，旧的按钮会再次提交；翻页期间打开的确认框也会投递已经看不到的消息。双击只算一次点击（忽略 `detail` 大于 1 的 `click` 事件），因为结果提示和刷新可能使第二次点击落在另一条消息上。
- 查询期间，`filter-search` 仍可点击；翻页按钮禁用，直到得到回答，否则连续点击会重复记录游标，"上一页"回到错误的页。翻页失败时，页码不变。
- 写操作完成后重新查询所在的页面，不在本地修改状态。

### 4.3 异常情况

| 响应 | 页面 |
|---|---|
| 401 | 清除保存的 Token，显示输入框；输入后重新发送当前页面的查询，不自动重发写操作，并说明该操作没有执行 |
| 404 | 说明消息不存在或已超过保留期 |
| 409 | 取消和重新投递：说明状态已经改变，并重新查询。减少时间轮：显示服务端的说明，其中有实际的节点数，并重新查询，对话框保持打开 |
| 其他任何失败，发生在查询时 | 四个页面都显示错误和重试按钮，并保留同一条消息或相同条件的已有数据。显示服务端的说明、错误码和 `X-Request-Id`；响应不是 `ErrorResponse` 时（例如反向代理的 502），显示状态码 |
| 5xx、网络错误、超时或无法解析的响应，发生在写操作时 | 说明结果不明、可能已经执行，并重新查询；不自动重发，也不使用"失败"一类的说法 |
| 批量重新投递中的单条错误 | 按错误码说明；`STORAGE_UNAVAILABLE` 和 `INTERNAL_ERROR` 表示结果不明，`LEADER_UNAVAILABLE` 表示没有执行；其他错误码按"其他错误"处理 |
| 写操作的其他错误 | 显示服务端的说明、错误码和 `X-Request-Id` |
| 集群数据不是最新的（`connected` 为 `false`） | 提示数据可能过时，并显示更新时间 |
| 时间轮的 `pending`、`inflight` 为 `null` | 显示"—"，不显示 0 |
| 响应头 `X-DelayMesh-Unsupported` | 说明存储插件不支持列表和投递记录，而不是"没有数据" |

- 同时有多个请求返回 401 时，只显示一个输入框。使用旧 Token 的请求在输入新 Token 之后才返回 401 时，不清除新的 Token，用新的 Token 重新查询。显示输入框期间暂停自动刷新。
- Token 去掉两端的空白后，必须是可见的 ASCII 字符，否则在输入框旁说明，不发送请求。
- 列表页始终提示"列表可能有短暂延迟"，查看失败消息时除外。`has_more` 为真但本页没有结果时，提示继续查找，而不是"没有数据"。
- 查询的时限为 15 秒，写操作为 30 秒，长于服务端自己的时限。

### 4.4 刷新

默认不自动刷新。时间轮和集群页面可以开启每 10 秒刷新，页面不可见时暂停，重新可见时立即刷新一次。没有开启时，重新可见不刷新。上一次请求没有结束时不发出下一次。离开页面后停止，开关不保存。

切换页面、消息或条件时，取消未完成的查询，不再显示原来的消息或条件的数据，迟到的响应不能覆盖新的结果，未确认的对话框随页面关闭。写操作不取消。

---

## 5. 接口

运行时配置位于 `config.js`，与静态文件分开，部署时修改，不需要重新构建：

```js
window.DELAYMESH_CONFIG = {
  apiBaseUrl: "",      // 默认与页面同源；也可以是 "https://api.example.com" 或 "/delaymesh"
};
```

请求的地址为 `apiBaseUrl` 加上 `/admin/v1/...`，末尾多余的 `/` 忽略。`config.js` 缺失时使用默认值。

`package.json` 提供以下命令，由验收脚本和 16 使用：

| 命令 | 作用 |
|---|---|
| `npm run generate` | 由 `../openapi/delaymesh-v1.yaml` 生成类型 |
| `npm run check` | 先执行 `generate`，再进行类型检查、代码规范和格式检查 |
| `npm test` | 单元测试 |
| `npm run test:e2e` | 浏览器测试，使用模拟的响应 |
| `npm run build` | 先执行 `generate`，再生成 `dist/` |

验收从进程外操作页面，因此以下元素带有固定的 `data-testid`。它们位于可以操作的元素本身（输入框为 `input`，按钮为 `button`）。下拉框和开关是组件，可以位于组件的外层元素，其中有唯一的 `role="combobox"` 或 `role="switch"` 的元素。下拉框支持方向键和回车选择，选项为 `role="option"`，当前的一项由 `aria-activedescendant` 指出，顺序与下表一致。没有内容时，提示类的元素可以不存在，也可以隐藏。Element Plus 的 `ElTable` 不能给行设置 `data-testid`，因此表格使用原生的 `<table>`：

| 位置 | `data-testid` |
|---|---|
| 导航 | `nav-messages`、`nav-timewheels`、`nav-cluster` |
| 筛选 | `filter-from`、`filter-to`（接受 `YYYY-MM-DD HH:mm:ss`）、`filter-status`（下拉框：全部、`pending`、`delivering`、`delivered`、`failed`、`cancelled`）、`filter-limit`（下拉框：20、50、100）、`filter-sink-type`、`filter-business-tag`、`filter-search`、`filter-error` |
| 列表 | `open-message-id`（按回车打开）、`select-<message_id>`（`checkbox`）、`redeliver-selected`、`page-previous`、`page-next` |
| 消息行 | `message-<message_id>`（行）、其中的 `status`、`cancel`、`redeliver`、`open` |
| 提示 | `range-hint`（没有填写起止时间时的默认范围）、`delay-hint`、`continue-hint`、`empty`、`error`、`retry`、`unsupported`、`stale`、`not-found` |
| 操作结果 | `notice`（最近一次操作的结果）、`result-<message_id>`（批量操作的逐条结果） |
| 详情 | `message-detail`、`attempt-<序号>` |
| 时间轮、集群 | `timewheel-<tw_id>`、其中的 `status`、`lifecycle`、`pending`、`inflight`；`node-<node_id>`、其中的 `status`；`controller`；`auto-refresh`（开关，状态见 `aria-checked`） |
| 减少时间轮 | `shrink`、`shrink-node-count`（文本输入框）、`shrink-ready-count`、`shrink-error`（填写不合法或节点数不符的说明） |
| 对话框 | `confirm`、`confirm-cancel`；`token-input`、`token-submit`、`token-error` |

文案不作规定，验收通过 `data-value` 判断含义，它不受语言影响：

| 元素 | `data-value` |
|---|---|
| `status`、`lifecycle` | API 返回的原值 |
| `notice`、`result-<message_id>` | `done`（已执行）、`unknown`（结果不明）、`not-executed`（没有执行，包括 401）、`conflict`（状态已经改变）、`not-found`、`nothing-to-shrink`（没有多余的时间轮）、`error`（其他错误） |

批量重新投递得到回答时，`notice` 为 `done`，逐条的结果见 `result-<message_id>`。单条重新投递的 `notice` 为这一条的结果，不显示 `result-<message_id>`。取消和单条重新投递的 `notice` 包含 `message_id`，因为离开页面后仍可能显示结果。减少时间轮的 `notice` 包含将要退出的 `tw_id`。

---

## 6. 数据与规则

- Token 只保存在 `sessionStorage` 的 `delaymesh.admin.token` 中，不出现在 URL、日志和构建产物中。只发送到 `apiBaseUrl`。
- 时间按浏览器的时区显示，格式为 `YYYY-MM-DD HH:mm:ss`；元素的 `title` 为 UTC 的 ISO 8601 时间和毫秒值，如 `2026-12-30T06:00:00.123Z (1798610400123)`。查询使用毫秒。
- 服务端返回的文字一律作为纯文本显示，不使用 `v-html` 和 `innerHTML`。
- `message_id` 是任意文字，放入路径时必须编码。`.` 和 `..` 编码后仍会被浏览器当作目录处理，因此直接显示"不存在"，不发送请求。
- 浏览器的首选语言以 `zh` 开头时显示中文，否则显示英文，`<html lang>` 与之一致。文案集中在一处，两种语言的条目由类型检查保证相同。
- 不加载任何外部资源，可以在内网中使用。页面在以下内容安全策略下正常工作：`default-src 'none'; script-src 'self'; style-src 'self' 'unsafe-inline'; img-src 'self' data:; font-src 'self'; connect-src 'self'; base-uri 'none'; form-action 'none'; frame-ancestors 'none'`。跨域时，部署者在 `connect-src` 中加入 API 的地址。
- 资源的地址都是相对的，同一份 `dist/` 可以放在任意路径下。除 `index.html`、`config.js` 和 `licenses.txt` 外，文件名包含内容的哈希，可以长期缓存；这三个文件不缓存。
- Nginx 示例为 `delaymesh-admin-web/nginx/default.conf`，可以直接用作官方 Nginx 镜像的 `/etc/nginx/conf.d/default.conf`：监听 80 端口，页面位于 `/usr/share/nginx/html`，把 `/admin/v1/` 转发到 `http://delaymesh:8081`，设置上面的安全策略，缓存按上一条的规定。不存在的路径返回 404，不转到 `index.html`，因为路由在 `#` 之后；安全策略对错误响应也有效（`add_header` 使用 `always`）。转发的读取时限至少 30 秒，因为批量重新投递可能需要约 20 秒。转发时路径保持原样，否则编码过的 `message_id` 会改变；安全策略对所有页面和文件有效，`location` 中使用 `add_header` 时会丢失外层的设置。
- `dist/` 中包含打包进去的第三方软件的许可证文本 `licenses.txt`。

---

## 7. 验收

**最可能出错的情况**：

- 快速修改筛选条件时，先发出的请求后返回，显示了旧的结果；
- 修改条件后仍使用旧的游标；
- 401 后自动重发重新投递的请求；
- `business_tag` 或错误信息中的 HTML 被执行；
- 把"本页没有结果"显示为"没有数据"；
- 部署在子路径下时资源无法加载；
- 旧 Token 的 401 清除了刚输入的新 Token；
- 批量操作的响应丢失后，页面显示"失败"，管理员以为没有执行；
- 修改条件后，仍选中已经看不到的消息；
- 从一条消息直接切换到另一条时，显示前一条的数据，却对后一条执行操作。

运行 `./scripts/verify.sh 15`，需要 Docker、Node.js 和 Chrome：

| 编号 | 验收项 | 判定方式 |
|---|---|---|
| 1 | 从全新安装开始，§5 的全部命令通过；OpenAPI 文件去掉一个页面使用的字段后，`check` 失败 | 执行命令 |
| 2 | 四个页面的正常流程：查询、翻页、查看投递记录、取消、单条和批量重新投递、减少时间轮 | 浏览器连接真实的服务端，启用 Token |
| 3 | §4.1 ~ §4.4 的规则 | 浏览器测试，模拟响应 |
| 4 | 请求乱序返回时，显示最后一次查询的结果 | 控制响应的顺序 |
| 5 | 业务标签、错误信息和 `message_id` 中的 HTML 按原文显示 | 浏览器测试 |
| 6 | 构建产物中没有 Token、外部地址的请求和 source map；依赖的许可证都在允许的范围内 | 搜索 `dist/` 和 `package-lock.json`，并记录浏览器的全部请求 |
| 7 | 在根路径、子路径和跨域三种方式下都能使用，没有违反内容安全策略 | 浏览器测试，只提供静态文件，不处理未知路径 |
| 8 | 只用键盘可以完成筛选和重新投递；四个页面和对话框没有严重的无障碍问题 | axe，`serious` 和 `critical` |
| 9 | 中文和英文，以及两个时区 | 浏览器测试 |
| 10 | Nginx 示例能提供页面和转发请求，缓存和安全策略正确 | 官方 Nginx 镜像 |

---

## 8. 边界

**不做**：提交消息；显示 payload；监控图表，由 Grafana 提供；用户登录和权限；手机布局。

**允许修改的路径**：

```text
delaymesh-admin-web/**
```

**需要停止并由维护者决定的情况**：管理 API 缺少页面需要的数据；需要引入新的界面框架。

---

## 9. 附加约束

- 生成的客户端不提交到仓库。
- 依赖的版本由 `package-lock.json` 固定，下载地址为 `https://registry.npmjs.org/`，安装使用 `npm ci`。
- 管理台不属于 Maven 构建，由本迭代的验收检查；CI 在之后的每个 PR 中都会运行它。
- 业务代码不直接调用 `fetch`，只通过由生成的类型约束的客户端和一处公共的错误处理。
- 不引入状态管理和国际化的框架：页面之间没有共享状态，文案只是两个对象。

---

## 10. 交付物

- [ ] 管理台工程、四个页面和中英文文案；
- [ ] 单元测试和浏览器测试；
- [ ] Nginx 示例 `nginx/default.conf` 和模块的 `AGENTS.md`；
- [ ] `CHANGELOG.md` 中的变更说明。

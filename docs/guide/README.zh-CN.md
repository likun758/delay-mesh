# 使用 DelayMesh

[English](README.md) | 简体中文

把消息、时间和投递目标交给 DelayMesh，它会保存这条消息，到时间后发送给目标。目标可以是 HTTP 地址，也可以是 Kafka topic。

投递语义是**至少一次**：目标可能多次收到同一条消息，需要用消息 ID 识别重复。

## 是否适合你的场景

| 适合 | 不适合 | 替代方案 |
|---|---|---|
| 在之后的某个时间执行一次：30 分钟后关闭未支付的订单、明天发送提醒 | 周期性执行，例如“每周一” | 支持 cron 表达式的定时任务平台 |
| 延时 1 秒 ~ 30 天 | 更短或更长的延时 | 程序内的定时器，或数据库中的一张表 |
| 不超过 64 KB 的消息 | 大文件 | 把文件存到别处，在消息中传递地址 |
| 目标能处理重复的消息 | 绝不能重复执行，而目标又无法识别重复 | — |
| 消息之间互不依赖 | 消息必须按顺序到达 | 消息队列 |
| 通知另一个系统“时间到了” | 执行代码，或由多个步骤组成的流程 | 任务队列或工作流引擎 |

## 文档

| 文档 | 内容 |
|---|---|
| [API](api.zh-CN.md) | 提交、查询和取消消息，全部错误码，以及何时重试 |
| [幂等提交](idempotency.zh-CN.md) | 重复提交请求，而不产生第二条消息 |
| [接收消息](receiving.zh-CN.md) | 接收方要做什么：识别重复、验证签名、返回结果。附完整的接收程序 |
| [Sink](sinks.zh-CN.md) | HTTP 和 Kafka 目标的配置，以及投递错误 |
| [插件](plugins.zh-CN.md) | 为其他类型的目标编写和安装 Sink |
| [常见问题](faq.zh-CN.md) | 消息迟到、消息重复、各种限制 |

安装 DelayMesh 见[部署文档](../deploy/README.zh-CN.md)，生产环境出现故障时见[运维手册](../runbooks/README.zh-CN.md)。API 的完整定义在 [`openapi/delaymesh-v1.yaml`](../../openapi/delaymesh-v1.yaml) 中。

## 运行示例

示例需要 `curl`、`jq`，以及一个按[快速开始](../deploy/quick-start.zh-CN.md)启动的 DelayMesh。示例中的目标 `http://echo/` 和 `kafka:9092` 就在那个环境里。使用其他环境时，请换成它允许投递的目标。

先设置变量：

```console
export DELAYMESH_URL=http://127.0.0.1:8080
export DELAYMESH_TOKEN=none
```

| 变量 | 含义 |
|---|---|
| `DELAYMESH_URL` | 业务 API 的地址：任意节点或负载均衡器的 8080 端口 |
| `DELAYMESH_ADMIN_URL` | 管理 API 和指标的地址：节点的 8081 端口。只有运维手册使用 |
| `DELAYMESH_TOKEN` | 业务 API 的 Token，即 `DELAYMESH_API_TOKENS` 中的一个。快速开始的环境没有设置 Token，填任意值即可 |
| `DELAYMESH_ADMIN_TOKEN` | 管理 API 的 Token，即 `DELAYMESH_ADMIN_TOKENS` 中的一个。只有运维手册使用 |

同一篇文档中的命令请在同一个终端里从上到下执行，后面的命令会用到前面的结果。

# 规格

按里程碑分目录保存。每个目录的 `README.md` 是里程碑规格，其余文件是该里程碑的迭代规格；M0 只有一份规格。写法、草稿与冻结的规则见[开发流程 §3](../init/04-ai-development-guide.md#3-规格)，迭代的状态记录在根目录的 `loop.yaml` 中。

| 里程碑 | 目录 | 规格 |
|---|---|---|
| M0 工程基线 | `m0-baseline/` | [00 工程基线](m0-baseline/00-engineering-baseline.md) |
| M1 单机核心 | `m1-core/` | [里程碑规格](m1-core/README.md)<br>[01 领域模型与模块契约](m1-core/01-domain-model.md)<br>[02 最小链路](m1-core/02-minimal-path.md)<br>[03 内部 gRPC 接口](m1-core/03-internal-grpc.md)<br>[04 存储插件](m1-core/04-storage-redis.md)<br>[05 ETCD 元数据](m1-core/05-etcd-metadata.md)<br>[06 时间轮](m1-core/06-timewheel.md)<br>[07 集群成员与选举](m1-core/07-membership-election.md)<br>[08 接入与路由](m1-core/08-ingress-routing.md)<br>[09 投递核心](m1-core/09-delivery.md) |
| M2 高可用 | `m2-high-availability/` | [里程碑规格](m2-high-availability/README.md)<br>[10 故障切换与计划内交接](m2-high-availability/10-failover-handover.md)<br>[11 Controller 与负载均衡](m2-high-availability/11-controller-balancing.md) |
| M3 投递与运维 | `m3-delivery-and-operations/` | [里程碑规格](m3-delivery-and-operations/README.md)<br>[12 HTTP 和 Kafka Sink](m3-delivery-and-operations/12-sinks.md)<br>[13 可观测](m3-delivery-and-operations/13-observability.md)<br>[14 管理 API](m3-delivery-and-operations/14-admin-api.md)<br>[15 管理台](m3-delivery-and-operations/15-admin-web.md) |
| M4 发布 | `m4-release/` | [里程碑规格](m4-release/README.md)<br>[16 打包与部署](m4-release/16-packaging.md)<br>[17 完整验收](m4-release/17-acceptance.md) |

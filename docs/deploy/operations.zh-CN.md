# 运维

[English](operations.md) | 简体中文

在不停止服务的情况下升级 DelayMesh、增加和减少节点。

## 节点怎样停止

每条消息属于一个时间轮，每个时间轮有一个 Leader，即负责投递其中消息的节点。节点收到 SIGTERM 信号后：

1. 通过 `/ready` 报告未就绪；
2. 把自己的时间轮交接给其他节点，最多 15 秒；
3. 完成正在处理的请求和投递，投递最多等待 30 秒；
4. 离开集群并退出。

整个过程最长 60 秒，**请留出足够的时间**。部署文档已通过 `TimeoutStopSec` 和 `terminationGracePeriodSeconds` 设置。如果强制终止节点，消息不会丢失，但其他节点最多需要 10 秒才能接管，正在进行的投递会重复。

**每次只停止一个节点**，并等待其他节点全部就绪。交接需要另一个节点和 ETCD，ETCD 不可用时不要开始操作。

## 检查集群状态

```console
curl -fsS -H "Authorization: Bearer $admin_token" http://node-1.example.internal:8081/admin/v1/cluster
curl -fsS -H "Authorization: Bearer $admin_token" http://node-1.example.internal:8081/admin/v1/timewheels
```

每一步操作之前，确认 `connected` 为 `true`，全部节点的状态为 `ready`，并且每个时间轮的状态为 `running`，有 Leader 和 Follower。管理台也显示这些内容。在 Kubernetes 中，见[怎样访问管理 API](kubernetes.zh-CN.md)。

## 升级

先阅读发布说明。相邻的次版本之间可以滚动升级，例如从 1.0 到 1.1，不要跳过次版本。`1.0.0-beta.1` 等试用版本不保证这一点。

节点升级完成后，再升级管理台。

### 主机

逐个节点执行：

```console
tar -xzf delaymesh-server-<version>.tgz -C /opt
mv /opt/delaymesh-server-<version>/conf/application.yml /opt/delaymesh-server-<version>/conf/application.yml.default
cp -p /opt/delaymesh/conf/application.yml /opt/delaymesh-server-<version>/conf/
cp -Rp /opt/delaymesh/plugins/. /opt/delaymesh-server-<version>/plugins/
systemctl stop delaymesh
ln -sfn delaymesh-server-<version> /opt/delaymesh
systemctl start delaymesh
```

等待集群恢复正常（见上文），再继续下一个节点。新安装包中的配置文件现在名为 `conf/application.yml.default`，其中可能有新的配置项，请与自己的文件比较。

需要回退时，把链接 `/opt/delaymesh` 重新指向原来的目录，并重启节点。不能回退的版本会在发布说明中注明。

### Kubernetes

在 overlay 中修改 `newTag`，从新版本的源码中取得 `deploy/k8s/base` 的变化，然后应用：

```console
kubectl apply --kustomize deploy/k8s/overlays/production
kubectl --namespace delaymesh rollout status statefulset/delaymesh
```

Kubernetes 逐个更新 Pod，每个 Pod 就绪并保持 10 秒后才继续。新的 Pod 没有就绪时，更新停在这里。

## 增加节点

用与其他节点相同的配置启动新节点，或在 overlay 中调大 `replicas` 的 `count`。集群名、Token 和插件必须与其他节点相同，节点 ID 必须不同。

- 节点保持不变 30 秒后，一部分已有的时间轮交接给新节点，每次最多两个，并创建新的时间轮，不需要其他操作。
- 消息留在原来的时间轮中。已经写满的时间轮不会因此变小，因此**应在达到上限之前增加节点**。
- Redis 和投递目标的负载会增加。它们接近上限时，先扩容它们。

## 减少节点

1. 确认剩余的节点能承担全部负载，见[运行要求](requirements.zh-CN.md)。
2. **每次只停止一个节点**，等待集群恢复正常后再停止下一个。在主机上使用 `systemctl disable --now delaymesh`。在 Kubernetes 中，把 overlay 中的 `count` **减一**并应用，然后重复；一次减少多个时，Kubernetes 会同时停止多个 Pod。
3. 剩余的节点全部就绪后，把它们的数量告诉集群。多余的时间轮随后不再接收新消息：

```console
curl -fsS -X POST http://node-1.example.internal:8081/admin/v1/timewheels/shrink \
  -H "Authorization: Bearer $admin_token" \
  -H 'Content-Type: application/json' \
  -d '{"node_count": 3}'
```

数量与已就绪的节点数不一致时，请求被拒绝，返回 `NODE_COUNT_MISMATCH`，不做任何修改。这些时间轮继续投递已有的消息，之后被删除，在默认配置下最长约 37 天。节点下线不需要等待删除。

第 3 步不紧急。不执行时一切正常，只是每个节点的时间轮比平时多。**节点只是暂时离开时，不要执行这一步**，例如在升级期间。

DelayMesh 没有自动扩缩容：节点是否不再恢复需要人工判断，节点频繁增减也会造成反复交接。

## 停止整个集群

全部节点停止后，消息仍在 Redis 中，期间到期的消息在启动后投递。**停止超过 7 天时，它们会丢失。**

## 修改配置

节点在启动时读取配置。在所有节点上修改后，像升级一样逐个重启。不中断服务更换 Token 的方法见[安全](security.zh-CN.md)。

## 监控

Prometheus 从管理端口的 `/metrics` 采集指标。[`observability/`](../../observability/README.md) 提供告警、每条告警的处理方法和 Grafana 面板。还应对 Redis 的内存和 ETCD 设置告警。各种故障的处理步骤见[运维手册](../runbooks/README.zh-CN.md)。

日志每行是一个 JSON 对象，输出到标准输出。

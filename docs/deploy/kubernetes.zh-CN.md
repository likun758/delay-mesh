# Kubernetes 部署

[English](kubernetes.md) | 简体中文

用 Kustomize 部署三个 DelayMesh 节点，并投递第一条消息。

## 准备

- 一个集群，以及可以访问它的 `kubectl`。清单已在 Kubernetes 1.37 上测试。
- 3 个 CPU 和 6 GiB 尚未分配的内存：每个 Pod 请求 1 个 CPU 和 2 GiB 内存，内存上限为 2 GiB。
- Pod 能访问的 Redis 和 ETCD。请先阅读[对它们的要求](requirements.zh-CN.md)：Redis 配置错误会丢失消息。不要使用 Kubernetes 自己的 ETCD。
- 与部署版本相同的标签的源码。以下命令都在它的根目录中用 Bash 执行，还需要 `openssl`。

清单只包含 DelayMesh。每个 DelayMesh 集群需要单独的命名空间。

### 镜像

集群必须能拉取镜像。把它推送到自己的镜像仓库：

```console
docker tag delaymesh-server:1.0.0-SNAPSHOT registry.example.internal/delaymesh-server:1.0.0-SNAPSHOT
docker push registry.example.internal/delaymesh-server:1.0.0-SNAPSHOT
```

使用本地的 [kind](https://kind.sigs.k8s.io/) 集群时，直接载入：

```console
kind load docker-image delaymesh-server:1.0.0-SNAPSHOT
```

### Overlay

[`deploy/k8s/base`](../../deploy/k8s/base/kustomization.yaml) 包含在任何环境中都相同的内容，[`deploy/k8s/overlays/example`](../../deploy/k8s/overlays/example/kustomization.yaml) 补充需要自行决定的内容。为自己的集群复制一份，并在下面的命令中用它代替 `example`：

```console
cp -r deploy/k8s/overlays/example deploy/k8s/overlays/production
```

修改其中的 `kustomization.yaml`：

- 镜像的名称：`images` 中的 `newName`；
- 必填的 `DELAYMESH_REDIS_NODES` 和 `DELAYMESH_ETCD_ENDPOINTS`；
- 允许投递的目标，见[安全](security.zh-CN.md)。`receiver.delaymesh-example.svc` 只用于下面的第一条消息；
- 需要的其他配置项，见[配置](configuration.zh-CN.md)。不要把敏感内容写入这个文件。

## 创建命名空间和 Secret

清单符合 `restricted` 级别的 Pod 安全标准，因此可以对命名空间强制启用它：

```bash
kubectl create namespace delaymesh
kubectl label namespace delaymesh pod-security.kubernetes.io/enforce=restricted
```

Secret 的名称必须是 `delaymesh`，其中的键就是配置项的名称。下面的命令为业务 API 和管理 API 各生成一个随机的 Token；需要密码时，加入 `DELAYMESH_REDIS_PASSWORD` 等配置项。

```bash
kubectl --namespace delaymesh create secret generic delaymesh --from-env-file=<(
  printf 'DELAYMESH_API_TOKENS=%s\n' "$(openssl rand -hex 32)"
  printf 'DELAYMESH_ADMIN_TOKENS=%s\n' "$(openssl rand -hex 32)"
)
```

## 部署

```bash
kubectl apply --kustomize deploy/k8s/overlays/example
kubectl --namespace delaymesh rollout status statefulset/delaymesh --timeout 300s
```

三个节点全部就绪后，第二条命令返回。没有就绪时，查看原因：

```console
kubectl --namespace delaymesh get pods
kubectl --namespace delaymesh describe pod delaymesh-0
kubectl --namespace delaymesh logs delaymesh-0
```

- `CreateContainerConfigError`：缺少名为 `delaymesh` 的 Secret。
- Pod 反复退出：缺少配置项或配置项无效，日志会列出全部名称。
- Pod 在运行但没有就绪：无法访问 ETCD 或 Redis。

## 投递第一条消息

[`deploy/receiver`](../../deploy/receiver/kustomization.yaml) 是一个把收到的请求写入日志的 HTTP 服务，部署在命名空间 `delaymesh-example` 中：

```bash
kubectl apply --kustomize deploy/receiver
kubectl --namespace delaymesh-example rollout status deployment/receiver --timeout 120s
```

从接收服务的 Pod 中提交一条 5 秒后到期的消息，payload 是 `Hello, DelayMesh!` 的 Base64 编码。刚部署完成时，Service 的地址可能还没有生效，因此请求失败时会重试。有了 `Idempotency-Key`，重试不会产生第二条消息。

```bash
token=$(kubectl --namespace delaymesh get secret delaymesh \
  --output 'jsonpath={.data.DELAYMESH_API_TOKENS}' | base64 --decode)
message_id=$(kubectl --namespace delaymesh-example exec deployment/receiver -- \
  curl -fsS --retry 30 --retry-delay 1 --retry-connrefused \
  http://delaymesh.delaymesh.svc:8080/api/v1/messages \
  -H "Authorization: Bearer $token" \
  -H 'Content-Type: application/json' \
  -H "Idempotency-Key: first-message-$(date +%s)" \
  -d '{
    "delay_seconds": 5,
    "sink_type": "http",
    "sink_config": {"url": "http://receiver.delaymesh-example.svc/orders"},
    "payload": "SGVsbG8sIERlbGF5TWVzaCE="
  }' | sed 's/.*"message_id":"\([^"]*\)".*/\1/')
echo "$message_id"
```

然后查询它的状态，其中包含 `"status":"delivered"`：

```bash
sleep 10
kubectl --namespace delaymesh-example exec deployment/receiver -- \
  curl -fsS -H "Authorization: Bearer $token" \
  "http://delaymesh.delaymesh.svc:8080/api/v1/messages/$message_id"
```

以下是接收方收到的内容：

```bash
kubectl --namespace delaymesh-example logs deployment/receiver --tail 5
```

## 访问 API

| Service | 端口 | 谁可以访问 |
|---|---|---|
| `delaymesh` | 8080，业务 API | 集群中的所有 Pod |
| `delaymesh-management` | 8081，管理 API 和指标 | 带有标签 `delaymesh.com/management: "true"` 的命名空间 |
| `delaymesh-nodes` | 9080，gRPC | 只有节点自己 |

这些限制由 NetworkPolicy 实现，**只有集群的网络插件支持 NetworkPolicy 时才有效**。允许某个命名空间访问，例如 Prometheus 所在的命名空间：

```console
kubectl label namespace monitoring delaymesh.com/management=true
```

需要从自己的电脑上查看时，转发端口：

```console
kubectl --namespace delaymesh port-forward service/delaymesh-management 8081
```

然后在另一个终端中执行：

```console
admin_token=$(kubectl --namespace delaymesh get secret delaymesh \
  --output 'jsonpath={.data.DELAYMESH_ADMIN_TOKENS}' | base64 --decode)
curl -fsS -H "Authorization: Bearer $admin_token" http://127.0.0.1:8081/admin/v1/cluster
```

清单不包含管理台。需要在集群中运行时，在带有以上标签的命名空间中，用 Nginx 提供 `delaymesh-admin-web-<version>.tgz` 中的文件，并把 `nginx/default.conf` 中的 `http://delaymesh:8081` 替换为 `http://delaymesh-management.delaymesh.svc:8081`。

## 修改配置

修改 overlay 后重新应用。ConfigMap 的名称包含内容的哈希，因此 Pod 会逐个更新。修改 Secret 不会触发更新，需要自行重启：

```console
kubectl --namespace delaymesh rollout restart statefulset/delaymesh
```

配置有误时，第一个新的 Pod 不会就绪，其余的 Pod 继续使用原来的配置运行。

有的配置项是文件路径，例如 `DELAYMESH_SINK_KAFKA_CLIENT_CONFIG`，需要挂载卷。在 overlay 中加入以下内容，从名为 `delaymesh-kafka-client` 的 Secret 中取得文件 `client.properties`：

```yaml
patches:
  - patch: |
      apiVersion: apps/v1
      kind: StatefulSet
      metadata:
        name: delaymesh
      spec:
        template:
          spec:
            containers:
              - name: delaymesh
                env:
                  - name: DELAYMESH_SINK_KAFKA_CLIENT_CONFIG
                    value: /etc/delaymesh/kafka/client.properties
                volumeMounts:
                  - name: kafka-client
                    mountPath: /etc/delaymesh/kafka
                    readOnly: true
            volumes:
              - name: kafka-client
                secret:
                  secretName: delaymesh-kafka-client
```

## 添加插件

每个插件在 `/opt/delaymesh/plugins` 中有单独的目录。在 overlay 中加入以下内容，从包含该插件和 `cp` 命令的镜像中复制：

```yaml
patches:
  - patch: |
      apiVersion: apps/v1
      kind: StatefulSet
      metadata:
        name: delaymesh
      spec:
        template:
          spec:
            initContainers:
              - name: example-plugin
                image: registry.example.internal/example-plugin:1.0.0
                command: [cp, /example-sink.jar, /plugin/]
                securityContext:
                  allowPrivilegeEscalation: false
                  readOnlyRootFilesystem: true
                  capabilities:
                    drop: [ALL]
                volumeMounts:
                  - name: example-plugin
                    mountPath: /plugin
            containers:
              - name: delaymesh
                volumeMounts:
                  - name: example-plugin
                    mountPath: /opt/delaymesh/plugins/example
                    readOnly: true
            volumes:
              - name: example-plugin
                emptyDir: {}
```

这样，所有节点的插件都相同。插件拥有节点的全部权限，只应安装可信的插件。

## 删除

以下命令删除 DelayMesh 和接收服务，但不删除消息：它们保存在 Redis 中。

```console
kubectl delete namespace delaymesh-example
kubectl delete namespace delaymesh
```

升级、扩容和缩容见[运维](operations.zh-CN.md)。

# Deploy to Kubernetes

English | [简体中文](kubernetes.zh-CN.md)

Deploy three nodes of DelayMesh with Kustomize, and deliver a first message.

## Prepare

- A cluster, and `kubectl` with access to it. The manifests have been tested with Kubernetes 1.37.
- Three CPUs and 6 GiB of memory that are not reserved yet: each Pod requests 1 CPU and 2 GiB, and is limited to 2 GiB.
- Redis and ETCD that the Pods can reach. Read [what they have to provide](requirements.md) first: wrong settings of Redis can lose messages. Do not use the ETCD of Kubernetes itself.
- The source code of the tag with the version that you deploy. Run all commands in its root directory, with Bash. They need `openssl` as well.

The manifests only contain DelayMesh. Every cluster of DelayMesh needs a namespace of its own.

### The image

The cluster has to be able to pull the image. Push it to a registry of yours:

```console
docker tag delaymesh-server:1.0.0-SNAPSHOT registry.example.internal/delaymesh-server:1.0.0-SNAPSHOT
docker push registry.example.internal/delaymesh-server:1.0.0-SNAPSHOT
```

For a local cluster of [kind](https://kind.sigs.k8s.io/), load it instead:

```console
kind load docker-image delaymesh-server:1.0.0-SNAPSHOT
```

### The overlay

[`deploy/k8s/base`](../../deploy/k8s/base/kustomization.yaml) contains everything that is the same everywhere. [`deploy/k8s/overlays/example`](../../deploy/k8s/overlays/example/kustomization.yaml) adds what you have to decide. Copy it for your own cluster, and use the copy instead of `example` below:

```console
cp -r deploy/k8s/overlays/example deploy/k8s/overlays/production
```

Change in its `kustomization.yaml`:

- the name of the image, with `newName` below `images`;
- `DELAYMESH_REDIS_NODES` and `DELAYMESH_ETCD_ENDPOINTS`, which are required;
- the lists of allowed targets, see [Security](security.md). `receiver.delaymesh-example.svc` is only needed for the first message below;
- other settings if you need them, see [Configuration](configuration.md). Do not write secrets into this file.

## Create the namespace and the Secret

The manifests meet the standard `restricted` for the security of Pods, so the namespace can enforce it:

```bash
kubectl create namespace delaymesh
kubectl label namespace delaymesh pod-security.kubernetes.io/enforce=restricted
```

The Secret has to be called `delaymesh`. Its keys are the names of settings. This one contains random tokens for the business API and the admin API; add passwords such as `DELAYMESH_REDIS_PASSWORD` if you need them.

```bash
kubectl --namespace delaymesh create secret generic delaymesh --from-env-file=<(
  printf 'DELAYMESH_API_TOKENS=%s\n' "$(openssl rand -hex 32)"
  printf 'DELAYMESH_ADMIN_TOKENS=%s\n' "$(openssl rand -hex 32)"
)
```

## Deploy

```bash
kubectl apply --kustomize deploy/k8s/overlays/example
kubectl --namespace delaymesh rollout status statefulset/delaymesh --timeout 300s
```

The second command returns when all three nodes are ready. If they are not, look for the reason:

```console
kubectl --namespace delaymesh get pods
kubectl --namespace delaymesh describe pod delaymesh-0
kubectl --namespace delaymesh logs delaymesh-0
```

- `CreateContainerConfigError`: the Secret `delaymesh` is missing.
- The Pod ends again and again: a setting is missing or invalid. The log names all of them.
- The Pod runs, but does not become ready: it cannot reach ETCD or Redis.

## Deliver a first message

[`deploy/receiver`](../../deploy/receiver/kustomization.yaml) is an HTTP server that logs every request, in a namespace called `delaymesh-example`:

```bash
kubectl apply --kustomize deploy/receiver
kubectl --namespace delaymesh-example rollout status deployment/receiver --timeout 120s
```

Submit a message that is due in 5 seconds, from the Pod of the receiver. The payload is `Hello, DelayMesh!` in Base64. Right after the deployment, the address of the Service may not work yet, therefore the request is repeated if it fails. With the `Idempotency-Key`, this never creates a second message.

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

Then look at its state, which contains `"status":"delivered"`:

```bash
sleep 10
kubectl --namespace delaymesh-example exec deployment/receiver -- \
  curl -fsS -H "Authorization: Bearer $token" \
  "http://delaymesh.delaymesh.svc:8080/api/v1/messages/$message_id"
```

This is what the receiver got:

```bash
kubectl --namespace delaymesh-example logs deployment/receiver --tail 5
```

## Reach the APIs

| Service | Port | For whom |
|---|---|---|
| `delaymesh` | 8080, business API | Everybody in the cluster |
| `delaymesh-management` | 8081, admin API and metrics | Namespaces with the label `delaymesh.com/management: "true"` |
| `delaymesh-nodes` | 9080, gRPC | Only the nodes themselves |

A NetworkPolicy enforces this, **but only if the network plugin of the cluster supports network policies**. Allow a namespace, for example that of Prometheus:

```console
kubectl label namespace monitoring delaymesh.com/management=true
```

For a look from your own computer, forward the port:

```console
kubectl --namespace delaymesh port-forward service/delaymesh-management 8081
```

Then, in another terminal:

```console
admin_token=$(kubectl --namespace delaymesh get secret delaymesh \
  --output 'jsonpath={.data.DELAYMESH_ADMIN_TOKENS}' | base64 --decode)
curl -fsS -H "Authorization: Bearer $admin_token" http://127.0.0.1:8081/admin/v1/cluster
```

The manifests do not contain the admin console. To run it in the cluster, serve the files of `delaymesh-admin-web-<version>.tgz` with Nginx in a namespace with the label above, and replace `http://delaymesh:8081` in `nginx/default.conf` by `http://delaymesh-management.delaymesh.svc:8081`.

## Change settings

Change your overlay and apply it again. The name of the ConfigMap contains a hash of its content, so the Pods are replaced one after the other. A change of the Secret does not do this. Restart them yourself then:

```console
kubectl --namespace delaymesh rollout restart statefulset/delaymesh
```

If a setting is wrong, the first new Pod does not become ready, and the others keep running with the old ones.

A setting that is the path of a file, such as `DELAYMESH_SINK_KAFKA_CLIENT_CONFIG`, needs a volume. This part of an overlay takes the file `client.properties` from a Secret called `delaymesh-kafka-client`:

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

## Add a plugin

Every plugin has a directory of its own in `/opt/delaymesh/plugins`. This part of an overlay fills one from an image that contains the plugin and the command `cp`:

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

All nodes get the same plugins this way. A plugin has all permissions of the node, so only install those that you trust.

## Remove

This deletes DelayMesh and the receiver, but no messages: they are in Redis.

```console
kubectl delete namespace delaymesh-example
kubectl delete namespace delaymesh
```

For upgrades and for more or fewer nodes, see [Operations](operations.md).

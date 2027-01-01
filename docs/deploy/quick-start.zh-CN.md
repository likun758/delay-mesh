# 快速开始

[English](quick-start.md) | 简体中文

用 Docker Compose 启动 DelayMesh，投递一条消息并查看结果，需要几分钟。

投递语义是**至少一次**：目标可能多次收到同一条消息，需要用消息 ID 识别重复，见[接收消息](../guide/receiving.zh-CN.md)。

> **只用于试用和开发。** 这里没有密码、没有 Token，也没有副本。其他用途见[其他部署方式](README.zh-CN.md)。

## 准备

需要：

- Docker 25 或更高版本，Docker Compose 2.24 或更高版本，以及 4 GB 可供容器使用的内存；
- `curl`；
- 空闲的端口 8080、8088 和 8089；
- DelayMesh 的源码。以下命令都在它的根目录执行。

Docker Compose 使用本机上的服务端镜像和管理台。可以自己构建，需要 JDK 21 和 Node.js 22.12 或更高版本：

```console
./build/package.sh
./build/image.sh
```

也可以使用已发布的版本：把管理台解压到 `target/dist/admin-web`，并把环境变量 `DELAYMESH_IMAGE` 设为镜像在仓库中的名称：

```console
mkdir -p target/dist/admin-web
chmod 755 target/dist/admin-web
tar -xpzf delaymesh-admin-web-1.0.0-SNAPSHOT.tgz -C target/dist/admin-web --strip-components 1
export DELAYMESH_IMAGE=registry.example.internal/delaymesh-server:1.0.0-SNAPSHOT
```

## 启动

```bash
docker compose up --wait
```

全部就绪后命令返回。它启动三个 DelayMesh 节点、Redis、ETCD、Kafka、管理台，以及 `echo`：一个把收到的请求写入日志的 HTTP 服务。

## 提交消息

这条消息在 5 秒后到期，投递到 `echo`。payload 是 `Hello, DelayMesh!` 的 Base64 编码。

```bash
message_id=$(curl -fsS http://127.0.0.1:8080/api/v1/messages \
  -H 'Content-Type: application/json' \
  -d '{
    "delay_seconds": 5,
    "sink_type": "http",
    "sink_config": {"url": "http://echo/orders"},
    "payload": "SGVsbG8sIERlbGF5TWVzaCE=",
    "business_tag": "quick-start"
  }' | sed 's/.*"message_id":"\([^"]*\)".*/\1/')
echo "$message_id"
```

## 查看结果

```bash
sleep 10
curl -fsS "http://127.0.0.1:8080/api/v1/messages/$message_id"
```

返回的内容包含 `"status":"delivered"`。以下是接收方收到的内容，其中有消息的 ID：

```bash
docker compose logs echo
```

管理台的地址是 <http://127.0.0.1:8088>，可以查看这条消息和它的投递记录、时间轮和节点。

## 更多尝试

DelayMesh 可以通过 `kafka:9092` 访问 Kafka。下面的消息投递到名为 `orders` 的 topic，第二条命令读取它：

```console
curl -fsS http://127.0.0.1:8080/api/v1/messages \
  -H 'Content-Type: application/json' \
  -d '{
    "delay_seconds": 5,
    "sink_type": "kafka",
    "sink_config": {"bootstrap_servers": "kafka:9092", "topic": "orders"},
    "payload": "SGVsbG8sIERlbGF5TWVzaCE="
  }'
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka:9092 --topic orders --from-beginning --max-messages 1
```

其他目标会被拒绝，因为 `docker-compose.yml` 只允许 `echo` 和 `kafka:9092`。接下来请阅读[使用文档](../guide/README.zh-CN.md)：API、幂等提交、接收消息和插件。

## 停止

`docker compose down` 保留消息，下次启动后仍在。加上 `--volumes` 则会删除它们：

```bash
docker compose down --volumes
```

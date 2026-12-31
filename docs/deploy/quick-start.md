# Quick start

English | [简体中文](quick-start.zh-CN.md)

Start DelayMesh with Docker Compose, let it deliver a message, and look at the result. This takes a few minutes.

Delivery is **at least once**: a target can get the same message more than once, and has to recognize it by its ID. See [Receive messages](../guide/receiving.md).

> **Only for trying it out and for development.** There are no passwords, no tokens and no replicas. For everything else, see [the other ways to deploy](README.md).

## Prepare

You need:

- Docker 25 or newer with Docker Compose 2.24 or newer, and 4 GB of memory for the containers;
- `curl`;
- the free ports 8080, 8088 and 8089;
- the source code of DelayMesh. Run all commands in its root directory.

Docker Compose uses the image of the server and the admin console from this computer. Build them, which needs JDK 21 and Node.js 22.12 or newer:

```console
./build/package.sh
./build/image.sh
```

Or take them from a release: unpack the admin console into `target/dist/admin-web`, and set the environment variable `DELAYMESH_IMAGE` to the name of the image in the registry:

```console
mkdir -p target/dist/admin-web
chmod 755 target/dist/admin-web
tar -xpzf delaymesh-admin-web-1.0.0-SNAPSHOT.tgz -C target/dist/admin-web --strip-components 1
export DELAYMESH_IMAGE=registry.example.internal/delaymesh-server:1.0.0-SNAPSHOT
```

## Start

```bash
docker compose up --wait
```

The command returns when everything is ready: three nodes of DelayMesh, Redis, ETCD, Kafka, the admin console, and `echo`, an HTTP server that logs every request.

## Submit a message

This message is due in 5 seconds and goes to `echo`. The payload is `Hello, DelayMesh!` in Base64.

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

## Look at the result

```bash
sleep 10
curl -fsS "http://127.0.0.1:8080/api/v1/messages/$message_id"
```

The answer contains `"status":"delivered"`. This is what the receiver got, with the ID of the message:

```bash
docker compose logs echo
```

The admin console at <http://127.0.0.1:8088> shows the message with its deliveries, the time wheels and the nodes.

## More to try

Kafka is reachable for DelayMesh as `kafka:9092`. This message goes to the topic `orders`, and the second command reads it:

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

Other targets are rejected, because `docker-compose.yml` only allows `echo` and `kafka:9092`. The [guide](../guide/README.md) continues from here: the API, idempotent submissions, receivers and plugins.

## Stop

`docker compose down` keeps the messages for the next start. With `--volumes`, it deletes them:

```bash
docker compose down --volumes
```

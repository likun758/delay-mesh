# DelayMesh

[![CI](https://github.com/likun758/delay-mesh/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/likun758/delay-mesh/actions/workflows/ci.yml)
[![License](https://img.shields.io/badge/license-Apache%202.0-blue.svg)](LICENSE)
![Java 21](https://img.shields.io/badge/Java-21-blue.svg)

English | [简体中文](README.zh-CN.md)

**A self-hosted service that delivers a message later.** Give DelayMesh a message, a time and a target. It stores the message durably, and sends it to an HTTP endpoint or a Kafka topic when the time has come.

[Quick start](#quick-start) · [How it works](#how-it-works) · [Documentation](#documentation) · [Contributing](#contributing)

> [!WARNING]
> **DelayMesh is not ready for production yet.** All features planned for 1.0 are implemented and tested, but its performance has not been measured on several computers, nothing has been released, and we know of no production use. See the [status](#status).

## Why DelayMesh

Many applications have to do something once, at a later time: close an unpaid order after 30 minutes, send a reminder tomorrow, repeat a failed callback. The usual solutions are a table that is scanned again and again, or the delay feature of a message queue that every consumer then has to use.

With DelayMesh, this is one HTTP request:

```console
curl http://delaymesh.example.internal:8080/api/v1/messages \
  -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: close-order:12345' \
  -d '{
    "delay_seconds": 1800,
    "sink_type": "http",
    "sink_config": {"url": "https://shop.example.com/orders/close"},
    "payload": "eyJvcmRlcl9pZCI6MTIzNDV9"
  }'
```

The payload is Base64, here for `{"order_id":12345}`. The target gets the decoded bytes.

## Features

- **Any language.** Submit, find and cancel messages with a small HTTP API, on any node.
- **Delays from 1 second to 30 days.** Every message has its own time.
- **Stored before it is confirmed.** Messages survive restarts and failures of nodes.
- **HTTP and Kafka targets**, with up to 5 automatic retries. HTTP requests can be signed. Other targets can be added as [plugins](docs/guide/plugins.md).
- **Safe to submit again.** Requests with the same `Idempotency-Key` create only one message.
- **High availability.** When a node fails, others take over its work within about 10 seconds. New nodes get their share automatically.
- **Made for operation.** An admin console, Prometheus metrics, a Grafana dashboard, alerts, JSON logs, OpenTelemetry traces and [runbooks](docs/runbooks/README.md).

![The message list of the admin console](docs/images/admin-console.png)

## Is it the right tool?

| You need | Use |
|---|---|
| One action per message, at its own time | **DelayMesh** |
| Actions that repeat, such as "every Monday" | A scheduler with cron expressions |
| Messages in a strict order, or consumer groups | A message queue |
| To run code, or processes with several steps | A task queue or a workflow engine |

What to know before you choose it:

- **Delivery is at least once.** A target can get a message more than once, and has to [recognize it by its ID](docs/guide/receiving.md#recognize-repetitions).
- **The order of messages is not kept.**
- A payload has at most 64 KB.
- You provide Redis and ETCD. Redis is the only place where messages are stored, so its [settings](docs/deploy/requirements.md#redis) decide how safe they are.
- It has no TLS of its own, and access tokens and the lists of allowed targets are off by default. Run it in a network that you trust, and read about its [security](docs/deploy/security.md).

The [industry research](docs/init/01-industry-research.md) (in Chinese) compares DelayMesh with other solutions.

## Quick start

This starts three nodes and everything they need on your computer. You need Git, `curl`, Docker 25 or newer with Docker Compose 2.24 or newer and 4 GB of memory, JDK 21, Node.js 22.12 or newer, and the free ports 8080, 8088 and 8089.

1. Build and start DelayMesh:

   ```bash
   git clone https://github.com/likun758/delay-mesh.git
   cd delay-mesh
   ./build/package.sh
   ./build/image.sh
   docker compose up --wait
   ```

2. Submit a message that is due in 5 seconds. Its target `echo` is an HTTP server that logs every request, and the payload is `Hello, DelayMesh!` in Base64:

   ```bash
   curl http://127.0.0.1:8080/api/v1/messages \
     -H 'Content-Type: application/json' \
     -d '{
       "delay_seconds": 5,
       "sink_type": "http",
       "sink_config": {"url": "http://echo/orders"},
       "payload": "SGVsbG8sIERlbGF5TWVzaCE="
     }'
   ```

3. After 5 seconds, look at what has arrived, or open the admin console at <http://127.0.0.1:8088>:

   ```bash
   docker compose logs echo
   ```

4. Stop everything, and delete the messages:

   ```bash
   docker compose down --volumes
   ```

The [full version](docs/deploy/quick-start.md) also shows Kafka. This setup has no passwords and is only for trying it out. To install DelayMesh on hosts or Kubernetes, see [how to deploy it](docs/deploy/README.md).

## How it works

![Architecture: applications submit messages to any node, Redis stores them, ETCD coordinates the nodes, and messages are delivered when they are due](docs/images/architecture.svg)

1. An application submits a message to any node. The node chooses a **time wheel** for it, and passes the request on if another node leads this time wheel.
2. The message is written to **Redis** before the request is confirmed.
3. The leader of the time wheel loads the messages of the next one to two hours into memory. When a message is due, it is delivered, and the result is written to Redis.

With two or more nodes, every time wheel has a leader and a follower on different nodes. One node is elected as the Controller through **ETCD**: it assigns the time wheels, moves them away from nodes that have failed, and keeps the nodes balanced. What is in memory can always be rebuilt from Redis.

The [technical design](docs/init/03-technical-design.md) (in Chinese) explains the details.

## Documentation

| Document | Content |
|---|---|
| [Quick start](docs/deploy/quick-start.md) | Try DelayMesh on one computer |
| [Guide](docs/guide/README.md) | The API, idempotent submissions, receivers, targets, plugins, questions and answers |
| [Deployment](docs/deploy/README.md) | Hosts and Kubernetes, requirements, configuration, security, operations |
| [Runbooks](docs/runbooks/README.md) | What to do when something fails |
| [Observability](observability/README.md) | Metrics, alerts and the dashboard |
| [OpenAPI](openapi/delaymesh-v1.yaml) | The complete contract of the HTTP API |
| [Changelog](CHANGELOG.md) | What has changed |

The design documents are in Chinese: [requirements](docs/init/02-requirements.md), [technical design](docs/init/03-technical-design.md), [development process](docs/init/04-ai-development-guide.md) and [specs](docs/specs/README.md).

## Status

| Milestone | Content | Status |
|---|---|---|
| M0 – M3 | Core, high availability, HTTP and Kafka delivery, observability, admin console | Done |
| M4 | Packages, deployment and documentation | Done |
| | Beta release, trials by users, and performance measured on several computers | Open |
| 1.0 | First stable release | Planned |

Until 1.0, the API and the settings can still change.

## Contributing

Questions, bug reports and pull requests are welcome, in English or Chinese. Please ask questions in an [issue](https://github.com/likun758/delay-mesh/issues). Trying the quick start and telling us where you got stuck helps most at the moment.

To build and test, you need JDK 21, and Docker for the integration tests:

```bash
./mvnw verify
```

[CONTRIBUTING.md](CONTRIBUTING.md) explains how to take part, and [GOVERNANCE.md](GOVERNANCE.md) how decisions are made. Please report vulnerabilities privately, as described in [SECURITY.md](SECURITY.md).

## License

[Apache License 2.0](LICENSE)

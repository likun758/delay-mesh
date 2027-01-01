# DelayMesh

English | [简体中文](README.zh-CN.md)

DelayMesh is an open-source, self-hosted delayed delivery service. Submit a message with a due time and a target, and DelayMesh is designed to store it durably and deliver it when it is due.

> [!WARNING]
> **DelayMesh is under development and not ready for production.** A cluster stores messages, delivers them over HTTP and Kafka when they are due, and has an admin console. You can build packages and images yourself. Nothing has been released yet.

## Current status

| Milestone | Goal | Status |
|---|---|---|
| M0 | Engineering baseline: build, rules, CI | Done |
| M1 | Core: submit, query, cancel and deliver on a single node | Done |
| M2 | High availability: failover, handover, balancing | Done |
| M3 | HTTP and Kafka delivery, observability, admin console | Done |
| M4 | Packaging, deployment and the 1.0 release | In progress |

The [requirements](docs/init/02-requirements.md) describe what 1.0 will and will not do.

## Is it for you?

DelayMesh is meant for one-off actions at a later time: closing an unpaid order after 30 minutes, sending a reminder, retrying a callback.

It is not a message queue, a cron scheduler or a workflow engine. Delivery is at least once, so receivers must handle duplicates.

## Build

You need Git and JDK 21.

```bash
git clone https://github.com/likun758/delay-mesh.git
cd delay-mesh
./mvnw verify
```

## Documentation

| Document | Content |
|---|---|
| [Quick start](docs/deploy/quick-start.md) | Try DelayMesh on one computer with Docker Compose |
| [Guide](docs/guide/README.md) | Submit, cancel and receive messages, and write plugins |
| [Deployment](docs/deploy/README.md) | Hosts and Kubernetes, requirements, configuration, security, operations |
| [Runbooks](docs/runbooks/README.md) | What to do when something fails |

The design documents are in Chinese:

| Document | Content |
|---|---|
| [Industry research](docs/init/01-industry-research.md) | Existing solutions and where DelayMesh fits |
| [Requirements](docs/init/02-requirements.md) | Scope, features and acceptance criteria |
| [Technical design](docs/init/03-technical-design.md) | Architecture and key mechanisms |
| [Development guide](docs/init/04-ai-development-guide.md) | Milestones, iterations, review and release |
| [Specs](docs/specs/README.md) | The spec of each milestone and iteration |

## Contributing

Feedback on the design is especially useful at this stage. See [CONTRIBUTING.md](CONTRIBUTING.md) for how to take part, and [SECURITY.md](SECURITY.md) for how to report a vulnerability.

## License

[Apache License 2.0](LICENSE)

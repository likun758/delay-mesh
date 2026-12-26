# DelayMesh

English | [简体中文](README.zh-CN.md)

DelayMesh is an open-source, self-hosted delayed delivery service. Submit a message with a due time and a target, and DelayMesh is designed to store it durably and deliver it when it is due.

> [!WARNING]
> **DelayMesh is under development and not ready for production.** It cannot accept or deliver messages yet, and nothing has been released.

## Current status

| Milestone | Goal | Status |
|---|---|---|
| M0 | Engineering baseline: build, rules, CI | In progress |
| M1 | Core: submit, query, cancel and deliver on a single node | Specs drafted |
| M2 | High availability: failover, handover, balancing | Specs drafted |
| M3 | HTTP and Kafka delivery, observability, admin console | Specs drafted |
| M4 | Packaging, deployment and the 1.0 release | Specs drafted |

The repository currently contains the module structure and the build checks. The [requirements](docs/init/02-requirements.md) describe what 1.0 will and will not do.

## Is it for you?

DelayMesh is meant for one-off actions at a later time: closing an unpaid order after 30 minutes, sending a reminder, retrying a callback.

It is not a message queue, a cron scheduler or a workflow engine. Delivery will be at least once, so receivers must handle duplicates.

## Build

You need Git and JDK 21.

```bash
git clone https://github.com/likun758/delay-mesh.git
cd delay-mesh
./mvnw verify
```

## Documentation

The design documents are in Chinese. User and deployment guides will be available in English as well.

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

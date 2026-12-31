# Deploy DelayMesh

English | [简体中文](README.zh-CN.md)

DelayMesh stores a message durably and delivers it to an HTTP or Kafka target when it is due. Delivery is **at least once**: a receiver can get a message more than once and has to recognize it by its ID.

## Choose a way to deploy

| Way | Suitable for | Guide |
|---|---|---|
| Docker Compose | Trying it out and development, on one computer. Starts three nodes and everything they need. **Not for production** | [Quick start](quick-start.md) |
| Package for hosts | Linux servers with Java 21, for example with systemd | [Hosts](host.md) |
| Kubernetes | A cluster of your own, with Kustomize | [Kubernetes](kubernetes.md) |

All three use the same program and the same settings. For hosts and Kubernetes, you provide Redis and ETCD, and Kafka if you want to deliver to it. DelayMesh does not contain them.

Run at least three nodes in production. A single node works, but nothing is delivered while it is down.

## Before production

1. [Requirements](requirements.md): what Redis, ETCD, Kafka, the clocks and the network have to provide, and how to estimate the capacity. **Wrong settings of Redis can lose messages.**
2. [Security](security.md): tokens, the lists of allowed targets, signatures and the isolation of the network. **Without tokens and lists, everything is open.**
3. [Configuration](configuration.md): all settings.
4. [Operations](operations.md): upgrades, more nodes and fewer nodes.
5. [Runbooks](../runbooks/README.md): what to do when something fails. Read them before you need them.

Alerts and a dashboard for Prometheus and Grafana are in [`observability/`](../../observability/README.md). How applications use DelayMesh is described in the [guide](../guide/README.md).

## What a release contains

| File | Content |
|---|---|
| `delaymesh-server-<version>.tgz` | The server with its start script |
| `delaymesh-admin-web-<version>.tgz` | The admin console, a static web page |
| `delaymesh-server-<version>.cdx.json`, `delaymesh-admin-web-<version>.cdx.json` | The libraries in the packages, as an SBOM in the format CycloneDX |
| `SHA256SUMS` | The checksums of these files |

The image contains the same files as the package of the server. `docker-compose.yml` and `deploy/k8s/` are not packed separately: take them from the source code of the tag with the same version.

You can also build everything yourself, in a clone of the repository with JDK 21, Node.js 22.12 or newer and Docker:

```console
./build/package.sh
./build/image.sh
./build/verify-dist.sh
```

The files are in `target/dist` then, and the image `delaymesh-server:<version>` is in Docker.

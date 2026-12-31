# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added

- The guide in `docs/guide/` and the runbooks in `docs/runbooks/`, in English and Chinese: how to submit, cancel and receive messages, all error codes, how to write a plugin, and what to do about each alert.
- Packaging and deployment. `build/package.sh` builds the packages of the server and of the admin console with checksums, SBOMs and the licenses of all libraries, `build/image.sh` the image for amd64 and arm64, and `build/verify-dist.sh` checks them. `bin/delaymesh` runs, starts and stops a node and shows its status, and `JAVA_OPTS` contains the options for the JVM. `deploy/k8s/` deploys to Kubernetes with Kustomize, and `docker-compose.yml` starts three nodes with everything they need, for trying them out. All of them have the same settings. `docs/deploy/` explains, in English and Chinese, how to deploy, configure, secure, upgrade and scale DelayMesh.
- The admin console in `delaymesh-admin-web`, in English and Chinese: find messages, see their most recent deliveries, cancel them and deliver failed ones again, look at the time wheels and the nodes, and reduce the number of time wheels. It is a static web page that can be served below any path; `nginx/default.conf` is an example, and `config.js` contains the address of the admin API. If an operation gets no clear answer, the console says that its result is unknown instead of calling it a failure.
- The admin API at `/admin/v1` on the management port: list messages by time, status, sink type and business tag, show a message with its most recent deliveries, cancel it, deliver up to 100 failed messages again, show the nodes and the time wheels, and reduce the number of time wheels. A new message appears in the list a moment later; the list of failed messages is always complete. `DELAYMESH_ADMIN_CORS_ORIGINS` names the web pages of other origins that may use this API.
- Tokens: with `DELAYMESH_API_TOKENS` and `DELAYMESH_ADMIN_TOKENS`, the business API and the admin API only accept requests with one of their tokens. A node warns when it starts without them. `DELAYMESH_API_TOKENS` had no effect before; its tokens must have 16 to 256 visible ASCII characters now, otherwise the node does not start.
- Observability: metrics for Prometheus at `/metrics` on the management port, logs in JSON with an `event` for each change of a message, a time wheel or the Controller, and traces from the request to the deliveries, across nodes and into the sinks. Traces are exported if `OTEL_EXPORTER_OTLP_ENDPOINT` is set; `OTEL_TRACES_SAMPLER_ARG` is the part of the requests that are traced, 0.1 by default. An outage of Redis or ETCD is logged once in 10 seconds instead of once per request. `observability/` contains alerts, a Grafana dashboard and an explanation of both.
- Sinks for HTTP and Kafka, in `delaymesh-sink-http` and `delaymesh-sink-kafka`, and the loading of other sinks from the directory `plugins`. HTTP requests can be signed with `DELAYMESH_SINK_SIGNING_KEY`. `DELAYMESH_SINK_HTTP_ALLOWED_HOSTS` and `DELAYMESH_SINK_KAFKA_ALLOWED_BOOTSTRAP` limit where messages can be sent to. Without them, a node warns when it starts; addresses of the node itself and link-local addresses, such as those of cloud metadata, are refused.
- Balancing of the cluster: every time wheel has a Follower, and the nodes lead equally many. When the nodes have been the same for 30 seconds, time wheels are handed over to those with too few, at most two at a time, and new time wheels are created if there are too few. `ClusterAdmin` shows the state of the cluster and reduces the number of time wheels after nodes have been removed: the surplus ones keep delivering their messages, and are deleted when nothing depends on them any more. An `Idempotency-Key` whose time wheel has been deleted before its message was created can be used again.
- Failover and planned handover: if a node fails, others take over its time wheels within 10 seconds and repeat its interrupted deliveries at once. A node that is stopped hands over its time wheels first and then finishes its deliveries, so that nothing is delivered twice. A new Leader that does not take over in time is replaced. After an interruption of ETCD, the nodes get 10 seconds to come back before their time wheels are moved.
- Delivery in `delaymesh-delivery`: a message that is due is delivered to its sink, and retried up to 5 times after a failure. A slow downstream does not delay the others, interrupted deliveries are repeated, and a node that is stopped finishes its deliveries first. `DELAYMESH_DELIVERY_MAX_INFLIGHT` and `DELAYMESH_DELIVERY_MAX_INFLIGHT_PER_DESTINATION` limit how many run at the same time.
- The first service that can be run, `com.delaymesh.server.DelayMeshServer`: messages can be submitted, found and cancelled through the HTTP API in `openapi/delaymesh-v1.yaml`, on any node of the cluster. Repeated requests with the same `Idempotency-Key` lead to one message, and a request whose result is unknown is never reported as successful. Health checks are on the management port.
- Membership and election in `delaymesh-cluster`: a node registers itself, one of the nodes becomes the Controller, creates the first time wheels and gives every time wheel a Leader that is online. Losing ETCD for a while stops nothing, and the time wheels are restored from the storage if the data in ETCD is lost.
- Time wheels in `delaymesh-timewheel`: the Leader of a time wheel loads its messages of the next one to two hours, triggers each one when it is due, and finds messages that are missing in memory within about a minute.
- Access to ETCD in `delaymesh-cluster` for the coordination of the cluster: writes that only take effect if nothing has changed meanwhile, a mirror of all cluster data that recovers from lost connections without missing a change, and a lease that is renewed independently of other requests.
- Redis storage in `delaymesh-storage-redis`, for Redis 5.0 or newer as a single server, with Sentinel or as a cluster. Messages survive restarts, commands are never sent twice, and a failed operation tells whether it was certainly not executed or possibly was.
- Internal gRPC calls between nodes in `delaymesh-rpc`: a node can hand the creation or cancellation of a message to the Leader of its time wheel, and learns whether a failed call was certainly not executed or possibly was.
- A contract test for the path from the submission of a message to the result of its delivery, with simple time wheels and a simple delivery, in `delaymesh-test-support`. The test sink can write its deliveries to a file.
- Plugin interfaces for sinks and storage backends, and the message model they share, in `delaymesh-spi`.
- Contracts between the internal modules in `delaymesh-common`, and the metrics interface in `delaymesh-observability`.
- In-memory storage with simulated failures, a storage contract test for every storage plugin, and other test helpers in `delaymesh-test-support`.
- Maven build with the module structure, formatting, license header, coverage and module dependency checks.
- `scripts/verify.sh`, the iteration manifest `loop.yaml` and the acceptance of the engineering baseline.
- CI that builds and tests every change, and checks its scope, title, sign-offs, secrets, dependencies and contract compatibility.
- Requirements, technical design, development guide and draft specs.
- Contribution, governance and security policies.

### Fixed

- The number of pending messages of a time wheel could be wrong for up to a day, if messages were submitted or delivered while they were counted. A surplus time wheel could then be deleted a day late.
- Stopping a node no longer logs the error `Socket accept failed`.

[Unreleased]: https://github.com/likun758/delay-mesh/commits/main

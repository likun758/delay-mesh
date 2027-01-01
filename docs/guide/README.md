# Use DelayMesh

English | [简体中文](README.zh-CN.md)

You give DelayMesh a message, a time and a target. It stores the message, and sends it to the target when the time has come. The target is an HTTP address or a Kafka topic.

Delivery is **at least once**: a target can get the same message more than once, and has to recognize it by its ID.

## Is it the right tool?

| Suitable | Not suitable | Use instead |
|---|---|---|
| One action at a later time: close an unpaid order after 30 minutes, send a reminder tomorrow | Actions that repeat, such as "every Monday" | A scheduler with cron expressions |
| Delays from 1 second to 30 days | Shorter or longer delays | A timer in your program, or a table in your database |
| Messages up to 64 KB | Large files | Store the file elsewhere, and send its address |
| Targets that can handle a message twice | Actions that must never happen twice, with a target that cannot recognize repetitions | — |
| Messages that do not depend on each other | Messages that have to arrive in a certain order | A message queue |
| Telling another system that it is time | Running code, or processes with several steps | A task queue or a workflow engine |

## Documents

| Document | Content |
|---|---|
| [API](api.md) | Submit, find and cancel messages. All error codes, and when to repeat a request |
| [Idempotent submissions](idempotency.md) | Repeat a request without creating a second message |
| [Receive messages](receiving.md) | What a target has to do: recognize repetitions, check signatures, answer. With a complete receiver |
| [Sinks](sinks.md) | The settings of HTTP and Kafka targets, and their errors |
| [Plugins](plugins.md) | Write and install a sink for another kind of target |
| [Questions and answers](faq.md) | Late messages, repeated messages, limits |

To install DelayMesh, see [how to deploy it](../deploy/README.md). If something does not work in production, see the [runbooks](../runbooks/README.md). The complete contract of the API is [`openapi/delaymesh-v1.yaml`](../../openapi/delaymesh-v1.yaml).

## Run the examples

The examples need `curl`, `jq`, and a DelayMesh that has been started as in the [quick start](../deploy/quick-start.md). They use the targets that exist there: `http://echo/` and `kafka:9092`. With another DelayMesh, use targets of your own that it allows.

Set these variables first:

```console
export DELAYMESH_URL=http://127.0.0.1:8080
export DELAYMESH_TOKEN=none
```

| Variable | Meaning |
|---|---|
| `DELAYMESH_URL` | The address of the business API, port 8080 of any node or of a load balancer |
| `DELAYMESH_ADMIN_URL` | The address of the admin API and the metrics, port 8081 of a node. Only the runbooks need it |
| `DELAYMESH_TOKEN` | A token of the business API, one of those in `DELAYMESH_API_TOKENS`. The quick start has none, and accepts any value |
| `DELAYMESH_ADMIN_TOKEN` | A token of the admin API, one of those in `DELAYMESH_ADMIN_TOKENS`. Only the runbooks need it |

Run the commands of a document from top to bottom in the same terminal, because later ones use the results of earlier ones.

# Sinks

English | [简体中文](sinks.zh-CN.md)

A sink sends messages to one kind of target. DelayMesh contains two, `http` and `kafka`; [plugins](plugins.md) add others. `sink_type` selects the sink, and `sink_config` tells it where to send the message.

Both parts are checked when you submit the message, but the target is not contacted before the message is due. A target that does not exist is only found then.

## HTTP

This message is sent with `PUT`, with two headers, and waits up to 3 seconds for the answer:

```bash
message_id=$(curl -fsS "$DELAYMESH_URL/api/v1/messages" \
  -H "Authorization: Bearer $DELAYMESH_TOKEN" \
  -H 'Content-Type: application/json' \
  -d '{
    "delay_seconds": 2,
    "sink_type": "http",
    "sink_config": {
      "url": "http://echo/orders/1",
      "method": "PUT",
      "headers": {"Content-Type": "application/json", "X-Shop": "example"},
      "timeout_ms": 3000
    },
    "payload": "eyJvcmRlciI6MX0="
  }' | jq -r '.message_id')
sleep 7
curl -fsS -H "Authorization: Bearer $DELAYMESH_TOKEN" \
  "$DELAYMESH_URL/api/v1/messages/$message_id" | jq -e '.status == "delivered"'
```

| Field | | Meaning |
|---|---|---|
| `url` | Required | `http://` or `https://` with a host, optionally with a port, a path and a query. No user name, no password and no `#` |
| `method` | `POST` by default | `POST`, `PUT` or `PATCH` |
| `headers` | Optional | Additional headers. Their values have visible ASCII characters, spaces and tabs. `Content-Type` is `application/octet-stream` if you do not set it |
| `timeout_ms` | 5000 by default | How long the whole request can take, from 100 to 30,000 milliseconds |

- The body of the request is the payload, byte for byte. DelayMesh adds [headers with the ID of the message and a signature](receiving.md).
- You cannot set `Host`, `Content-Length`, `Transfer-Encoding`, `Connection`, `traceparent`, `tracestate` and anything that begins with `X-DelayMesh-`.
- Credentials for the target belong into `headers`. **They are stored in Redis without encryption** until the message has been delivered or removed. They never appear in answers or logs.
- Certificates are checked with the list of authorities in the Java runtime of the node.

The answer of the target decides what happens:

| Answer | Result |
|---|---|
| 200 to 299 | Delivered |
| 408, 429, 500 to 599, no answer in time, no connection | Tried again, [up to 5 times](api.md#what-happens-when-a-message-is-due) |
| Everything else, such as 301, 400, 401 or 404 | Failed for good, without a retry |

DelayMesh does not follow redirects, so a wrong URL that leads to 301 makes the message fail. It ignores the header `Retry-After` and the content of the answer.

## Kafka

This message goes to the topic `orders`:

```bash
message_id=$(curl -fsS "$DELAYMESH_URL/api/v1/messages" \
  -H "Authorization: Bearer $DELAYMESH_TOKEN" \
  -H 'Content-Type: application/json' \
  -d '{
    "delay_seconds": 1,
    "sink_type": "kafka",
    "sink_config": {
      "bootstrap_servers": "kafka:9092",
      "topic": "orders",
      "key": "order-1",
      "headers": {"shop": "example"}
    },
    "payload": "eyJvcmRlciI6MX0="
  }' | jq -r '.message_id')
for _ in $(seq 40); do
  status=$(curl -fsS -H "Authorization: Bearer $DELAYMESH_TOKEN" \
    "$DELAYMESH_URL/api/v1/messages/$message_id" | jq -r '.status')
  if [ "$status" = delivered ]; then break; fi
  sleep 2
done
echo "$status"
test "$status" = delivered
```

If the topic does not exist yet and Kafka creates it, the first delivery can fail. The message is delivered with the first retry then, after about 30 seconds.

| Field | | Meaning |
|---|---|---|
| `bootstrap_servers` | Required | One or more `host:port`, separated by commas |
| `topic` | Required | The topic, 1 to 249 letters, digits, dots, underscores or hyphens |
| `key` | The `message_id` by default | The key of the record. Records with the same key go to the same partition |
| `headers` | Optional | Additional headers. Their names must not begin with `delaymesh-`, and not be `traceparent` or `tracestate` |

- The value of the record is the payload. The headers `delaymesh-message-id` and `delaymesh-attempt` are added.
- The message is `delivered` when all replicas in sync have confirmed the record (`acks=all`).
- A record can be written twice. Consumers have to recognize it by `delaymesh-message-id`.
- A login cannot be part of the message. The operator sets it for all Kafka targets together, with `DELAYMESH_SINK_KAFKA_CLIENT_CONFIG`, see [Configuration](../deploy/configuration.md).

## Allowed targets

The operator decides where messages can be sent to: `DELAYMESH_SINK_HTTP_ALLOWED_HOSTS` and `DELAYMESH_SINK_KAFKA_ALLOWED_BOOTSTRAP`, see [Security](../deploy/security.md). Another target is rejected with the code `SINK_TARGET_NOT_ALLOWED`.

The list is checked again before each delivery. If a target has been removed from it meanwhile, or if the name of a host leads to a forbidden address, the message fails without a retry.

## Errors of deliveries

`last_error` of a message begins with a code. The logs and the list of deliveries in the admin console contain the same codes as `error_code`.

| `last_error` | Retry | Look at |
|---|---|---|
| `HTTP_503: the response had the status 503`, and likewise for each other status | See above | The log of the target |
| `HTTP_TIMEOUT: there was no response in time` | Yes | Is the target slow? Is `timeout_ms` too short? A firewall can also cause it |
| `HTTP_DNS_FAILED: the name of the host was not found` | Yes | The name in the URL, and the DNS of the nodes |
| `HTTP_CONNECT_FAILED: the connection was not established` | Yes | Does the target run? Is the port right? |
| `HTTP_TLS_FAILED: the TLS handshake has failed` | Yes | The certificate of the target |
| `HTTP_IO_ERROR: the connection was lost, or the response was not HTTP` | Yes | The target, or a proxy in front of it |
| `KAFKA_TIMEOUT: there was no confirmation in time` | Yes | Can the nodes reach all brokers at the addresses that Kafka advertises? Does the topic exist? |
| `KAFKA_UNAVAILABLE: the cluster is not available` | Yes | The state of the Kafka cluster |
| `KAFKA_BUSY: too many messages or clusters at a time` | Yes | A node lets up to 200 messages for a Kafka cluster wait, and writes to up to 32 clusters at a time |
| `KAFKA_AUTH_FAILED: the cluster has refused the access` | No | The login, and the permissions for the topic |
| `KAFKA_INVALID_RECORD: the record is too large, or its topic is not valid` | No | The limits of the topic |
| `KAFKA_ERROR: unexpected error, see the log of the node` | Yes | The log of the node |
| `SINK_TARGET_NOT_ALLOWED: ...` | No | The lists of allowed targets |
| `INVALID_SINK_CONFIG: ...` | No | The configuration does not fit the version of the sink on this node |
| SINK_NOT_INSTALLED | Yes | A plugin is missing on one of the nodes |
| `SINK_ERROR: ...` | Yes | A defect in a plugin. The log of the node names the exception |

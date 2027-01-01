# Security

English | [简体中文](security.zh-CN.md)

By default, everybody who can reach a node can use it, and it delivers to every address that it can reach. A node warns about this when it starts. **In production, set the tokens and the lists of allowed targets, and isolate the network.**

## Tokens

| Setting | Protects |
|---|---|
| `DELAYMESH_API_TOKENS` | The business API, `/api/v1` on port 8080 |
| `DELAYMESH_ADMIN_TOKENS` | The admin API, `/admin/v1` on port 8081 |

```console
openssl rand -hex 32
```

- Requests contain `Authorization: Bearer <token>`. The tokens of one API do not work for the other.
- A token has 16 to 256 visible ASCII characters without commas. All nodes need the same tokens.
- DelayMesh does not know who uses a token. Everybody with a token of the business API can find and cancel every message whose ID they know.
- `/health`, `/ready` and `/metrics` never need a token. Protect them with the network.
- Requests are not encrypted. Put a gateway with TLS in front of DelayMesh if the network between it and its clients is not trusted.

To replace a token without an interruption:

1. add the new one after a comma, and restart the nodes one after the other;
2. let all clients use the new one;
3. remove the old one, and restart the nodes one after the other.

## Allowed targets

Whoever submits a message decides where a node sends a request to. Without a list, this can be used to reach systems in your internal network. **Always set both lists**, also if you do not use one of the two kinds of target:

```yaml
DELAYMESH_SINK_HTTP_ALLOWED_HOSTS: "orders.example.internal,*.callbacks.example.internal,192.0.2.0/24"
DELAYMESH_SINK_KAFKA_ALLOWED_BOOTSTRAP: "kafka-1.example.internal:9092,kafka-2.example.internal:9092"
```

HTTP:

- An entry is a host name, `*.` with a domain, an address or a network. It has no port. `*.example.com` does not contain `example.com` itself.
- With a host name, the target is allowed at whichever address the name has. With a network, all addresses of the target have to be in it.
- Link-local addresses are always rejected, among them `169.254.169.254`, where clouds offer credentials.
- Loopback addresses such as `127.0.0.1` are only allowed with `DELAYMESH_SINK_HTTP_ALLOW_LOOPBACK`. **Other addresses of the nodes are not blocked.** The list must therefore not contain the nodes: neither their names nor a network that they are in. Otherwise, a message can reach their APIs.
- Redirects are not followed.

Kafka:

- An entry is `host:port` and has to be exactly the one in the request.
- Only the bootstrap servers are checked. The Kafka cluster tells the client the addresses of its brokers, and DelayMesh cannot check these. **Only allow Kafka clusters that you trust.**
- All targets share the file in `DELAYMESH_SINK_KAFKA_CLIENT_CONFIG`. If it contains a login, the list is required: anybody could get the login with a server of their own otherwise.

If you do not use HTTP or Kafka at all, set the list to an entry that does not exist, such as `none.invalid` or `none.invalid:9092`.

## Signatures

With `DELAYMESH_SINK_SIGNING_KEY`, a receiver can check that an HTTP request comes from DelayMesh and has not been changed. The header `X-DelayMesh-Signature` contains

```text
v1=<HMAC-SHA256 of "<message ID>.<timestamp>.<body>" in lowercase hexadecimal>
```

- The message ID is in `X-DelayMesh-Message-Id`, and the timestamp in `X-DelayMesh-Timestamp`, in milliseconds.
- Calculate the signature from the bytes of the body as they have arrived, and compare it in constant time.
- Reject requests whose timestamp is too old, for example more than 5 minutes. This limits how long somebody can repeat a request that they have seen.
- Every delivery is signed again, so a retry has another timestamp. Recognize messages that you have received before by their ID.

A complete receiver is in [Receive messages](../guide/receiving.md). To test your own: this has to print `a7793944a9d2f21aa4d79d14ca8540ef31daaa6eeae48e0bdf7982333a0e26b9`.

```console
printf '%s' '3-7.1750000000000.{"order":1}' | openssl dgst -sha256 -hmac 'example-signing-key'
```

There is only one key, for all targets: every receiver that knows it can create signatures for the others. While you replace it, receivers have to accept both keys until all nodes have been restarted.

## Isolate the network

- **Port 9080, gRPC, only for the other nodes.** It is not encrypted and has no token: whoever reaches it can create and cancel messages.
- **Port 8081 only for administrators and Prometheus.**
- Redis and ETCD only for the nodes. Everything in Redis can be read there without encryption: payloads, addresses and headers of requests.
- Nothing directly to the internet.

In Kubernetes, the manifests contain a NetworkPolicy for the first two. It only has an effect if the network plugin supports it. On hosts, use the firewall.

## Secrets

- Only write passwords, tokens and keys into a Secret, the environment, or a `conf/application.yml` that nobody else can read. Settings that are secret are marked in [Configuration](configuration.md).
- The logs contain no payloads, tokens, passwords and no configurations of targets.
- If a target needs credentials, they are part of the message, in `headers`, and are stored in Redis until the message has been delivered or removed.

## The processes

- The image runs as the user 10001 without any privileges, and needs a writable `/tmp` only. The manifests meet the standard `restricted` of Kubernetes.
- A plugin runs inside of the node with all of its permissions. Only install those that you trust.

Please report vulnerabilities as described in [`SECURITY.md`](../../SECURITY.md).

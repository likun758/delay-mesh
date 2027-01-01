# 接收消息

[English](receiving.md) | 简体中文

接收方要做三件事：

1. 确认请求来自 DelayMesh；
2. **识别已经处理过的消息**，因为投递是至少一次；
3. 处理完成，或已经可靠地保存消息之后，返回 200 ~ 299。

本文介绍 HTTP，Kafka 见[最后一节](#kafka)。

## 收到的内容

请求体就是消息的 payload，一个字节也不会改变。另外增加以下 Header：

| Header | 内容 |
|---|---|
| `X-DelayMesh-Message-Id` | 消息 ID，每次投递都相同 |
| `X-DelayMesh-Attempt` | 第几次投递，从 1 开始 |
| `X-DelayMesh-Deliver-At` | 消息的到期时间，Unix 毫秒时间戳 |
| `X-DelayMesh-Timestamp` | 这次请求的发送时间，Unix 毫秒时间戳 |
| `X-DelayMesh-Signature` | 签名。运维人员设置了 `DELAYMESH_SINK_SIGNING_KEY` 时才有 |
| `traceparent` | 链路追踪的上下文，W3C 格式 |

## 识别重复

以下情况会再次收到同一条消息：

- 接收方已经处理，但响应太晚或丢失；
- 投递过程中节点发生故障，由其他节点重新投递；
- Redis 发生主从切换，丢失了最后的几次修改；
- 管理员重新投递失败的消息。

**请使用 `X-DelayMesh-Message-Id`，不要使用 `X-DelayMesh-Attempt`。** 投递次数不能说明之前的投递是否已经处理，第二次请求甚至可能在第一次结束之前到达。

可靠的做法是在数据库中建一张表，以消息 ID 为唯一键：

1. 开始事务，插入消息 ID；
2. 如果 ID 已经存在，直接返回 200；
3. 否则在同一个事务中处理业务，提交后返回 200。

如果处理失败，ID 会随事务回滚，下一次投递仍可成功。如果在事务之外先写入 ID、再处理业务，两步之间程序崩溃会丢失这条消息。

- ID 的保留时间要长于失败消息可以重新投递的时间。`DELAYMESH_STATUS_RETENTION` 为默认的 7 天时，如果失败的消息最多重新投递一次，保留 8 天即可。每次再失败，都会重新计算 7 天，因此可能多次重新投递时，需要保留更久。
- 还要检查操作是否仍然需要执行，例如订单是否仍未支付。
- 没有携带 [`Idempotency-Key`](idempotency.zh-CN.md) 的两次提交是两条消息，ID 不同。

## 返回结果

| 响应 | DelayMesh 的处理 |
|---|---|
| 200 ~ 299 | 消息已送达 |
| 408、429、500 ~ 599、超时或连接中断 | 重试，[约 16 分钟内最多 5 次](api.zh-CN.md#到期后会发生什么) |
| 其他 | 消息最终失败，不再重试 |

- **对于会自行恢复的问题，不要返回 400、401 或 404**，例如数据库暂时不可用。请返回 503。
- 在超时之前返回，默认 5 秒。处理时间较长时，先保存消息并返回，再处理业务。也可以通过 [`timeout_ms`](sinks.zh-CN.md#http) 把超时延长到最多 30 秒。
- 对重复的消息同样返回 200，其他响应只会带来更多重复。
- 响应的内容会被忽略。

## 验证签名

不验证签名时，任何能访问接收方的人都可以向它发送消息。设置了 `DELAYMESH_SINK_SIGNING_KEY` 后，每个请求都包含：

```text
X-DelayMesh-Signature: v1=<HMAC-SHA256 of "<message ID>.<timestamp>.<body>" in lowercase hexadecimal>
```

- 使用收到的请求体的原始字节计算，在解析之前进行。
- 用固定时间的方法比较两个值。
- 拒绝时间戳与本机时钟相差超过 5 分钟的请求，否则他人可以重新发送以前看到的请求。因此，双方的时钟必须准确。
- 每次投递都有自己的时间戳和签名，8 分钟后的重试也是如此。

**返回 401 后，这条消息不会再重试。** 密钥错误或时钟不准时，所有消息都会立即失败。修正后，请[重新投递它们](../runbooks/many-failures.zh-CN.md)。怎样更换密钥而不出现这种失败，见[安全](../deploy/security.zh-CN.md)。

## 完整的接收程序

保存为 `receiver.mjs`，只需要 Node.js。

```js
import { createHmac, timingSafeEqual } from 'node:crypto';
import { createServer } from 'node:http';

const { PORT, SIGNING_KEY } = process.env;
if (!PORT || !SIGNING_KEY) {
  throw new Error('PORT and SIGNING_KEY are required');
}
const MAX_BODY = 64 * 1024;
const MAX_DIFFERENCE = 5 * 60 * 1000;

// Only for this example: use a table with a unique key instead, which survives a restart.
const processed = new Set();

function isSigned(id, timestamp, signature, body) {
  const expected = Buffer.from(
    'v1=' + createHmac('sha256', SIGNING_KEY).update(`${id}.${timestamp}.`).update(body).digest('hex'),
  );
  const actual = Buffer.from(signature);
  return actual.length === expected.length && timingSafeEqual(actual, expected);
}

function handle(headers, body) {
  const id = headers['x-delaymesh-message-id'] ?? '';
  const timestamp = headers['x-delaymesh-timestamp'] ?? '';
  const signature = headers['x-delaymesh-signature'] ?? '';
  if (!id || !/^[0-9]+$/.test(timestamp) || !isSigned(id, timestamp, signature, body)) {
    return 401;
  }
  if (Math.abs(Date.now() - Number(timestamp)) > MAX_DIFFERENCE) {
    return 401;
  }
  if (!processed.has(id)) {
    try {
      // Do the work here.
      console.log(`processed ${id}`);
    } catch (error) {
      // The ID is not remembered, so that the next delivery can succeed.
      console.error(`failed ${id}`, error);
      return 503;
    }
    processed.add(id);
  }
  return 200;
}

createServer(async (request, response) => {
  const chunks = [];
  let size = 0;
  try {
    for await (const chunk of request) {
      size += chunk.length;
      if (size > MAX_BODY) {
        response.writeHead(413, { Connection: 'close' }).end();
        return;
      }
      chunks.push(chunk);
    }
  } catch {
    // The connection was lost, so nobody waits for an answer.
    return;
  }
  response.writeHead(handle(request.headers, Buffer.concat(chunks))).end();
}).listen(Number(PORT), () => console.log(`listening on port ${PORT}`));
```

检查 ID 和处理业务之间，不能被同一条消息的第二次投递打断。这里的处理没有 `await`，因此满足这一点。如果你的处理是异步的，第二个请求可能在 `has` 和 `add` 之间到达，请改用[上文](#识别重复)的数据库表和事务。

启动：

```console
PORT=8090 SIGNING_KEY=example-signing-key node receiver.mjs
```

在另一个终端中，把一个带签名的请求发送两次。两次都返回 200，但 `processed 3-7` 只输出一次：

```console
timestamp=$(date +%s)000
body='{"order":1}'
signature=$(printf '%s' "3-7.$timestamp.$body" | openssl dgst -sha256 -hmac example-signing-key | sed 's/^.*= *//')
for attempt in 1 2; do
  curl -sS -o /dev/null -w '%{http_code}\n' http://127.0.0.1:8090/orders \
    -H 'X-DelayMesh-Message-Id: 3-7' \
    -H "X-DelayMesh-Attempt: $attempt" \
    -H "X-DelayMesh-Timestamp: $timestamp" \
    -H "X-DelayMesh-Signature: v1=$signature" \
    -d "$body"
done
```

要接收真正的消息，请在节点上设置相同的密钥，并允许投递到接收程序的地址，见[安全](../deploy/security.zh-CN.md)。

## Kafka

消费者同样需要识别重复。消息 ID 在记录的 `delaymesh-message-id` Header 中，第几次投递在 `delaymesh-attempt` 中。如果消息没有指定 key，记录的 key 也是消息 ID。

Kafka 消息没有签名，请用 Kafka 的权限控制谁可以写入 topic。

DelayMesh 只知道 Kafka 已经收到记录，这时消息的状态就是 `delivered`，与消费者怎样处理无关。

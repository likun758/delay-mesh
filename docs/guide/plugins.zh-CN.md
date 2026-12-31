# 插件

[English](plugins.md) | 简体中文

通过插件可以增加一种 Sink，把消息投递到其他类型的目标，例如邮件服务器或自研的消息队列。插件是一个 JAR 文件，每个节点启动时加载。你只需要写一个发送消息的类，计时、存储、重试、限流和日志都由 DelayMesh 负责。

如果目标支持 HTTP，就不需要插件。

> 插件在节点进程内运行，拥有节点的全部权限。请只安装可信的插件。

## 完整示例

这个 Sink 把每条消息的 ID 追加到文件中，类型是 `example`。发给它的消息如下：

```json
{
  "delay_seconds": 5,
  "sink_type": "example",
  "sink_config": {"name": "orders"},
  "payload": "eyJvcmRlciI6MX0="
}
```

运维人员通过 `DELAYMESH_SINK_EXAMPLE_DIRECTORY` 设置文件所在的目录。插件由三个文件组成。第一个定义 `sink_config` 的类型：

```java
// src/main/java/com/example/ExampleSinkConfig.java
package com.example;

import com.delaymesh.spi.SinkConfig;

/** The sink_config of a message: {"name": "orders"}. */
public record ExampleSinkConfig(String name) implements SinkConfig {}
```

第二个是 Sink 本身：

```java
// src/main/java/com/example/ExampleSinkPlugin.java
package com.example;

import com.delaymesh.spi.DeliveryRequest;
import com.delaymesh.spi.DeliveryResult;
import com.delaymesh.spi.InvalidConfigException;
import com.delaymesh.spi.PluginContext;
import com.delaymesh.spi.Sink;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.regex.Pattern;

/** Appends the ID of each message to a file. */
public final class ExampleSinkPlugin implements Sink<ExampleSinkConfig> {
    private static final Pattern NAME = Pattern.compile("[a-z0-9-]{1,64}");

    private Path directory;

    @Override
    public String type() {
        return "example";
    }

    @Override
    public Class<ExampleSinkConfig> configType() {
        return ExampleSinkConfig.class;
    }

    /** Called once when the node starts. An exception prevents the start. */
    @Override
    public void init(PluginContext context) {
        String value = context.config().get("directory");
        if (value == null) {
            throw new IllegalArgumentException("DELAYMESH_SINK_EXAMPLE_DIRECTORY is required");
        }
        directory = Path.of(value);
        if (!Files.isDirectory(directory)) {
            throw new IllegalArgumentException(
                    "DELAYMESH_SINK_EXAMPLE_DIRECTORY is not a directory");
        }
    }

    /** Called when a message is submitted. */
    @Override
    public void validate(ExampleSinkConfig config) throws InvalidConfigException {
        if (config.name() == null || !NAME.matcher(config.name()).matches()) {
            throw new InvalidConfigException(
                    "sink_config.name must be 1 to 64 lowercase letters, digits or hyphens");
        }
    }

    @Override
    public String destination(ExampleSinkConfig config) {
        return "example:" + config.name();
    }

    /** Called when a message is due, by many threads at the same time. */
    @Override
    public DeliveryResult deliver(DeliveryRequest request, ExampleSinkConfig config) {
        try {
            Files.writeString(
                    directory.resolve(config.name()),
                    request.messageId() + "\n",
                    StandardOpenOption.CREATE,
                    StandardOpenOption.APPEND);
            return DeliveryResult.success();
        } catch (IOException e) {
            return DeliveryResult.retryable("EXAMPLE_IO_ERROR", "the file cannot be written");
        }
    }

    /** Called once when the node stops. There is nothing to close. */
    @Override
    public void close() {}
}
```

第三个告诉 DelayMesh 类的名称。它的文件名必须与下面完全一致：

```text
# src/main/resources/META-INF/services/com.delaymesh.spi.Sink
com.example.ExampleSinkPlugin
```

## 构建

需要 JDK 21 和服务端安装包，插件接口就在安装包的 `lib` 目录中。假设它安装在 `/opt/delaymesh`：

```console
mkdir -p target/classes
javac --release 21 -cp '/opt/delaymesh/lib/*' -d target/classes src/main/java/com/example/*.java
jar --create --file target/example-sink.jar -C target/classes . -C src/main/resources .
```

- 只使用 `com.delaymesh.spi` 包中的类，日志使用 SLF4J。服务端的其他类在任何版本中都可能改变。
- 不要把这两者打包到 JAR 中。插件需要的其他库可以打包在一起，也可以作为单独的 JAR 放在旁边。
- 每个插件有独立的类加载器，可以使用与服务端不同版本的库。

## 安装

每个插件在 `plugins` 下有自己的目录。**所有**节点都要安装，因为任何节点都可能投递任何消息。

```console
install -d -m 755 /opt/delaymesh/plugins/example
install -m 644 target/example-sink.jar /opt/delaymesh/plugins/example/
```

创建存放文件的目录，运行节点的用户必须有写入权限：

```console
install -d -o delaymesh -g delaymesh -m 750 /var/lib/delaymesh-example
```

在 `conf/application.yml` 或环境变量中设置这个目录：

```yaml
DELAYMESH_SINK_EXAMPLE_DIRECTORY: "/var/lib/delaymesh-example"
```

按[主机部署](../deploy/host.zh-CN.md#用-systemd-运行)使用 systemd 时，整个文件系统对节点都是只读的。请在 `/etc/systemd/system/delaymesh.service` 的 `[Service]` 下允许写入这个目录，并执行 `systemctl daemon-reload`：

```text
ReadWritePaths=/var/lib/delaymesh-example
```

然后[逐个重启节点](../deploy/operations.zh-CN.md)。节点的日志中有 `Available sinks`，其中应包含类型 `example`。如果节点退出，日志会说明是哪个插件、什么原因。容器环境见 [Kubernetes 部署](../deploy/kubernetes.zh-CN.md#添加插件)。

**先在所有节点上安装插件，再提交使用它的消息。** 没有安装插件的节点会以 `INVALID_ARGUMENT` 拒绝提交；轮到它投递时，会像投递失败一样稍后重试。卸载插件时也一样：先等它的消息全部结束。

提交一条消息，再到节点上查看文件。文件由负责投递的那个节点写入：

```console
curl -fsS "$DELAYMESH_URL/api/v1/messages" \
  -H "Authorization: Bearer $DELAYMESH_TOKEN" \
  -H 'Content-Type: application/json' \
  -d '{"delay_seconds": 1, "sink_type": "example", "sink_config": {"name": "orders"}}'
sleep 5
cat /var/lib/delaymesh-example/orders
```

## 编写 Sink 的规则

### 类型和配置项

- 类型为 1 ~ 32 个小写字母、数字或连字符。有两个 Sink 类型相同时，节点无法启动。
- 配置项命名为 `DELAYMESH_SINK_<TYPE>_<NAME>`。在 `context.config()` 中去掉前缀，改为小写，下划线改为连字符：`DELAYMESH_SINK_EXAMPLE_DIRECTORY` 对应 `directory`。
- 在 `init` 中检查配置项，让错误在启动时就暴露出来。

### 消息的配置

- `sink_config` 会严格转换为你定义的类型。未知字段和错误的类型在调用 `validate` 之前就会被拒绝。record 的字段 `timeoutMs` 对应 JSON 中的 `timeout_ms`。
- 缺少的字段为 `null`，因此请用 `Integer` 而不是 `int`，并检查它。
- `validate` 不能访问网络。目标不允许使用时，抛出 `TargetNotAllowedException`，调用方会收到 `SINK_TARGET_NOT_ALLOWED`。异常的内容会返回给调用方，不能包含敏感信息。
- 升级插件后，已经保存的消息的配置必须仍然有效。只增加可选字段。

### 投递

- **在 30 秒内返回**，并为每次网络访问设置超时。超过 60 秒，投递会被视为中断并重新执行。
- `deliver` 会被多个线程同时调用。
- 只有目标已经收到消息时才返回 `success`。问题可能自行消除时返回 `retryable`，再试也不会成功时返回 `permanent`。抛出异常视为 `retryable`。
- 失败的错误码由大写字母、数字和下划线组成，与说明一起出现在日志和 `last_error` 中。两者都不能包含敏感信息和 payload。
- **同一条消息可能投递多次。** 请把 `request.messageId()` 一起发送，让目标能识别重复。示例中的文件也可能两次包含同一个 ID。
- `destination` 相同的消息共用一个队列和 `DELAYMESH_DELIVERY_MAX_INFLIGHT_PER_DESTINATION` 的限制。请返回可能单独变慢的对象，例如服务器的地址，不能包含密码。
- 用 `context.clock()` 取得时间，测试时可以替换它。

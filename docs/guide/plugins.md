# Plugins

English | [简体中文](plugins.zh-CN.md)

A plugin adds a sink for another kind of target, such as a mail server or a queue of your own. It is a JAR file that every node loads when it starts. You write one class that sends a message, and DelayMesh does the rest: the time, the storage, the retries, the limits and the logs.

If the target understands HTTP, you do not need a plugin.

> A plugin runs inside of the node with all of its permissions. Only install plugins that you trust.

## A complete example

This sink appends the ID of each message to a file. Its type is `example`, and a message for it looks like this:

```json
{
  "delay_seconds": 5,
  "sink_type": "example",
  "sink_config": {"name": "orders"},
  "payload": "eyJvcmRlciI6MX0="
}
```

The operator sets the directory of the files with `DELAYMESH_SINK_EXAMPLE_DIRECTORY`. The plugin has three files. The first one is the type of `sink_config`:

```java
// src/main/java/com/example/ExampleSinkConfig.java
package com.example;

import com.delaymesh.spi.SinkConfig;

/** The sink_config of a message: {"name": "orders"}. */
public record ExampleSinkConfig(String name) implements SinkConfig {}
```

The second one is the sink:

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

The third one tells DelayMesh the name of the class. Its own name has to be exactly this one:

```text
# src/main/resources/META-INF/services/com.delaymesh.spi.Sink
com.example.ExampleSinkPlugin
```

## Build it

You need JDK 21 and the package of the server, whose directory `lib` contains the interfaces. If it is in `/opt/delaymesh`:

```console
mkdir -p target/classes
javac --release 21 -cp '/opt/delaymesh/lib/*' -d target/classes src/main/java/com/example/*.java
jar --create --file target/example-sink.jar -C target/classes . -C src/main/resources .
```

- Only use the classes of the package `com.delaymesh.spi` and those of SLF4J for logs. All other classes of the server can change with every version.
- Do not pack these two into your JAR. Everything else that your plugin needs belongs into it, or next to it as further JARs.
- Each plugin has a class loader of its own, so it can use other versions of a library than the server.

## Install it

Every plugin has a directory of its own below `plugins`. Install it on **all** nodes: any of them can deliver any message.

```console
install -d -m 755 /opt/delaymesh/plugins/example
install -m 644 target/example-sink.jar /opt/delaymesh/plugins/example/
```

Create the directory for the files. The user of the node must be allowed to write to it:

```console
install -d -o delaymesh -g delaymesh -m 750 /var/lib/delaymesh-example
```

Set it in `conf/application.yml` or in the environment:

```yaml
DELAYMESH_SINK_EXAMPLE_DIRECTORY: "/var/lib/delaymesh-example"
```

With systemd as described in [Hosts](../deploy/host.md#run-with-systemd), the whole file system is read-only for the node. Allow this directory in `/etc/systemd/system/delaymesh.service`, below `[Service]`, and run `systemctl daemon-reload`:

```text
ReadWritePaths=/var/lib/delaymesh-example
```

Then restart the nodes [one after the other](../deploy/operations.md). The log of a node contains `Available sinks` with the type `example`. If the node ends instead, the log names the plugin and the reason. For containers, see [Kubernetes](../deploy/kubernetes.md#add-a-plugin).

**First install the plugin everywhere, then submit messages for it.** A node without it answers with `INVALID_ARGUMENT`, and repeats deliveries later as after a failure. The same applies when you remove a plugin: wait until none of its messages are left.

Submit a message, and look at the file on the nodes. The node that delivers the message writes it:

```console
curl -fsS "$DELAYMESH_URL/api/v1/messages" \
  -H "Authorization: Bearer $DELAYMESH_TOKEN" \
  -H 'Content-Type: application/json' \
  -d '{"delay_seconds": 1, "sink_type": "example", "sink_config": {"name": "orders"}}'
sleep 5
cat /var/lib/delaymesh-example/orders
```

## Rules for a sink

### Type and settings

- The type has 1 to 32 lowercase letters, digits or hyphens. Two sinks with the same type prevent the start.
- Settings are called `DELAYMESH_SINK_<TYPE>_<NAME>`. `context.config()` contains them without the beginning, in lowercase, and with hyphens instead of underscores: `DELAYMESH_SINK_EXAMPLE_DIRECTORY` is `directory`.
- Check the settings in `init`, so that a mistake is found when the node starts.

### Configuration of a message

- `sink_config` is converted to your type strictly. Unknown fields and wrong types are rejected before `validate` is called. The field `timeoutMs` of a record is `timeout_ms` in JSON.
- A field that is missing is `null`, so use `Integer` instead of `int`, and check it.
- `validate` must not use the network. For a target that must not be used, throw `TargetNotAllowedException`; the caller gets the code `SINK_TARGET_NOT_ALLOWED`. The text of an exception is shown to the caller, so it must not contain secrets.
- The configurations of stored messages must still fit after an update of the plugin. Only add optional fields.

### Delivery

- **Return within 30 seconds**, and set a timeout for every access to the network. After 60 seconds, the delivery counts as interrupted and is repeated.
- `deliver` is called by many threads at the same time.
- Return `success` only when the target has the message. Return `retryable` for problems that may pass, and `permanent` if another attempt would fail as well. An exception counts as `retryable`.
- The code of a failure consists of uppercase letters, digits and underscores. It appears in the logs and in `last_error`, together with the text. Neither may contain secrets or the payload.
- **The same message can be delivered more than once.** Send `request.messageId()` with it, so that the target can recognize this. The file of the example can contain an ID twice as well.
- Messages with the same `destination` share a queue and the limit `DELAYMESH_DELIVERY_MAX_INFLIGHT_PER_DESTINATION`. Return what can become slow on its own, such as the address of a server. It must not contain passwords.
- `context.clock()` tells the time. Tests can replace it.

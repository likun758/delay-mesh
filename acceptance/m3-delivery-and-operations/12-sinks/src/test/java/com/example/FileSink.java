// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.example;

import com.delaymesh.spi.DeliveryRequest;
import com.delaymesh.spi.DeliveryResult;
import com.delaymesh.spi.InvalidConfigException;
import com.delaymesh.spi.PluginContext;
import com.delaymesh.spi.Sink;
import com.delaymesh.spi.SinkConfig;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import org.slf4j.LoggerFactory;
import tools.jackson.databind.json.JsonMapper;

/** An example of a plugin. It writes to a file, using a version of Jackson of its own. */
public class FileSink implements Sink<FileSink.Config> {
    /** The settings of a message. */
    public record Config(String fileName) implements SinkConfig {}

    private final JsonMapper json = JsonMapper.builder().build();
    private Path directory;

    @Override
    public String type() {
        return "example-file";
    }

    @Override
    public Class<Config> configType() {
        write("configType");
        return Config.class;
    }

    @Override
    public void init(PluginContext context) {
        directory = Path.of(context.config().get("output-directory"));
        write("init");
        LoggerFactory.getLogger(FileSink.class).info("The example is ready");
    }

    @Override
    public void validate(Config config) throws InvalidConfigException {
        write("validate");
        if (config.fileName() == null) {
            throw new InvalidConfigException("file_name is required");
        }
    }

    @Override
    public String destination(Config config) {
        write("destination");
        return config.fileName();
    }

    @Override
    public DeliveryResult deliver(DeliveryRequest request, Config config) {
        write("deliver", "id", request.messageId(), "file", config.fileName());
        return DeliveryResult.success();
    }

    @Override
    public void close() {
        write("close");
    }

    /** Also writes what the plugin sees of its surroundings. */
    private synchronized void write(String method, String... more) {
        if (directory == null) {
            return;
        }
        Map<String, String> line = new TreeMap<>();
        line.put("method", method);
        line.put("jackson", json.version().toString());
        ClassLoader own = getClass().getClassLoader();
        line.put("context", "" + (Thread.currentThread().getContextClassLoader() == own));
        for (int i = 0; i < more.length; i += 2) {
            line.put(more[i], more[i + 1]);
        }
        try {
            Files.write(
                    directory.resolve("lines"),
                    List.of(json.writeValueAsString(line)),
                    StandardOpenOption.CREATE,
                    StandardOpenOption.APPEND);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }
}

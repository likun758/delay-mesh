// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.server;

import com.delaymesh.common.PreparedSink;
import com.delaymesh.common.SinkRegistry;
import com.delaymesh.common.UnsupportedSinkException;
import com.delaymesh.spi.InvalidConfigException;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.URL;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.ServiceConfigurationError;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Predicate;
import java.util.regex.Pattern;
import java.util.stream.Stream;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** The sinks on the class path, and those in the directory for plugins. There may be none. */
final class SinkPlugins implements SinkRegistry, AutoCloseable {
    /** The system property with the directory. Each of its subdirectories is a plugin. */
    static final String DIRECTORY = "delaymesh.plugins.dir";

    private static final Logger LOG = LoggerFactory.getLogger(SinkPlugins.class);
    private static final Pattern TYPE = Pattern.compile("[a-z0-9-]{1,32}");
    private static final Duration CLOSE_LIMIT = Duration.ofSeconds(5);

    /** Empty until all sinks have been started. */
    private volatile Map<String, LoadedSink<?>> sinks = Map.of();

    // What has to be closed, also after a start that has failed. A node can be closed while it
    // starts.
    private final List<LoadedSink<?>> initialized = new CopyOnWriteArrayList<>();
    private final List<PluginClassLoader> classLoaders = new CopyOnWriteArrayList<>();

    /**
     * Finds and starts the sinks. This must be closed also if it fails.
     *
     * @throws RuntimeException if a sink cannot be loaded or started, or if two have the same type.
     *     It names the directory of the plugin
     */
    void load(SettingsSource settings, String clusterName, Clock clock) {
        load(Path.of(System.getProperty(DIRECTORY, "plugins")), settings, clusterName, clock);
    }

    /** Loads the plugins in the given directory, see {@link #load}. */
    void load(Path directory, SettingsSource settings, String clusterName, Clock clock) {
        List<LoadedSink<?>> found =
                new ArrayList<>(
                        LoadedSink.find(SinkPlugins.class.getClassLoader(), "the class path"));
        if (Files.exists(directory)) {
            for (Path plugin : list(directory.toAbsolutePath(), Files::isDirectory)) {
                found.addAll(loadPlugin(plugin));
            }
        }
        start(found, settings, clusterName, clock);
    }

    private List<LoadedSink<?>> loadPlugin(Path directory) {
        String origin = "the plugin in " + directory;
        List<LoadedSink<?>> found;
        try {
            List<URL> jars = new ArrayList<>();
            for (Path jar : list(directory, file -> file.toString().endsWith(".jar"))) {
                jars.add(jar.toUri().toURL());
            }
            PluginClassLoader classLoader =
                    new PluginClassLoader(
                            directory.getFileName().toString(),
                            jars,
                            SinkPlugins.class.getClassLoader());
            classLoaders.add(classLoader);
            found = LoadedSink.find(classLoader, origin);
        } catch (IOException | RuntimeException | LinkageError | ServiceConfigurationError e) {
            throw new IllegalStateException(origin + " cannot be loaded", e);
        }
        if (found.isEmpty()) {
            throw new IllegalStateException(origin + " contains no JAR that declares a sink");
        }
        return found;
    }

    /** Returns the matching entries of a directory, always in the same order. */
    private static List<Path> list(Path directory, Predicate<Path> filter) {
        try (Stream<Path> entries = Files.list(directory)) {
            return entries.filter(filter).sorted().toList();
        } catch (IOException e) {
            throw new UncheckedIOException(directory + " cannot be read", e);
        }
    }

    /** Starts the given sinks, see {@link #load}. */
    void start(
            List<LoadedSink<?>> found, SettingsSource settings, String clusterName, Clock clock) {
        Map<String, LoadedSink<?>> byType = new LinkedHashMap<>();
        for (LoadedSink<?> sink : found) {
            String type = sink.type();
            if (type == null || !TYPE.matcher(type).matches()) {
                throw new IllegalStateException(
                        "a sink from " + sink.origin() + " has a type that is not valid");
            }
            LoadedSink<?> other = byType.put(type, sink);
            if (other != null) {
                throw new IllegalStateException(
                        "there are two sinks with the type "
                                + type
                                + ", from "
                                + other.origin()
                                + " and "
                                + sink.origin());
            }
        }
        List<String> types = List.copyOf(byType.keySet());
        byType.forEach((type, sink) -> {
            // Before the start, because one that has failed may have opened something, too.
            initialized.add(sink);
            init(sink, new ServerPluginContext(clusterName, settings.ofSink(type, types), clock));
        });
        sinks = Map.copyOf(byType);
        LOG.info("Available sinks: {}", types);
    }

    private static void init(LoadedSink<?> sink, ServerPluginContext context) {
        try {
            sink.init(context);
        } catch (RuntimeException | LinkageError | ServiceConfigurationError e) {
            throw new IllegalStateException(
                    "the sink " + sink.type() + " from " + sink.origin() + " could not be started",
                    e);
        }
    }

    /** Returns whether there is a sink with this type. */
    boolean isInstalled(String sinkType) {
        return sinkType != null && sinks.containsKey(sinkType);
    }

    @Override
    public PreparedSink prepare(String sinkType, String sinkConfig) throws InvalidConfigException {
        LoadedSink<?> sink = sinks.get(sinkType);
        if (sink == null) {
            throw new UnsupportedSinkException(sinkType);
        }
        return sink.prepare(sinkConfig);
    }

    /** Closes all sinks at the same time, so that one that hangs does not hold up the others. */
    @Override
    public void close() {
        sinks = Map.of();
        long end = System.nanoTime() + CLOSE_LIMIT.toNanos();
        List<Thread> closing = initialized.stream().map(SinkPlugins::closeInBackground).toList();
        initialized.clear();
        try {
            for (Thread thread : closing) {
                Duration left = Duration.ofNanos(Math.max(0, end - System.nanoTime()));
                if (!thread.join(left)) {
                    LOG.warn("{} has not ended in time", thread.getName());
                }
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        for (PluginClassLoader classLoader : classLoaders) {
            try {
                classLoader.close();
            } catch (IOException e) {
                LOG.warn("The class loader of {} cannot be closed", classLoader.getName(), e);
            }
        }
        classLoaders.clear();
    }

    private static Thread closeInBackground(LoadedSink<?> sink) {
        return Thread.ofPlatform()
                .daemon()
                .name("dm-close-sink-" + sink.type())
                .start(() -> {
                    try {
                        sink.close();
                    } catch (Throwable e) {
                        // Also errors, which would only appear on the console otherwise.
                        LOG.error("Closing the sink {} has failed", sink.type(), e);
                    }
                });
    }
}

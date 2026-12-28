// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.server;

import com.delaymesh.common.PreparedSink;
import com.delaymesh.common.SinkRegistry;
import com.delaymesh.common.UnsupportedSinkException;
import com.delaymesh.spi.DeliveryRequest;
import com.delaymesh.spi.DeliveryResult;
import com.delaymesh.spi.InvalidConfigException;
import com.delaymesh.spi.Sink;
import com.delaymesh.spi.SinkConfig;
import java.time.Clock;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.ServiceLoader;
import java.util.concurrent.ConcurrentHashMap;
import java.util.regex.Pattern;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** The sinks on the class path. There may be none. */
final class SinkPlugins implements SinkRegistry, AutoCloseable {
    private static final Logger LOG = LoggerFactory.getLogger(SinkPlugins.class);
    private static final Pattern TYPE = Pattern.compile("[a-z0-9-]{1,32}");

    /** The sinks that have been started. */
    private final Map<String, Sink<?>> sinks = new ConcurrentHashMap<>();

    /**
     * Finds and starts the sinks. Those that were started must be closed also if this fails.
     *
     * @throws RuntimeException if a sink cannot be loaded or started, or if two have the same type
     */
    void load(SettingsSource settings, String clusterName, Clock clock) {
        List<Sink<?>> found = new ArrayList<>();
        for (Sink<?> sink : ServiceLoader.load(Sink.class)) {
            found.add(sink);
        }
        start(found, settings, clusterName, clock);
    }

    /** Starts the given sinks, see {@link #load}. */
    void start(List<Sink<?>> found, SettingsSource settings, String clusterName, Clock clock) {
        Map<String, Sink<?>> byType = new LinkedHashMap<>();
        for (Sink<?> sink : found) {
            String type = sink.type();
            if (type == null || !TYPE.matcher(type).matches()) {
                throw new IllegalStateException(
                        sink.getClass().getName() + " has a sink_type that is not valid");
            }
            if (byType.put(type, sink) != null) {
                throw new IllegalStateException("there are two sinks with the type " + type);
            }
        }
        List<String> types = List.copyOf(byType.keySet());
        byType.forEach((type, sink) -> {
            init(sink, new ServerPluginContext(clusterName, settings.ofSink(type, types), clock));
            sinks.put(type, sink);
        });
        LOG.info("Available sinks: {}", types);
    }

    private static void init(Sink<?> sink, ServerPluginContext context) {
        try {
            sink.init(context);
        } catch (RuntimeException e) {
            throw new IllegalStateException("the sink " + sink.type() + " could not be started", e);
        }
    }

    @Override
    public PreparedSink prepare(String sinkType, String sinkConfig) throws InvalidConfigException {
        Sink<?> sink = sinks.get(sinkType);
        if (sink == null) {
            throw new UnsupportedSinkException(sinkType);
        }
        return prepare(sink, sinkConfig);
    }

    private static <C extends SinkConfig> PreparedSink prepare(Sink<C> sink, String sinkConfig)
            throws InvalidConfigException {
        C config = SinkConfigReader.read(sinkConfig, sink.configType());
        sink.validate(config);
        return new ConfiguredSink<>(sink, config, sink.destination(config));
    }

    @Override
    public void close() {
        sinks.forEach((type, sink) -> {
            try {
                sink.close();
            } catch (RuntimeException e) {
                LOG.error("Closing the sink {} has failed", type, e);
            }
        });
        sinks.clear();
    }

    private record ConfiguredSink<C extends SinkConfig>(Sink<C> sink, C config, String destination)
            implements PreparedSink {
        @Override
        public DeliveryResult deliver(DeliveryRequest request) {
            return sink.deliver(request, config);
        }

        /** Leaves out the configuration, so that it cannot get into a log. */
        @Override
        public String toString() {
            return "ConfiguredSink[type=" + sink.type() + "]";
        }
    }
}

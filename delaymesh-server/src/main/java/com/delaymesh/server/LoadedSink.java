// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.server;

import com.delaymesh.common.PreparedSink;
import com.delaymesh.spi.DeliveryRequest;
import com.delaymesh.spi.DeliveryResult;
import com.delaymesh.spi.InvalidConfigException;
import com.delaymesh.spi.PluginContext;
import com.delaymesh.spi.Sink;
import com.delaymesh.spi.SinkConfig;
import java.util.ArrayList;
import java.util.List;
import java.util.ServiceLoader;

/**
 * A sink together with where it comes from.
 *
 * <p>Many libraries look for their implementations with the class loader of the current thread.
 * Every call of a sink therefore goes through this class, which sets it.
 */
final class LoadedSink<C extends SinkConfig> {
    private interface Call<T, E extends Exception> {
        T run() throws E;
    }

    private final Sink<C> sink;
    private final ClassLoader classLoader;
    private final String origin;
    private final String type;

    /**
     * @param origin describes the plugin in errors
     */
    LoadedSink(Sink<C> sink, ClassLoader classLoader, String origin) {
        this.sink = sink;
        this.classLoader = classLoader;
        this.origin = origin;
        type = inContext(classLoader, sink::type);
    }

    /** Creates all sinks that a class loader finds. */
    static List<LoadedSink<?>> find(ClassLoader classLoader, String origin) {
        return inContext(
                classLoader,
                () -> {
                    List<LoadedSink<?>> found = new ArrayList<>();
                    for (Sink<?> sink : ServiceLoader.load(Sink.class, classLoader)) {
                        found.add(new LoadedSink<>(sink, classLoader, origin));
                    }
                    return found;
                });
    }

    private static <T, E extends Exception> T inContext(ClassLoader classLoader, Call<T, E> call)
            throws E {
        Thread thread = Thread.currentThread();
        ClassLoader before = thread.getContextClassLoader();
        thread.setContextClassLoader(classLoader);
        try {
            return call.run();
        } finally {
            thread.setContextClassLoader(before);
        }
    }

    /** Returns what the sink calls itself, which may be null or not valid. */
    String type() {
        return type;
    }

    String origin() {
        return origin;
    }

    void init(PluginContext context) {
        inContext(
                classLoader,
                () -> {
                    sink.init(context);
                    return null;
                });
    }

    void close() {
        inContext(
                classLoader,
                () -> {
                    sink.close();
                    return null;
                });
    }

    PreparedSink prepare(String sinkConfig) throws InvalidConfigException {
        return LoadedSink.<PreparedSink, InvalidConfigException>inContext(
                classLoader,
                () -> {
                    C config = SinkConfigReader.read(sinkConfig, sink.configType());
                    sink.validate(config);
                    return new Prepared(config, sink.destination(config));
                });
    }

    private final class Prepared implements PreparedSink {
        private final C config;
        private final String destination;

        Prepared(C config, String destination) {
            this.config = config;
            this.destination = destination;
        }

        @Override
        public String destination() {
            return destination;
        }

        @Override
        public DeliveryResult deliver(DeliveryRequest request) {
            return inContext(classLoader, () -> sink.deliver(request, config));
        }

        /** Leaves out the configuration, so that it cannot get into a log. */
        @Override
        public String toString() {
            return "PreparedSink[type=" + type + "]";
        }
    }
}

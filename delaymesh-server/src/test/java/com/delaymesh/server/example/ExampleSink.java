// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.server.example;

import com.delaymesh.spi.DeliveryRequest;
import com.delaymesh.spi.DeliveryResult;
import com.delaymesh.spi.PluginContext;
import com.delaymesh.spi.Sink;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * The sink of an example plugin. The tests pack it into a JAR.
 *
 * <p>It tells which class loader the thread had in every call. The tests cannot access the classes
 * of the plugin, so that this goes through the system properties.
 */
public final class ExampleSink implements Sink<ExampleConfig> {
    /** Ends with the name of the sink's own class loader. */
    public static final String CALLS = "delaymesh.test.example.calls";

    private static final Logger LOG = LoggerFactory.getLogger(ExampleSink.class);

    private final List<String> calls = new CopyOnWriteArrayList<>();

    public ExampleSink() {
        record("new");
    }

    private void record(String call) {
        ClassLoader own = ExampleSink.class.getClassLoader();
        boolean isOwn = Thread.currentThread().getContextClassLoader() == own;
        calls.add(isOwn ? call : call + " with another class loader");
        System.setProperty(CALLS, String.join(",", calls) + " in " + own.getName());
    }

    @Override
    public String type() {
        record("type");
        return "example";
    }

    @Override
    public Class<ExampleConfig> configType() {
        record("configType");
        return ExampleConfig.class;
    }

    @Override
    public void init(PluginContext context) {
        LOG.debug("Starting the example");
        record("init");
    }

    @Override
    public void validate(ExampleConfig config) {
        record("validate");
    }

    @Override
    public String destination(ExampleConfig config) {
        record("destination");
        return config.targetName();
    }

    @Override
    public DeliveryResult deliver(DeliveryRequest request, ExampleConfig config) {
        record("deliver");
        return DeliveryResult.success();
    }

    @Override
    public void close() {
        record("close");
    }
}

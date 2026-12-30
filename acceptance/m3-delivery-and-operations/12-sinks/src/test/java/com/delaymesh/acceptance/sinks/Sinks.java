// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.sinks;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.delaymesh.spi.DeliveryRequest;
import com.delaymesh.spi.DeliveryResult;
import com.delaymesh.spi.PluginContext;
import com.delaymesh.spi.Sink;
import com.delaymesh.spi.SinkConfig;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.ServiceLoader;

/** Creates the sinks like the server does. */
final class Sinks {
    /** The current time of all sinks. */
    static final long NOW = 1_750_000_000_000L;

    static final String TRACE = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01";

    private Sinks() {}

    static <C extends SinkConfig> Sink<C> create(
            String type, Class<C> config, Map<String, String> settings) {
        return create(
                type, config, settings, Clock.fixed(Instant.ofEpochMilli(NOW), ZoneOffset.UTC));
    }

    static <C extends SinkConfig> Sink<C> create(
            String type, Class<C> config, Map<String, String> settings, Clock clock) {
        for (Sink<?> sink : ServiceLoader.load(Sink.class)) {
            if (sink.type().equals(type)) {
                assertEquals(config, sink.configType());
                sink.init(context(settings, clock));
                @SuppressWarnings("unchecked") // The type of its configuration has been checked.
                Sink<C> found = (Sink<C>) sink;
                return found;
            }
        }
        throw new AssertionError("no sink has the type " + type);
    }

    private static PluginContext context(Map<String, String> settings, Clock clock) {
        return new PluginContext() {
            @Override
            public String clusterName() {
                return "test";
            }

            @Override
            public Map<String, String> config() {
                return settings;
            }

            @Override
            public Clock clock() {
                return clock;
            }
        };
    }

    static DeliveryRequest request(String messageId, byte[] payload) {
        return new DeliveryRequest(messageId, 2, NOW - 1_000, payload, TRACE);
    }

    /** Check 9: every delivery ends in time, whatever happens. */
    static <C extends SinkConfig> DeliveryResult deliver(
            Sink<C> sink, DeliveryRequest request, C config) {
        long start = System.nanoTime();
        DeliveryResult result = sink.deliver(request, config);
        long took = (System.nanoTime() - start) / 1_000_000;
        assertTrue(took <= 30_500, () -> "took " + took + " ms");
        return result;
    }

    static void assertResult(DeliveryResult.Type type, String code, DeliveryResult result) {
        assertEquals(List.of(type, "" + code), List.of(result.type(), "" + result.errorCode()));
    }
}

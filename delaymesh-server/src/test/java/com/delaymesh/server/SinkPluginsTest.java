// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.server;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.delaymesh.common.UnsupportedSinkException;
import com.delaymesh.spi.DeliveryRequest;
import com.delaymesh.spi.DeliveryResult;
import com.delaymesh.spi.InvalidConfigException;
import com.delaymesh.spi.PluginContext;
import com.delaymesh.spi.Sink;
import com.delaymesh.spi.SinkConfig;
import java.time.Clock;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

class SinkPluginsTest {
    private record Config(String target) implements SinkConfig {}

    /** Records when it is started and closed. */
    private final class TestSink implements Sink<Config> {
        private final String type;
        private final boolean fails;

        TestSink(String type, boolean fails) {
            this.type = type;
            this.fails = fails;
        }

        @Override
        public String type() {
            return type;
        }

        @Override
        public Class<Config> configType() {
            return Config.class;
        }

        @Override
        public void init(PluginContext context) {
            if (fails) {
                throw new IllegalArgumentException("size is missing");
            }
            events.add(type + context.config());
        }

        @Override
        public void validate(Config config) throws InvalidConfigException {
            if (config.target() == null) {
                throw new InvalidConfigException("target is missing");
            }
        }

        @Override
        public String destination(Config config) {
            return "to " + config.target();
        }

        @Override
        public DeliveryResult deliver(DeliveryRequest request, Config config) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void close() {
            events.add(type + " closed");
        }
    }

    private final List<String> events = new ArrayList<>();
    private final SinkPlugins sinks = new SinkPlugins();

    private void start(Sink<?>... found) {
        sinks.start(
                List.of(found),
                TestSettings.source(Map.of("DELAYMESH_SINK_A_SIZE", "5")),
                "cluster",
                Clock.systemUTC());
    }

    @Test
    void preparesConfigurations() throws InvalidConfigException {
        start(new TestSink("a", false));
        assertEquals("to x", sinks.prepare("a", "{\"target\":\"x\"}").destination());
        assertFalse(sinks.prepare("a", "{\"target\":\"s3cret\"}").toString().contains("s3cret"));
        assertThrows(InvalidConfigException.class, () -> sinks.prepare("a", "{}"));
        assertThrows(UnsupportedSinkException.class, () -> sinks.prepare("b", "{}"));
    }

    @Test
    void startsAndClosesTheSinks() {
        start(new TestSink("a", false), new TestSink("b", false));
        assertEquals(List.of("a{size=5}", "b{}"), events);
        sinks.close();
        sinks.close();
        assertEquals(4, events.size());
        assertTrue(events.containsAll(List.of("a closed", "b closed")));
    }

    @Test
    void worksWithoutSinks() {
        start();
        assertThrows(UnsupportedSinkException.class, () -> sinks.prepare("a", "{}"));
    }

    @Test
    void closesOnlyWhatWasStarted() {
        IllegalStateException e =
                assertThrows(
                        IllegalStateException.class,
                        () ->
                                start(
                                        new TestSink("a", false),
                                        new TestSink("b", true),
                                        new TestSink("c", false)));
        assertEquals("size is missing", e.getCause().getMessage());
        sinks.close();
        assertEquals(List.of("a{size=5}", "a closed"), events);
    }

    @Test
    void rejectsAmbiguousAndMalformedTypes() {
        assertThrows(
                IllegalStateException.class,
                () -> start(new TestSink("a", false), new TestSink("a", false)));
        assertThrows(IllegalStateException.class, () -> start(new TestSink("A", false)));
        assertThrows(IllegalStateException.class, () -> start(new TestSink(null, false)));
        assertEquals(List.of(), events);
    }
}

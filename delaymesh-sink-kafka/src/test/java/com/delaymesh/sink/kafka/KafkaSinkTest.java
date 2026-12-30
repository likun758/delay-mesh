// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.sink.kafka;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.delaymesh.spi.DeliveryRequest;
import com.delaymesh.spi.DeliveryResult;
import com.delaymesh.spi.InvalidConfigException;
import com.delaymesh.spi.PluginContext;
import com.delaymesh.spi.Sink;
import com.delaymesh.spi.TargetNotAllowedException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.time.Clock;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.ServiceLoader;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.logging.Handler;
import java.util.logging.LogRecord;
import java.util.logging.Logger;
import java.util.logging.SimpleFormatter;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.header.Header;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

class KafkaSinkTest {
    private record Context(Map<String, String> config) implements PluginContext {
        @Override
        public String clusterName() {
            return "test";
        }

        @Override
        public Clock clock() {
            return Clock.systemUTC();
        }
    }

    /** Collects the complete lines, because the logger must stay referenced. */
    private static final class Log extends Handler implements AutoCloseable {
        private static final Logger LOGGER = Logger.getLogger("com.delaymesh.sink.kafka");

        final List<String> lines = new CopyOnWriteArrayList<>();

        Log() {
            LOGGER.addHandler(this);
        }

        @Override
        public void publish(LogRecord record) {
            lines.add(new SimpleFormatter().format(record));
        }

        @Override
        public void flush() {}

        @Override
        public void close() {
            LOGGER.removeHandler(this);
        }
    }

    private final List<KafkaSink> sinks = new ArrayList<>();
    private final KafkaSink sink = create(Map.of());

    private KafkaSink create(Map<String, String> settings) {
        KafkaSink created = new KafkaSink();
        sinks.add(created);
        created.init(new Context(settings));
        return created;
    }

    @AfterEach
    void close() {
        sinks.forEach(KafkaSink::close);
    }

    private static DeliveryRequest request(String trace) {
        return new DeliveryRequest("3-7", 2, 1, new byte[] {1, 2}, trace);
    }

    private static KafkaSinkConfig config(String servers, String topic) {
        return new KafkaSinkConfig(servers, topic, null, null);
    }

    @Test
    void isFoundByTheServiceLoader() {
        Sink<?> found = ServiceLoader.load(Sink.class).findFirst().orElseThrow();
        assertInstanceOf(KafkaSink.class, found);
        assertEquals("kafka", found.type());
        assertEquals(KafkaSinkConfig.class, found.configType());
    }

    private void assertInvalid(KafkaSinkConfig config) {
        InvalidConfigException e =
                assertThrows(InvalidConfigException.class, () -> sink.validate(config));
        assertEquals(InvalidConfigException.class, e.getClass());
        assertFalse(e.getMessage().contains("s3cret"), e.getMessage());
        assertEquals("INVALID_SINK_CONFIG", sink.deliver(request(null), config).errorCode());
    }

    @Test
    void refusesWrongFields() {
        assertInvalid(config(null, "t"));
        assertInvalid(config("s3cret", "t"));
        for (String topic : new String[] {null, "", ".", "..", "s3cret!", "a\n", "a".repeat(250)}) {
            assertInvalid(config("a:1", topic));
        }
        for (String name : List.of("traceparent", "TraceState", "delaymesh-", "DelayMesh-A")) {
            assertInvalid(new KafkaSinkConfig("a:1", "t", null, Map.of(name, "s3cret")));
        }
        Map<String, String> missing = new HashMap<>();
        missing.put("a", null);
        assertInvalid(new KafkaSinkConfig("a:1", "t", null, missing));
    }

    @Test
    void acceptsTheLimits() {
        for (String topic : List.of("a", "...", ".a", "A-z_0.9", "a".repeat(249))) {
            assertDoesNotThrow(() -> sink.validate(config("a:1", topic)));
        }
    }

    @Test
    void refusesTargets() {
        KafkaSinkConfig config = config("127.0.0.1:1", "t");
        assertThrows(TargetNotAllowedException.class, () -> sink.validate(config));
        DeliveryResult result = sink.deliver(request(null), config);
        assertEquals(DeliveryResult.Type.PERMANENT_FAILURE, result.type());
        assertEquals("SINK_TARGET_NOT_ALLOWED", result.errorCode());
        KafkaSink listed = create(Map.of("allowed-bootstrap", " 127.0.0.1:1 , b:1"));
        assertDoesNotThrow(() -> listed.validate(config));
        assertThrows(TargetNotAllowedException.class, () -> listed.validate(config("c:1", "t")));
    }

    /** Nobody listens at the port of the proxy, so that using it would fail. */
    @Test
    void theProxyOfTheSystemIsNotUsed() throws Exception {
        try (ServerSocket server = new ServerSocket(0, 10, InetAddress.getByName("127.0.0.1"))) {
            System.setProperty("socksProxyHost", "127.0.0.1");
            System.setProperty("socksProxyPort", "1");
            // An empty list also sends connections to this computer to the proxy.
            System.setProperty("socksNonProxyHosts", "");
            server.setSoTimeout(60_000);
            String address = "127.0.0.1:" + server.getLocalPort();
            KafkaSink listed = create(Map.of("allowed-bootstrap", address));
            Thread delivery =
                    Thread.ofVirtual()
                            .start(() -> listed.deliver(request(null), config(address, "t")));
            assertDoesNotThrow(() -> server.accept().close());
            delivery.join();
        } finally {
            System.clearProperty("socksProxyHost");
            System.clearProperty("socksProxyPort");
            System.clearProperty("socksNonProxyHosts");
        }
    }

    @Test
    void theServersAreTheDestination() {
        assertEquals("a:2,b:1", sink.destination(config(" B:1, a:2", "t")));
    }

    private static Map<String, String> headers(ProducerRecord<byte[], byte[]> record) {
        Map<String, String> headers = new HashMap<>();
        for (Header header : record.headers()) {
            headers.put(header.key(), new String(header.value(), UTF_8));
        }
        return headers;
    }

    @Test
    void createsTheRecord() {
        DeliveryRequest request = request("trace");
        ProducerRecord<byte[], byte[]> record =
                KafkaSink.createRecord(
                        request,
                        new KafkaSinkConfig("a:1", "t", "k\u00e9y", Map.of("X", "\u00e4")));
        assertEquals("t", record.topic());
        assertArrayEquals("k\u00e9y".getBytes(UTF_8), record.key());
        assertSame(request.payload(), record.value());
        assertEquals(
                Map.of(
                        "X", "\u00e4",
                        "delaymesh-message-id", "3-7",
                        "delaymesh-attempt", "2",
                        "traceparent", "trace"),
                headers(record));
        record = KafkaSink.createRecord(request(null), config("a:1", "t"));
        assertArrayEquals("3-7".getBytes(UTF_8), record.key());
        assertEquals(
                Map.of("delaymesh-message-id", "3-7", "delaymesh-attempt", "2"), headers(record));
    }

    @Test
    void theConfigurationShowsNothing() {
        KafkaSinkConfig config =
                new KafkaSinkConfig("s3cret", "s3cret", "s3cret", Map.of("s3cret", "s3cret"));
        assertFalse(config.toString().contains("s3cret"));
    }

    @Test
    void wrongSettingsPreventTheStart() {
        IllegalArgumentException e =
                assertThrows(
                        IllegalArgumentException.class,
                        () -> create(Map.of("allowed-bootstrap", "s3cret")));
        assertTrue(e.getMessage().startsWith("DELAYMESH_SINK_KAFKA_ALLOWED_BOOTSTRAP: entry 1"));
        assertThrows(
                IllegalArgumentException.class,
                () -> create(Map.of("client-config", "does/not/exist")));
    }

    @Test
    void warnsOnlyIfThereIsNoList() {
        try (Log log = new Log()) {
            create(Map.of("allowed-bootstrap", "a:1"));
            assertEquals(List.of(), log.lines);
            create(Map.of());
            assertEquals(1, log.lines.size());
            assertTrue(log.lines.getFirst().contains("DELAYMESH_SINK_KAFKA_ALLOWED_BOOTSTRAP "));
        }
    }

    /** The messages of the exceptions contain servers and topics. */
    @Test
    void anUnknownErrorIsLoggedWithoutItsMessages() {
        ProducerFactory factory =
                new ProducerFactory(
                        Map.of(),
                        new ServerPolicy(null),
                        name -> new InetAddress[] {Addresses.parse("10.0.0.1")},
                        settings -> {
                            throw new KafkaException("s3cret", new IllegalStateException("s3cret"));
                        });
        try (Log log = new Log();
                ProducerPool pool = new ProducerPool(factory, Clock.systemUTC())) {
            DeliveryResult result =
                    pool.send(
                            BootstrapServers.parse("s3cret:1"),
                            new ProducerRecord<>("s3cret", new byte[0]));
            assertEquals(DeliveryResult.Type.RETRYABLE_FAILURE, result.type());
            assertEquals("KAFKA_ERROR", result.errorCode());
            assertEquals(1, log.lines.size());
            String line = log.lines.getFirst();
            assertTrue(
                    line.contains(
                            "[org.apache.kafka.common.KafkaException,"
                                    + " java.lang.IllegalStateException]"),
                    line);
            assertFalse(line.contains("s3cret"), line);
            assertFalse(result.toString().contains("s3cret"));
        }
    }
}

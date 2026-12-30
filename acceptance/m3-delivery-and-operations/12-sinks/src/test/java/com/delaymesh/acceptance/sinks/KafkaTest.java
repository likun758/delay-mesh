// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.sinks;

import static com.delaymesh.acceptance.sinks.Sinks.assertResult;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.delaymesh.sink.kafka.KafkaSinkConfig;
import com.delaymesh.spi.DeliveryRequest;
import com.delaymesh.spi.DeliveryResult;
import com.delaymesh.spi.DeliveryResult.Type;
import com.delaymesh.spi.InvalidConfigException;
import com.delaymesh.spi.Sink;
import com.delaymesh.spi.TargetNotAllowedException;
import java.io.IOException;
import java.lang.management.ManagementFactory;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BooleanSupplier;
import javax.management.InstanceNotFoundException;
import javax.management.JMException;
import javax.management.MBeanServer;
import javax.management.ObjectName;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

/** Checks 1, 2, 7, 8 and 9 for Kafka. */
class KafkaTest {
    private static final AtomicInteger NAMES = new AtomicInteger();

    private final List<AutoCloseable> resources = new ArrayList<>();
    private final AtomicLong now = new AtomicLong(Sinks.NOW);

    @AfterEach
    void close() throws Exception {
        for (AutoCloseable resource : resources) {
            resource.close();
        }
        until(10, () -> producers().isEmpty());
    }

    private Sink<KafkaSinkConfig> create(Map<String, String> settings) {
        Clock clock =
                new Clock() {
                    @Override
                    public ZoneId getZone() {
                        return ZoneOffset.UTC;
                    }

                    @Override
                    public Clock withZone(ZoneId zone) {
                        return this;
                    }

                    @Override
                    public Instant instant() {
                        return Instant.ofEpochMilli(now.get());
                    }
                };
        Sink<KafkaSinkConfig> sink = Sinks.create("kafka", KafkaSinkConfig.class, settings, clock);
        resources.add(sink);
        return sink;
    }

    /** Servers of this computer have to be in the list. */
    private Sink<KafkaSinkConfig> allowing(String... servers) {
        return create(Map.of("allowed-bootstrap", String.join(",", servers)));
    }

    private static KafkaSinkConfig to(String servers, String topic) {
        return new KafkaSinkConfig(servers, topic, null, null);
    }

    private static DeliveryResult deliver(
            Sink<KafkaSinkConfig> sink, KafkaSinkConfig config, int size) {
        return Sinks.deliver(sink, Sinks.request("3-7", new byte[size]), config);
    }

    /** The running producers of this JVM, each with the time when it was created. */
    private static Set<String> producers() {
        MBeanServer server = ManagementFactory.getPlatformMBeanServer();
        Set<String> found = new HashSet<>();
        try {
            for (ObjectName name :
                    server.queryNames(new ObjectName("kafka.producer:type=app-info,id=*"), null)) {
                try {
                    found.add(name + " " + server.getAttribute(name, "StartTimeMs"));
                } catch (InstanceNotFoundException e) {
                    // It was closed in the meantime.
                }
            }
        } catch (JMException e) {
            throw new IllegalStateException(e);
        }
        return found;
    }

    private static void until(int seconds, BooleanSupplier condition) {
        long end = System.nanoTime() + seconds * 1_000_000_000L;
        while (!condition.getAsBoolean()) {
            assertTrue(System.nanoTime() < end, () -> "not within " + seconds + " seconds");
            try {
                Thread.sleep(20);
            } catch (InterruptedException e) {
                throw new IllegalStateException(e);
            }
        }
    }

    /** A server that accepts connections, but never answers. */
    private String silent() {
        try {
            ServerSocket socket = new ServerSocket(0, 200, InetAddress.getByName("127.0.0.1"));
            resources.add(socket);
            return "127.0.0.1:" + socket.getLocalPort();
        } catch (IOException e) {
            throw new AssertionError(e);
        }
    }

    private static String header(ConsumerRecord<?, ?> record, String name) {
        var values = record.headers().headers(name).iterator();
        if (!values.hasNext()) {
            return null;
        }
        String value = new String(values.next().value(), UTF_8);
        assertFalse(values.hasNext(), () -> name + " was sent twice");
        return value;
    }

    @Test
    void writesTheRecord() {
        Broker.topic("records");
        Sink<KafkaSinkConfig> sink = allowing(Broker.open());
        byte[] payload = new byte[64 * 1024];
        new Random(1).nextBytes(payload);
        DeliveryRequest request = Sinks.request("3-7", payload);
        KafkaSinkConfig config =
                new KafkaSinkConfig(Broker.open(), "records", "kéy", Map.of("X-Order", "ä b"));
        assertResult(Type.SUCCESS, null, Sinks.deliver(sink, request, config));
        DeliveryRequest first = new DeliveryRequest("3-8", 1, Sinks.NOW, new byte[0], null);
        assertResult(Type.SUCCESS, null, Sinks.deliver(sink, first, to(Broker.open(), "records")));

        List<ConsumerRecord<byte[], byte[]>> records = Broker.records("records");
        assertEquals(2, records.size());
        ConsumerRecord<byte[], byte[]> record = records.getFirst();
        assertArrayEquals(payload, record.value());
        assertArrayEquals("kéy".getBytes(UTF_8), record.key());
        assertEquals("ä b", header(record, "X-Order"));
        assertEquals("3-7", header(record, "delaymesh-message-id"));
        assertEquals("2", header(record, "delaymesh-attempt"));
        assertEquals(Sinks.TRACE, header(record, "traceparent"));
        record = records.get(1);
        assertEquals(0, record.value().length);
        assertArrayEquals("3-8".getBytes(UTF_8), record.key());
        assertEquals("1", header(record, "delaymesh-attempt"));
        assertNull(header(record, "traceparent"));
    }

    @Test
    void theErrorDecides() throws IOException {
        Broker.topic("small", "max.message.bytes=1000");
        String silent = silent();
        String unknown = "a.unknown.test:9092,b.unknown.test:9092";
        Sink<KafkaSinkConfig> sink = allowing(Broker.open(), silent, unknown);
        assertResult(
                Type.PERMANENT_FAILURE,
                "KAFKA_INVALID_RECORD",
                deliver(sink, to(Broker.open(), "small"), 5_000));
        assertResult(Type.SUCCESS, null, deliver(sink, to(Broker.open(), "small"), 10));
        // It may be created later.
        assertResult(
                Type.RETRYABLE_FAILURE,
                "KAFKA_TIMEOUT",
                deliver(sink, to(Broker.open(), "missing"), 1));
        assertResult(Type.RETRYABLE_FAILURE, "KAFKA_TIMEOUT", deliver(sink, to(silent, "a"), 1));
        assertResult(
                Type.RETRYABLE_FAILURE, "KAFKA_UNAVAILABLE", deliver(sink, to(unknown, "a"), 1));
    }

    private static Map<String, String> login(Path directory, String user, String password)
            throws IOException {
        Path file = directory.resolve("client.properties");
        Files.writeString(
                file,
                """
                security.protocol=SASL_PLAINTEXT
                sasl.mechanism=SCRAM-SHA-256
                sasl.jaas.config=org.apache.kafka.common.security.scram.ScramLoginModule required \
                  username="%s" password="%s";
                """
                        .formatted(user, password));
        return Map.of("client-config", file.toString(), "allowed-bootstrap", Broker.secure());
    }

    /** A producer that could not log in never works again. */
    @Test
    void deliversAgainWhenTheLoginWorks(@TempDir Path directory) throws IOException {
        Broker.topic("private");
        Broker.onlyFor("private", "somebody");
        Sink<KafkaSinkConfig> sink = create(login(directory, "late", "example"));
        KafkaSinkConfig config = to(Broker.secure(), "events");
        for (int i = 0; i < 3; i++) {
            assertResult(Type.PERMANENT_FAILURE, "KAFKA_AUTH_FAILED", deliver(sink, config, 1));
        }
        Broker.user("late", "example");
        until(20, () -> deliver(sink, config, 1).type() == Type.SUCCESS);
        until(20, () -> producers().size() == 1);
        assertResult(
                Type.PERMANENT_FAILURE,
                "KAFKA_AUTH_FAILED",
                deliver(sink, to(Broker.secure(), "private"), 1));
        assertResult(Type.SUCCESS, null, deliver(sink, config, 1));
    }

    @Test
    void theProducerIsUsedAgainUntilItIsIdle() {
        Sink<KafkaSinkConfig> sink = allowing(Broker.open(), "localhost:" + Broker.OPEN);
        Set<String> seen = new HashSet<>();
        String other = "LOCALHOST:" + Broker.OPEN;
        for (int i = 0; i < 1_000; i++) {
            // The same servers, written in another way.
            String servers =
                    i % 2 == 0
                            ? Broker.open() + "," + other
                            : " localhost:" + Broker.OPEN + " , " + Broker.open();
            assertResult(Type.SUCCESS, null, deliver(sink, to(servers, "events"), 10));
            seen.addAll(producers());
        }
        assertEquals(1, seen.size());

        now.addAndGet(9 * 60_000);
        deliver(sink, to(Broker.open() + "," + other, "events"), 10);
        now.addAndGet(9 * 60_000);
        // Longer than the time between two checks.
        long end = System.nanoTime() + 12_000_000_000L;
        until(15, () -> System.nanoTime() > end);
        assertEquals(seen, producers());
        now.addAndGet(61_000);
        until(15, () -> producers().isEmpty());
        assertResult(
                Type.SUCCESS, null, deliver(sink, to(Broker.open() + "," + other, "events"), 10));
        seen.addAll(producers());
        assertEquals(2, seen.size());
    }

    @Test
    void theOldestOfTooManyProducersIsClosed() {
        List<String> servers = new ArrayList<>();
        for (int i = 0; i < 34; i++) {
            Names.set("many" + i + ".test", "127.0.0.1");
            servers.add("many" + i + ".test:" + Broker.OPEN);
        }
        Sink<KafkaSinkConfig> sink = allowing(servers.toArray(new String[0]));
        Set<String> first = Set.of();
        for (int i = 0; i < 32; i++) {
            assertResult(Type.SUCCESS, null, deliver(sink, to(servers.get(i), "events"), 1));
            now.incrementAndGet();
            if (i == 1) {
                first = producers();
            }
        }
        Set<String> all = producers();
        assertEquals(32, all.size());
        assertResult(Type.SUCCESS, null, deliver(sink, to(servers.get(32), "events"), 1));
        assertResult(Type.SUCCESS, null, deliver(sink, to(servers.get(33), "events"), 1));
        until(10, () -> producers().size() == 32);
        Set<String> kept = new HashSet<>(all);
        kept.retainAll(producers());
        all.removeAll(first);
        assertEquals(all, kept);
    }

    /** They are all busy with servers that do not answer. */
    @Test
    void anotherProducerIsNotCreatedWhileAllAreBusy() throws Exception {
        List<String> servers = new ArrayList<>(List.of(Broker.open()));
        for (int i = 0; i < 32; i++) {
            servers.add(silent());
        }
        Sink<KafkaSinkConfig> sink = allowing(servers.toArray(new String[0]));
        try (ExecutorService threads = Executors.newVirtualThreadPerTaskExecutor()) {
            for (String server : servers.subList(1, 33)) {
                // Four are sent at a time, and each takes three seconds.
                for (int i = 0; i < 8; i++) {
                    threads.submit(() -> deliver(sink, to(server, "a"), 1));
                }
            }
            until(5, () -> producers().size() == 32);
            assertResult(
                    Type.RETRYABLE_FAILURE,
                    "KAFKA_BUSY",
                    deliver(sink, to(Broker.open(), "events"), 1));
        }
        assertResult(Type.SUCCESS, null, deliver(sink, to(Broker.open(), "events"), 1));
    }

    @Test
    void aSilentServerDoesNotHoldUpAnother() throws Exception {
        KafkaSinkConfig silent = to(silent(), "a");
        Sink<KafkaSinkConfig> sink = allowing(Broker.open(), silent.bootstrapServers());
        assertResult(Type.SUCCESS, null, deliver(sink, to(Broker.open(), "events"), 1));
        try (ExecutorService threads = Executors.newVirtualThreadPerTaskExecutor()) {
            List<Future<DeliveryResult>> waiting = new ArrayList<>();
            long begin = System.nanoTime();
            for (int i = 0; i < 230; i++) {
                waiting.add(threads.submit(() -> deliver(sink, silent, 1)));
            }
            List<Callable<DeliveryResult>> calls = new ArrayList<>();
            KafkaSinkConfig working = to(Broker.open(), "events");
            AtomicInteger busy = new AtomicInteger();
            for (int i = 0; i < 500; i++) {
                calls.add(() -> {
                    DeliveryResult result = deliver(sink, working, 100);
                    while ("KAFKA_BUSY".equals(result.errorCode())) {
                        busy.incrementAndGet();
                        Thread.sleep(50);
                        result = deliver(sink, working, 100);
                    }
                    return result;
                });
            }
            long start = System.nanoTime();
            for (Future<DeliveryResult> result : threads.invokeAll(calls)) {
                assertResult(Type.SUCCESS, null, result.get());
            }
            long took = (System.nanoTime() - start) / 1_000_000;
            assertTrue(took < 10_000, () -> "took " + took + " ms");

            int rejected = 0;
            for (Future<DeliveryResult> result : waiting) {
                if ("KAFKA_BUSY".equals(result.get().errorCode())) {
                    rejected++;
                } else {
                    assertResult(Type.RETRYABLE_FAILURE, "KAFKA_TIMEOUT", result.get());
                }
            }
            // Four are being sent, and 200 wait.
            assertTrue(rejected >= 26 && rejected <= 30, "rejected " + rejected);
            long all = (System.nanoTime() - begin) / 1_000_000;
            assertTrue(all < 15_000, () -> "took " + all + " ms");
        }
    }

    @ParameterizedTest
    @CsvSource({
        "a.example.com:9092, a.example.com:9092, true",
        "'A.example.com:9092, b:1', 'b:1,a.EXAMPLE.com:9092', true",
        "a.example.com:9092, a.example.com:9093, false",
        "a.example.com:9092, 'a.example.com:9092,b:1', false",
        "a.example.com:9092, b.a.example.com:9092, false",
        ", a.example.com:9092, true",
        ", 10.0.0.1:9092, true",
        ", '10.0.0.1:9092,169.254.169.254:80', false",
        ", 0.0.0.0:9092, false",
        ", 127.0.0.1:9092, false",
        ", [::1]:9092, false",
        "' 127.0.0.1:9092 , b:1', 127.0.0.1:9092, true",
        ", [::ffff:169.254.169.254]:80, false",
        ", [fd00:ec2::254]:80, false",
        "169.254.169.254:80, 169.254.169.254:80, false"
    })
    void onlyAllowedServersAreUsed(String allowed, String servers, boolean accepted)
            throws InvalidConfigException {
        Sink<KafkaSinkConfig> sink =
                create(allowed == null ? Map.of() : Map.of("allowed-bootstrap", allowed));
        if (accepted) {
            sink.validate(to(servers, "a"));
        } else {
            assertThrows(TargetNotAllowedException.class, () -> sink.validate(to(servers, "a")));
            assertResult(
                    Type.PERMANENT_FAILURE,
                    "SINK_TARGET_NOT_ALLOWED",
                    deliver(sink, to(servers, "a"), 1));
            assertEquals(Set.of(), producers());
        }
    }

    @Test
    void theAddressesOfANameAreChecked() {
        Names.set("metadata.test", "10.0.0.1", "169.254.169.254");
        Names.set("local.test", "127.0.0.1");
        String metadata = "metadata.test:80";
        String local = "local.test:" + Broker.OPEN;
        for (Sink<KafkaSinkConfig> sink : List.of(create(Map.of()), allowing(metadata))) {
            assertResult(
                    Type.PERMANENT_FAILURE,
                    "SINK_TARGET_NOT_ALLOWED",
                    deliver(sink, to(metadata, "a"), 1));
        }
        assertResult(
                Type.PERMANENT_FAILURE,
                "SINK_TARGET_NOT_ALLOWED",
                deliver(create(Map.of()), to(local, "events"), 1));
        assertEquals(Set.of(), producers());
        assertResult(Type.SUCCESS, null, deliver(allowing(local), to(local, "events"), 1));
    }

    /** Anybody could name a server of their own, and would be told the password. */
    @Test
    void aLoginNeedsAListOfServers(@TempDir Path directory) throws IOException {
        Map<String, String> settings = login(directory, "somebody", "example");
        assertThrows(
                RuntimeException.class,
                () -> create(Map.of("client-config", settings.get("client-config"))));
        create(settings);
    }

    @Test
    void wrongFieldsAreRejected() {
        Sink<KafkaSinkConfig> sink = create(Map.of());
        List<KafkaSinkConfig> wrong = new ArrayList<>();
        for (String servers :
                new String[] {
                    null,
                    "",
                    "secret",
                    "secret:",
                    "secret:0",
                    "secret:70000",
                    "secret:1,",
                    "http://secret:1",
                    "127.1:9092",
                    "2130706433:9092",
                    "::1:9092"
                }) {
            wrong.add(to(servers, "a"));
        }
        for (String topic : new String[] {null, "", ".", "..", "secret secret", "x".repeat(250)}) {
            wrong.add(to("a:1", topic));
        }
        for (String name :
                List.of("traceparent", "TraceState", "DelayMesh-attempt", "delaymesh-x")) {
            wrong.add(new KafkaSinkConfig("a:1", "a", null, Map.of(name, "secret")));
        }
        for (KafkaSinkConfig config : wrong) {
            InvalidConfigException e =
                    assertThrows(InvalidConfigException.class, () -> sink.validate(config));
            assertFalse(e instanceof TargetNotAllowedException);
            assertFalse(e.getMessage().contains("secret"), e.getMessage());
        }
    }

    @Test
    void theDestinationIsTheListOfServers() {
        Sink<KafkaSinkConfig> sink = create(Map.of());
        assertEquals(sink.destination(to("b:1,A:2", "x")), sink.destination(to(" a:2 , B:1", "y")));
        assertFalse(sink.destination(to("b:1,a:2", "x")).equals(sink.destination(to("b:1", "x"))));
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "acks=1",
                "enable.idempotence=false",
                "max.block.ms=60000",
                "request.timeout.ms=30000",
                "delivery.timeout.ms=120000",
                "bootstrap.servers=a:1",
                "bootstrap.resolve.timeout.ms=1000",
                "transactional.id=a",
                "retries=0",
                "max.in.flight.requests.per.connection=6",
                "linger.ms=2001",
                "acks=nonsense",
                "key.serializer=org.apache.kafka.common.serialization.StringSerializer",
                "value.serializer=org.apache.kafka.common.serialization.StringSerializer"
            })
    void someParametersCannotBeChanged(String line, @TempDir Path directory) throws IOException {
        Path file = directory.resolve("client.properties");
        Files.writeString(file, "client.id=a\n" + line + "\n");
        assertThrows(
                RuntimeException.class, () -> create(Map.of("client-config", file.toString())));
        Files.delete(file);
        assertThrows(
                RuntimeException.class, () -> create(Map.of("client-config", file.toString())));
    }
}

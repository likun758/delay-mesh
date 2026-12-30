// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.sink.kafka;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;

import com.delaymesh.spi.DeliveryRequest;
import com.delaymesh.spi.DeliveryResult;
import com.delaymesh.spi.PluginContext;
import java.io.IOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.time.Clock;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ThreadLocalRandom;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.Container.ExecResult;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;

/** With a real Kafka. */
class KafkaSinkIT {
    /** Clients connect to the port that Kafka tells them, so it must be known before the start. */
    private static final class Kafka extends GenericContainer<Kafka> {
        Kafka(int port) {
            super("apache/kafka:4.4.0");
            addFixedExposedPort(port, 9092);
            withEnv(
                    Map.ofEntries(
                            Map.entry("KAFKA_NODE_ID", "1"),
                            Map.entry("KAFKA_PROCESS_ROLES", "broker,controller"),
                            Map.entry(
                                    "KAFKA_LISTENERS",
                                    "PUBLIC://:9092,CONTROLLER://:9093,LOCAL://:9094"),
                            Map.entry(
                                    "KAFKA_ADVERTISED_LISTENERS",
                                    "PUBLIC://127.0.0.1:" + port + ",LOCAL://localhost:9094"),
                            Map.entry(
                                    "KAFKA_LISTENER_SECURITY_PROTOCOL_MAP",
                                    "PUBLIC:PLAINTEXT,CONTROLLER:PLAINTEXT,LOCAL:PLAINTEXT"),
                            Map.entry("KAFKA_INTER_BROKER_LISTENER_NAME", "LOCAL"),
                            Map.entry("KAFKA_CONTROLLER_LISTENER_NAMES", "CONTROLLER"),
                            Map.entry("KAFKA_CONTROLLER_QUORUM_VOTERS", "1@localhost:9093"),
                            Map.entry("KAFKA_AUTO_CREATE_TOPICS_ENABLE", "false"),
                            Map.entry("KAFKA_HEAP_OPTS", "-Xmx256m")));
            waitingFor(Wait.forLogMessage(".*Kafka Server started.*", 1));
        }
    }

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

    private static final int PORT = freePort();
    private static final String SERVER = "127.0.0.1:" + PORT;
    private static final Kafka KAFKA = new Kafka(PORT);

    private final KafkaSink sink = new KafkaSink();

    /**
     * Returns a port that nobody uses, neither on the loopback address nor on all addresses. It is
     * below those that the system uses for outgoing connections.
     */
    private static int freePort() {
        while (true) {
            int port = ThreadLocalRandom.current().nextInt(10_000, 30_000);
            try {
                new ServerSocket(port, 1, InetAddress.getByName("127.0.0.1")).close();
                new ServerSocket(port).close();
                return port;
            } catch (IOException e) {
                // In use: try another one.
            }
        }
    }

    @BeforeAll
    static void startKafka() throws Exception {
        KAFKA.start();
        createTopic("events", "");
        createTopic("small", "--config max.message.bytes=1000");
    }

    private static void createTopic(String name, String more) throws Exception {
        ExecResult result =
                KAFKA.execInContainer(
                        "sh",
                        "-c",
                        "/opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9094"
                                + " --create --partitions 1 --topic "
                                + name
                                + " "
                                + more);
        assertEquals(0, result.getExitCode(), result::getStderr);
    }

    @AfterAll
    static void stopKafka() {
        KAFKA.stop();
    }

    @BeforeEach
    void create() {
        sink.init(new Context(Map.of("allowed-bootstrap", SERVER)));
    }

    @AfterEach
    void close() {
        sink.close();
    }

    private DeliveryResult deliver(String topic, byte[] payload) {
        return sink.deliver(
                new DeliveryRequest("3-7", 2, 1, payload, "trace"),
                new KafkaSinkConfig(SERVER, topic, "key", Map.of("X", "y")));
    }

    @Test
    void writesTheRecord() {
        byte[] payload = new byte[64 * 1024];
        for (int i = 0; i < payload.length; i++) {
            payload[i] = (byte) (i * 31);
        }
        assertEquals(DeliveryResult.success(), deliver("events", payload));
        TopicPartition partition = new TopicPartition("events", 0);
        try (KafkaConsumer<byte[], byte[]> consumer =
                new KafkaConsumer<>(
                        Map.of("bootstrap.servers", SERVER),
                        new ByteArrayDeserializer(),
                        new ByteArrayDeserializer())) {
            consumer.assign(List.of(partition));
            consumer.seekToBeginning(List.of(partition));
            ConsumerRecords<byte[], byte[]> records = consumer.poll(Duration.ofSeconds(60));
            assertEquals(1, records.count());
            ConsumerRecord<byte[], byte[]> record = records.iterator().next();
            assertArrayEquals(payload, record.value());
            assertEquals("key", new String(record.key(), UTF_8));
            assertEquals("y", header(record, "X"));
            assertEquals("3-7", header(record, "delaymesh-message-id"));
            assertEquals("2", header(record, "delaymesh-attempt"));
            assertEquals("trace", header(record, "traceparent"));
        }
    }

    private static String header(ConsumerRecord<?, ?> record, String name) {
        return new String(record.headers().lastHeader(name).value(), UTF_8);
    }

    @Test
    void reportsFailures() {
        assertEquals("KAFKA_INVALID_RECORD", deliver("small", new byte[5_000]).errorCode());
        assertEquals("KAFKA_TIMEOUT", deliver("missing", new byte[1]).errorCode());
        assertEquals(DeliveryResult.success(), deliver("small", new byte[1]));
    }
}

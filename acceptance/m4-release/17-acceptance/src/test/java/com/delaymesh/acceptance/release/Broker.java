// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.release;

import java.io.IOException;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.testcontainers.DockerClientFactory;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;

/** A Kafka broker that can be stopped and started again. */
final class Broker {
    private static final class Kafka extends GenericContainer<Kafka> {
        Kafka(int port) {
            super("apache/kafka:4.4.0");
            // Clients connect to the port that the broker tells them, also after a new start.
            addFixedExposedPort(port, 9092);
        }
    }

    private static final int PORT = Services.freePort();
    private static final Kafka KAFKA = new Kafka(PORT);

    static {
        KAFKA.withEnv(
                        Map.of(
                                "KAFKA_NODE_ID", "1",
                                "KAFKA_PROCESS_ROLES", "broker,controller",
                                "KAFKA_LISTENERS",
                                        "PLAINTEXT://:9092,CONTROLLER://:9093,LOCAL://:9095",
                                "KAFKA_ADVERTISED_LISTENERS",
                                        "PLAINTEXT://127.0.0.1:" + PORT + ",LOCAL://localhost:9095",
                                "KAFKA_LISTENER_SECURITY_PROTOCOL_MAP",
                                        "PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT,LOCAL:PLAINTEXT",
                                "KAFKA_INTER_BROKER_LISTENER_NAME", "LOCAL",
                                "KAFKA_CONTROLLER_LISTENER_NAMES", "CONTROLLER",
                                "KAFKA_CONTROLLER_QUORUM_VOTERS", "1@localhost:9093",
                                "KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR", "1"))
                .waitingFor(Wait.forLogMessage(".*Kafka Server started.*", 1))
                .start();
    }

    private Broker() {}

    static String address() {
        return "127.0.0.1:" + PORT;
    }

    static void topic(String name) {
        try {
            var result =
                    KAFKA.execInContainer(
                            "/opt/kafka/bin/kafka-topics.sh",
                            "--create",
                            "--topic",
                            name,
                            "--partitions",
                            "1",
                            "--bootstrap-server",
                            "localhost:9095");
            if (result.getExitCode() != 0) {
                throw new AssertionError(result.getStdout() + result.getStderr());
            }
        } catch (IOException e) {
            throw new AssertionError(e);
        } catch (InterruptedException e) {
            throw new IllegalStateException(e);
        }
    }

    static void stop() {
        DockerClientFactory.lazyClient().stopContainerCmd(KAFKA.getContainerId()).exec();
    }

    static void startAgain() {
        DockerClientFactory.lazyClient().startContainerCmd(KAFKA.getContainerId()).exec();
    }

    /** All records of the only partition of a topic by the message they belong to. */
    static Map<String, List<byte[]>> records(String topic) {
        Properties settings = new Properties();
        settings.put("bootstrap.servers", address());
        settings.put("key.deserializer", ByteArrayDeserializer.class);
        settings.put("value.deserializer", ByteArrayDeserializer.class);
        Map<String, List<byte[]>> found = new HashMap<>();
        try (KafkaConsumer<byte[], byte[]> consumer = new KafkaConsumer<>(settings)) {
            TopicPartition partition = new TopicPartition(topic, 0);
            consumer.assign(List.of(partition));
            consumer.seekToBeginning(List.of(partition));
            long end = consumer.endOffsets(List.of(partition)).get(partition);
            while (consumer.position(partition) < end) {
                for (ConsumerRecord<byte[], byte[]> record :
                        consumer.poll(Duration.ofMillis(200))) {
                    byte[] id = record.headers().lastHeader("delaymesh-message-id").value();
                    found.computeIfAbsent(new String(id), any -> new java.util.ArrayList<>())
                            .add(record.value());
                }
            }
        }
        return found;
    }
}

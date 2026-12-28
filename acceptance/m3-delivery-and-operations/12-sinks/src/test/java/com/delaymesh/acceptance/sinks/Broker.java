// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.sinks;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.testcontainers.containers.Container.ExecResult;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;

/** One Kafka broker for all tests: a port for everybody, and one that asks for a password. */
final class Broker {
    private static final class Kafka extends GenericContainer<Kafka> {
        Kafka(int open, int secure) {
            super("apache/kafka:4.4.0");
            // Clients connect to the ports that the broker tells them.
            addFixedExposedPort(open, 9092);
            addFixedExposedPort(secure, 9094);
        }
    }

    static final int OPEN = Ports.free();
    static final int SECURE = Ports.free();
    private static final Kafka KAFKA = new Kafka(OPEN, SECURE);

    static {
        String scram = "org.apache.kafka.common.security.scram.ScramLoginModule required;";
        KAFKA.withEnv(
                        Map.ofEntries(
                                Map.entry("KAFKA_NODE_ID", "1"),
                                Map.entry("KAFKA_PROCESS_ROLES", "broker,controller"),
                                Map.entry(
                                        "KAFKA_LISTENERS",
                                        "OPEN://:9092,CONTROLLER://:9093,SECURE://:9094,LOCAL://:9095"),
                                Map.entry(
                                        "KAFKA_ADVERTISED_LISTENERS",
                                        "OPEN://127.0.0.1:"
                                                + OPEN
                                                + ",SECURE://127.0.0.1:"
                                                + SECURE
                                                + ",LOCAL://localhost:9095"),
                                Map.entry(
                                        "KAFKA_LISTENER_SECURITY_PROTOCOL_MAP",
                                        "OPEN:PLAINTEXT,CONTROLLER:PLAINTEXT,SECURE:SASL_PLAINTEXT,LOCAL:PLAINTEXT"),
                                Map.entry("KAFKA_INTER_BROKER_LISTENER_NAME", "LOCAL"),
                                Map.entry("KAFKA_CONTROLLER_LISTENER_NAMES", "CONTROLLER"),
                                Map.entry("KAFKA_CONTROLLER_QUORUM_VOTERS", "1@localhost:9093"),
                                Map.entry("KAFKA_SASL_ENABLED_MECHANISMS", "SCRAM-SHA-256"),
                                Map.entry(
                                        "KAFKA_LISTENER_NAME_SECURE_SCRAM___SHA___256_SASL_JAAS_CONFIG",
                                        scram),
                                Map.entry(
                                        "KAFKA_AUTHORIZER_CLASS_NAME",
                                        "org.apache.kafka.metadata.authorizer.StandardAuthorizer"),
                                Map.entry("KAFKA_SUPER_USERS", "User:ANONYMOUS"),
                                Map.entry("KAFKA_ALLOW_EVERYONE_IF_NO_ACL_FOUND", "true"),
                                Map.entry("KAFKA_AUTO_CREATE_TOPICS_ENABLE", "false"),
                                Map.entry("KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR", "1")))
                .waitingFor(Wait.forLogMessage(".*Kafka Server started.*", 1))
                .start();
        topic("events");
    }

    private Broker() {}

    static String open() {
        return "127.0.0.1:" + OPEN;
    }

    static String secure() {
        return "127.0.0.1:" + SECURE;
    }

    static void topic(String name, String... config) {
        StringBuilder more = new StringBuilder();
        for (String entry : config) {
            more.append(" --config ").append(entry);
        }
        run("kafka-topics.sh --create --topic " + name + " --partitions 1" + more);
    }

    static void user(String name, String password) {
        run(
                "kafka-configs.sh --alter --entity-type users --entity-name "
                        + name
                        + " --add-config SCRAM-SHA-256=[password="
                        + password
                        + "]");
    }

    /** Nobody but the given user may write to the topic. */
    static void onlyFor(String topic, String user) {
        run("kafka-acls.sh --add --allow-principal User:" + user + " --topic " + topic);
    }

    private static void run(String command) {
        String line = "/opt/kafka/bin/" + command + " --bootstrap-server localhost:9095";
        try {
            ExecResult result = KAFKA.execInContainer("sh", "-c", line);
            if (result.getExitCode() != 0) {
                throw new AssertionError(line + "\n" + result.getStdout() + result.getStderr());
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        } catch (InterruptedException e) {
            throw new IllegalStateException(e);
        }
    }

    /** All records of the only partition of a topic. */
    static List<ConsumerRecord<byte[], byte[]>> records(String topic) {
        Properties settings = new Properties();
        settings.put("bootstrap.servers", open());
        settings.put("key.deserializer", ByteArrayDeserializer.class);
        settings.put("value.deserializer", ByteArrayDeserializer.class);
        List<ConsumerRecord<byte[], byte[]>> found = new java.util.ArrayList<>();
        try (KafkaConsumer<byte[], byte[]> consumer = new KafkaConsumer<>(settings)) {
            TopicPartition partition = new TopicPartition(topic, 0);
            consumer.assign(List.of(partition));
            consumer.seekToBeginning(List.of(partition));
            long end = consumer.endOffsets(List.of(partition)).get(partition);
            while (consumer.position(partition) < end) {
                consumer.poll(Duration.ofMillis(200)).forEach(found::add);
            }
        }
        return found;
    }
}

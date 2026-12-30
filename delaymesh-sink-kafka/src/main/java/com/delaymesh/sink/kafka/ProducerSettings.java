// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.sink.kafka;

import static org.apache.kafka.clients.producer.ProducerConfig.ACKS_CONFIG;
import static org.apache.kafka.clients.producer.ProducerConfig.BOOTSTRAP_RESOLVE_TIMEOUT_MS_CONFIG;
import static org.apache.kafka.clients.producer.ProducerConfig.BOOTSTRAP_SERVERS_CONFIG;
import static org.apache.kafka.clients.producer.ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG;
import static org.apache.kafka.clients.producer.ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG;
import static org.apache.kafka.clients.producer.ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG;
import static org.apache.kafka.clients.producer.ProducerConfig.LINGER_MS_CONFIG;
import static org.apache.kafka.clients.producer.ProducerConfig.MAX_BLOCK_MS_CONFIG;
import static org.apache.kafka.clients.producer.ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG;
import static org.apache.kafka.clients.producer.ProducerConfig.TRANSACTIONAL_ID_CONFIG;
import static org.apache.kafka.clients.producer.ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG;

import java.io.IOException;
import java.io.Reader;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.TreeSet;
import java.util.stream.Collectors;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.config.ConfigException;
import org.apache.kafka.common.serialization.ByteArraySerializer;

/** Reads the parameters that all producers have in common. */
final class ProducerSettings {
    static final String CLIENT_CONFIG = "DELAYMESH_SINK_KAFKA_CLIENT_CONFIG";

    private static final int REQUEST_TIMEOUT_MS = 3_000;
    private static final int DELIVERY_TIMEOUT_MS = 5_000;

    /** With these, a delivery is safe and ends in time. */
    private static final Map<String, Object> FIXED =
            Map.of(
                    ACKS_CONFIG,
                    "all",
                    ENABLE_IDEMPOTENCE_CONFIG,
                    true,
                    MAX_BLOCK_MS_CONFIG,
                    3_000,
                    REQUEST_TIMEOUT_MS_CONFIG,
                    REQUEST_TIMEOUT_MS,
                    DELIVERY_TIMEOUT_MS_CONFIG,
                    DELIVERY_TIMEOUT_MS,
                    KEY_SERIALIZER_CLASS_CONFIG,
                    ByteArraySerializer.class,
                    VALUE_SERIALIZER_CLASS_CONFIG,
                    ByteArraySerializer.class);

    /** Decided elsewhere, or not supported. */
    private static final Set<String> RESERVED =
            Set.of(
                    BOOTSTRAP_SERVERS_CONFIG,
                    BOOTSTRAP_RESOLVE_TIMEOUT_MS_CONFIG,
                    TRANSACTIONAL_ID_CONFIG);

    /** Everything that proves to a server who the client is. */
    private static final List<String> CREDENTIALS = List.of("sasl.", "ssl.keystore.");

    private ProducerSettings() {}

    /**
     * Returns the parameters of a producer without its servers.
     *
     * @param file contains additional parameters, nullable
     * @param isRestricted whether there is a list of allowed servers
     * @throws IllegalArgumentException if the file cannot be used. It names the parameters that are
     *     wrong, but not their values
     */
    static Map<String, Object> read(String file, boolean isRestricted) {
        if (file == null) {
            return FIXED;
        }
        Properties properties = load(file);
        Set<String> names = new TreeSet<>(properties.stringPropertyNames());
        refuse(
                names,
                name -> FIXED.containsKey(name) || RESERVED.contains(name),
                "contains parameters that cannot be changed");
        if (!isRestricted) {
            // Anybody could name a server of their own, and would receive the login.
            refuse(
                    names,
                    name -> CREDENTIALS.stream().anyMatch(name::startsWith),
                    "contains a login, which requires " + KafkaSink.ALLOWED_BOOTSTRAP);
        }
        Map<String, Object> settings = new HashMap<>(FIXED);
        names.forEach(name -> settings.put(name, properties.getProperty(name)));
        check(settings, names);
        return Map.copyOf(settings);
    }

    private static Properties load(String file) {
        Properties properties = new Properties();
        try (Reader reader = Files.newBufferedReader(Path.of(file))) {
            properties.load(reader);
        } catch (IOException e) {
            throw new IllegalArgumentException(
                    CLIENT_CONFIG + " is not the path of a file that can be read", e);
        }
        return properties;
    }

    private static void refuse(
            Set<String> names, java.util.function.Predicate<String> isWrong, String problem) {
        String wrong = names.stream().filter(isWrong).collect(Collectors.joining(", "));
        if (!wrong.isEmpty()) {
            throw new IllegalArgumentException(
                    "the file of " + CLIENT_CONFIG + " " + problem + ": " + wrong);
        }
    }

    /** Checks the parameters like a producer does, but without creating one. */
    private static void check(Map<String, Object> settings, Set<String> names) {
        Map<String, Object> complete = new HashMap<>(settings);
        complete.put(BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        ProducerConfig config;
        try {
            config = new ProducerConfig(complete);
        } catch (ConfigException e) {
            // Without the exception, whose message contains the value.
            String message = String.valueOf(e.getMessage());
            throw new IllegalArgumentException(
                    "the file of "
                            + CLIENT_CONFIG
                            + " contains parameters that are not valid: "
                            + names.stream()
                                    .filter(message::contains)
                                    .collect(Collectors.joining(", ")));
        }
        // The producer itself only checks this when it is created.
        refuse(
                names,
                name ->
                        name.equals(LINGER_MS_CONFIG)
                                && config.getLong(name) > DELIVERY_TIMEOUT_MS - REQUEST_TIMEOUT_MS,
                "leaves too little time for a request");
    }
}

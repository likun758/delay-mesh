// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.sink.kafka;

import static java.nio.charset.StandardCharsets.UTF_8;

import com.delaymesh.spi.DeliveryRequest;
import com.delaymesh.spi.DeliveryResult;
import com.delaymesh.spi.InvalidConfigException;
import com.delaymesh.spi.PluginContext;
import com.delaymesh.spi.Sink;
import com.delaymesh.spi.TargetNotAllowedException;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Writes messages to Kafka. */
public final class KafkaSink implements Sink<KafkaSinkConfig> {
    static final String ALLOWED_BOOTSTRAP = "DELAYMESH_SINK_KAFKA_ALLOWED_BOOTSTRAP";

    private static final Logger LOG = LoggerFactory.getLogger(KafkaSink.class);

    private static final Pattern TOPIC = Pattern.compile("(?!\\.{1,2}$)[A-Za-z0-9._-]{1,249}");
    private static final String OWN_HEADERS = "delaymesh-";
    private static final Set<String> RESERVED_HEADERS = Set.of("traceparent", "tracestate");

    private ServerPolicy policy;

    /** Null until the sink is initialized. */
    private ProducerPool producers;

    @Override
    public String type() {
        return "kafka";
    }

    @Override
    public Class<KafkaSinkConfig> configType() {
        return KafkaSinkConfig.class;
    }

    @Override
    public void init(PluginContext context) {
        Map<String, String> settings = context.config();
        BootstrapServers allowed = readAllowed(settings.get("allowed-bootstrap"));
        policy = new ServerPolicy(allowed);
        String file = settings.get("client-config");
        Map<String, Object> parameters =
                ProducerSettings.read(file == null ? null : file.strip(), allowed != null);
        producers = new ProducerPool(new ProducerFactory(parameters, policy), context.clock());
    }

    private static BootstrapServers readAllowed(String list) {
        if (list == null) {
            LOG.warn(
                    "{} is not set: messages can be sent to all servers that this node can reach",
                    ALLOWED_BOOTSTRAP);
            return null;
        }
        try {
            return BootstrapServers.parse(list);
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException(ALLOWED_BOOTSTRAP + ": " + e.getMessage(), e);
        }
    }

    @Override
    public void validate(KafkaSinkConfig config) throws InvalidConfigException {
        read(config);
    }

    /** Checks everything that needs no network. */
    private BootstrapServers read(KafkaSinkConfig config) throws InvalidConfigException {
        BootstrapServers servers = readServers(config);
        if (config.topic() == null || !TOPIC.matcher(config.topic()).matches()) {
            throw new InvalidConfigException(
                    "sink_config.topic must be 1 to 249 letters, digits, dots, underscores or"
                            + " hyphens, but not . or ..");
        }
        if (config.headers() != null) {
            for (Map.Entry<String, String> header : config.headers().entrySet()) {
                checkHeader(header.getKey(), header.getValue());
            }
        }
        policy.check(servers);
        return servers;
    }

    private static BootstrapServers readServers(KafkaSinkConfig config)
            throws InvalidConfigException {
        if (config.bootstrapServers() == null) {
            throw new InvalidConfigException("sink_config.bootstrap_servers is required");
        }
        try {
            return BootstrapServers.parse(config.bootstrapServers());
        } catch (IllegalArgumentException e) {
            throw new InvalidConfigException("sink_config.bootstrap_servers: " + e.getMessage());
        }
    }

    private static void checkHeader(String name, String value) throws InvalidConfigException {
        if (name == null || value == null) {
            throw new InvalidConfigException("sink_config.headers has a value that is missing");
        }
        String lowercase = name.toLowerCase(Locale.ROOT);
        if (RESERVED_HEADERS.contains(lowercase) || lowercase.startsWith(OWN_HEADERS)) {
            throw new InvalidConfigException(
                    "sink_config.headers has a header that only DelayMesh may set");
        }
    }

    @Override
    public String destination(KafkaSinkConfig config) {
        try {
            return readServers(config).id();
        } catch (InvalidConfigException e) {
            throw new IllegalArgumentException("the configuration was not validated", e);
        }
    }

    @Override
    public DeliveryResult deliver(DeliveryRequest request, KafkaSinkConfig config) {
        BootstrapServers servers;
        try {
            // Again, because the settings may have changed since the message was submitted.
            servers = read(config);
        } catch (TargetNotAllowedException e) {
            return KafkaResults.notAllowed(e);
        } catch (InvalidConfigException e) {
            return KafkaResults.invalid(e);
        }
        return producers.send(servers, createRecord(request, config));
    }

    static ProducerRecord<byte[], byte[]> createRecord(
            DeliveryRequest request, KafkaSinkConfig config) {
        String key = config.key() == null ? request.messageId() : config.key();
        ProducerRecord<byte[], byte[]> record =
                new ProducerRecord<>(config.topic(), key.getBytes(UTF_8), request.payload());
        if (config.headers() != null) {
            config.headers().forEach((name, value) -> addHeader(record, name, value));
        }
        addHeader(record, "delaymesh-message-id", request.messageId());
        addHeader(record, "delaymesh-attempt", Integer.toString(request.attempt()));
        if (request.traceParent() != null) {
            addHeader(record, "traceparent", request.traceParent());
        }
        return record;
    }

    private static void addHeader(
            ProducerRecord<byte[], byte[]> record, String name, String value) {
        record.headers().add(name, value.getBytes(UTF_8));
    }

    /** Also works if the sink could not be initialized. */
    @Override
    public void close() {
        if (producers != null) {
            producers.close();
        }
    }
}

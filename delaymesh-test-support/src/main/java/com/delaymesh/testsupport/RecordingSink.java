// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.testsupport;

import com.delaymesh.spi.DeliveryRequest;
import com.delaymesh.spi.DeliveryResult;
import com.delaymesh.spi.InvalidConfigException;
import com.delaymesh.spi.PluginContext;
import com.delaymesh.spi.Sink;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;

/**
 * Records the requests it receives and returns what the configuration of the message asks for.
 *
 * <p>The result depends on the attempt and the configuration only, not on earlier requests, so it
 * stays the same after a restart.
 *
 * <p>If the system property {@code delaymesh.test.sink.file} is set, each delivery also appends a
 * line of JSON to this file before it returns. This way a test can see the deliveries of another
 * process. Several threads and processes can share a file. The property {@code delaymesh.test.node}
 * tells them apart. Both are read again for each delivery.
 */
public final class RecordingSink implements Sink<RecordingSinkConfig> {
    private static final int MAX_RESPONSE_MILLIS = 30_000;
    private static final String FILE_PROPERTY = "delaymesh.test.sink.file";
    private static final String NODE_PROPERTY = "delaymesh.test.node";

    private final List<DeliveryRequest> requests = new ArrayList<>();
    private volatile Clock clock = Clock.systemUTC();

    public RecordingSink() {}

    /** Returns a copy of all requests in the order in which they arrived. */
    public List<DeliveryRequest> requests() {
        synchronized (requests) {
            return List.copyOf(requests);
        }
    }

    @Override
    public String type() {
        return "test";
    }

    @Override
    public Class<RecordingSinkConfig> configType() {
        return RecordingSinkConfig.class;
    }

    @Override
    public void init(PluginContext context) {
        clock = context.clock();
    }

    @Override
    public void validate(RecordingSinkConfig config) throws InvalidConfigException {
        if (config.destination() == null || config.destination().isBlank()) {
            throw new InvalidConfigException("destination is required");
        }
        if (orZero(config.failTimes()) < 0) {
            throw new InvalidConfigException("failTimes must not be negative");
        }
        int responseMillis = orZero(config.responseMillis());
        if (responseMillis < 0 || responseMillis > MAX_RESPONSE_MILLIS) {
            throw new InvalidConfigException(
                    "responseMillis must be between 0 and " + MAX_RESPONSE_MILLIS);
        }
    }

    @Override
    public String destination(RecordingSinkConfig config) {
        return config.destination();
    }

    /**
     * Records the request and returns the configured result.
     *
     * @throws UncheckedIOException if the delivery cannot be written to the file
     */
    @Override
    public DeliveryResult deliver(DeliveryRequest request, RecordingSinkConfig config) {
        long startedAt = clock.millis();
        synchronized (requests) {
            requests.add(request);
        }
        respondAfter(orZero(config.responseMillis()));
        DeliveryResult result = resultOf(request, config);
        String file = System.getProperty(FILE_PROPERTY);
        if (file != null) {
            append(file, toJson(request, config, startedAt, result) + "\n");
        }
        return result;
    }

    @Override
    public void close() {}

    private static DeliveryResult resultOf(DeliveryRequest request, RecordingSinkConfig config) {
        if (Boolean.TRUE.equals(config.permanentFailure())) {
            return DeliveryResult.permanent("TEST_PERMANENT", "permanent failure");
        }
        if (request.attempt() <= orZero(config.failTimes())) {
            return DeliveryResult.retryable("TEST_RETRYABLE", "retryable failure");
        }
        return DeliveryResult.success();
    }

    /**
     * Appends the line with a single write, so that lines of other threads and processes cannot get
     * into it. A {@code FileChannel} is not suitable, because it fails in an interrupted thread.
     */
    private static void append(String file, String line) {
        try (OutputStream out = new FileOutputStream(file, true)) {
            out.write(line.getBytes(StandardCharsets.UTF_8));
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private static String toJson(
            DeliveryRequest request,
            RecordingSinkConfig config,
            long startedAt,
            DeliveryResult result) {
        return "{\"message_id\":"
                + quote(request.messageId())
                + ",\"attempt\":"
                + request.attempt()
                + ",\"destination\":"
                + quote(config.destination())
                + ",\"deliver_at\":"
                + request.deliverAt()
                + ",\"started_at\":"
                + startedAt
                + ",\"node_id\":"
                + quote(System.getProperty(NODE_PROPERTY))
                + ",\"result\":"
                + quote(result.type().name().toLowerCase(Locale.ROOT))
                + "}";
    }

    /** Returns a JSON string, or {@code null} without quotes. */
    private static String quote(String value) {
        if (value == null) {
            return "null";
        }
        StringBuilder json = new StringBuilder("\"");
        for (char c : value.toCharArray()) {
            if (c == '"' || c == '\\') {
                json.append('\\').append(c);
            } else if (c < ' ' || Character.isSurrogate(c)) {
                // UTF-8 cannot encode a surrogate without its counterpart.
                json.append(String.format(Locale.ROOT, "\\u%04x", (int) c));
            } else {
                json.append(c);
            }
        }
        return json.append('"').toString();
    }

    private static void respondAfter(int millis) {
        if (millis == 0) {
            return;
        }
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            // Someone is shutting down: respond at once and let the caller see the interrupt.
            Thread.currentThread().interrupt();
        }
    }

    private static int orZero(Integer value) {
        return value == null ? 0 : value;
    }
}

// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.testsupport;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.delaymesh.spi.DeliveryRequest;
import com.delaymesh.spi.DeliveryResult;
import com.delaymesh.spi.InvalidConfigException;
import com.delaymesh.spi.Sink;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.Collections;
import java.util.List;
import java.util.ServiceLoader;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

class RecordingSinkTest {
    private static final String FILE_PROPERTY = "delaymesh.test.sink.file";
    private static final String NODE_PROPERTY = "delaymesh.test.node";

    private static final RecordingSinkConfig DEFAULTS =
            new RecordingSinkConfig("d", null, null, null);

    private final RecordingSink sink = new RecordingSink();

    @TempDir private Path directory;

    @AfterEach
    void clearProperties() {
        System.clearProperty(FILE_PROPERTY);
        System.clearProperty(NODE_PROPERTY);
    }

    private static DeliveryRequest request(int attempt) {
        return new DeliveryRequest("1-1", attempt, 1, new byte[0], null);
    }

    @Test
    void theResultDependsOnTheAttemptOnly() {
        RecordingSinkConfig failsTwice = new RecordingSinkConfig("d", 2, null, null);
        assertEquals(DeliveryResult.success(), sink.deliver(request(3), failsTwice));
        for (int attempt = 1; attempt <= 2; attempt++) {
            DeliveryResult result = sink.deliver(request(attempt), failsTwice);
            assertEquals(DeliveryResult.Type.RETRYABLE_FAILURE, result.type());
            assertEquals("TEST_RETRYABLE", result.errorCode());
        }
        assertEquals(DeliveryResult.success(), sink.deliver(request(1), DEFAULTS));
    }

    @Test
    void aPermanentFailureNeverSucceeds() {
        RecordingSinkConfig config = new RecordingSinkConfig("d", 1, true, null);
        for (int attempt = 1; attempt <= 2; attempt++) {
            DeliveryResult result = sink.deliver(request(attempt), config);
            assertEquals(DeliveryResult.Type.PERMANENT_FAILURE, result.type());
            assertEquals("TEST_PERMANENT", result.errorCode());
        }
    }

    @Test
    void returnsACopyOfTheRequests() {
        DeliveryRequest first = request(1);
        DeliveryRequest second = request(2);
        sink.deliver(first, DEFAULTS);
        List<DeliveryRequest> requests = sink.requests();
        sink.deliver(second, DEFAULTS);
        assertEquals(List.of(first), requests);
        assertEquals(List.of(first, second), sink.requests());
    }

    @Test
    void anInterruptEndsTheWait() {
        Thread.currentThread().interrupt();
        long start = System.nanoTime();
        DeliveryResult result =
                sink.deliver(request(1), new RecordingSinkConfig("d", null, null, 30_000));
        assertTrue(Thread.interrupted(), "the interrupt was swallowed");
        assertEquals(DeliveryResult.success(), result);
        assertTrue(System.nanoTime() - start < Duration.ofSeconds(10).toNanos());
    }

    @ParameterizedTest
    @CsvSource({"d, , ", "d, 0, 0", "d, 5, 30000"})
    void acceptsAValidConfiguration(String destination, Integer failTimes, Integer millis) {
        RecordingSinkConfig config = new RecordingSinkConfig(destination, failTimes, null, millis);
        assertDoesNotThrow(() -> sink.validate(config));
        assertEquals(destination, sink.destination(config));
    }

    @ParameterizedTest
    @CsvSource({
        ", , , destination",
        "' ', , , destination",
        "d, -1, , failTimes",
        "d, , -1, responseMillis",
        "d, , 30001, responseMillis",
    })
    void namesTheInvalidField(String destination, Integer failTimes, Integer millis, String field) {
        RecordingSinkConfig config = new RecordingSinkConfig(destination, failTimes, null, millis);
        InvalidConfigException e =
                assertThrows(InvalidConfigException.class, () -> sink.validate(config));
        assertTrue(e.getMessage().startsWith(field + " "), e.getMessage());
    }

    @Test
    void appendsEachDeliveryToTheFile() throws IOException {
        Path file = directory.resolve("deliveries");
        sink.init(TestStorage.context(new MutableClock(Instant.ofEpochMilli(5))));
        sink.deliver(request(1), DEFAULTS);
        System.setProperty(FILE_PROPERTY, file.toString());
        sink.deliver(request(1), new RecordingSinkConfig("d", 1, null, null));
        System.setProperty(NODE_PROPERTY, "node-1");
        sink.deliver(request(2), new RecordingSinkConfig("\"\\\n\u00e9\ud83d", null, null, null));
        sink.deliver(request(3), new RecordingSinkConfig("d", null, true, null));
        assertEquals(
                List.of(
                        "{\"message_id\":\"1-1\",\"attempt\":1,\"destination\":\"d\",\"deliver_at\":1,"
                                + "\"started_at\":5,\"node_id\":null,\"result\":\"retryable_failure\"}",
                        "{\"message_id\":\"1-1\",\"attempt\":2,"
                                + "\"destination\":\"\\\"\\\\\\u000a\u00e9\\ud83d\",\"deliver_at\":1,"
                                + "\"started_at\":5,\"node_id\":\"node-1\",\"result\":\"success\"}",
                        "{\"message_id\":\"1-1\",\"attempt\":3,\"destination\":\"d\",\"deliver_at\":1,"
                                + "\"started_at\":5,\"node_id\":\"node-1\","
                                + "\"result\":\"permanent_failure\"}"),
                Files.readAllLines(file));
    }

    @Test
    void linesOfSeveralThreadsAreNotMixed() throws IOException {
        Path file = directory.resolve("deliveries");
        sink.init(TestStorage.context(new MutableClock(Instant.EPOCH)));
        System.setProperty(FILE_PROPERTY, file.toString());
        try (ExecutorService pool = Executors.newFixedThreadPool(8)) {
            for (int i = 0; i < 1_000; i++) {
                pool.execute(() -> sink.deliver(request(1), DEFAULTS));
            }
        }
        List<String> lines = Files.readAllLines(file);
        assertEquals(Collections.nCopies(1_000, lines.getFirst()), lines);
    }

    @Test
    void anInterruptedDeliveryIsWritten() throws IOException {
        Path file = directory.resolve("deliveries");
        System.setProperty(FILE_PROPERTY, file.toString());
        Thread.currentThread().interrupt();
        sink.deliver(request(1), DEFAULTS);
        assertTrue(Thread.interrupted(), "the interrupt was swallowed");
        assertEquals(1, Files.readAllLines(file).size());
    }

    @Test
    void aDeliveryThatCannotBeWrittenIsAnError() {
        System.setProperty(FILE_PROPERTY, directory.resolve("missing/deliveries").toString());
        assertThrows(UncheckedIOException.class, () -> sink.deliver(request(1), DEFAULTS));
    }

    // A class literal has no type parameters.
    @SuppressWarnings("rawtypes")
    @Test
    void isInstalledAsAService() {
        assertTrue(
                ServiceLoader.load(Sink.class).stream()
                        .anyMatch(provider -> provider.type() == RecordingSink.class));
    }
}

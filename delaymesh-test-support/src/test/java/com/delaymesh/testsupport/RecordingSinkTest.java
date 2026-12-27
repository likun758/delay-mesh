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
import java.time.Duration;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

class RecordingSinkTest {

    private static final RecordingSinkConfig DEFAULTS =
            new RecordingSinkConfig("d", null, null, null);

    private final RecordingSink sink = new RecordingSink();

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
}

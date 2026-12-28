// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.delivery;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.delaymesh.spi.DeliveryRequest;
import com.delaymesh.spi.DeliveryResult;
import com.delaymesh.spi.MessageRef;
import com.delaymesh.spi.MessageStatus;
import com.delaymesh.spi.storage.DeliveryLease;
import com.delaymesh.spi.storage.DeliveryOutcome;
import com.delaymesh.spi.storage.MessageState;
import com.delaymesh.spi.storage.ScheduleEntry;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Function;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

/** Check 2: what follows from the result of a sink, section 4.2. */
class ResultTest {
    private static final long NOW = Fixture.NOW;
    private final Fixture f = new Fixture();

    @AfterEach
    void close() {
        f.close();
    }

    @Test
    void aSuccessIsRecorded() {
        f.create("1-1", Sinks.TYPE, "a", NOW);
        f.clock.advance(Duration.ofMillis(250));
        f.sinks.behavior =
                request -> {
                    f.clock.advance(Duration.ofMillis(40));
                    return DeliveryResult.success();
                };
        List<DeliveryOutcome> outcomes = new CopyOnWriteArrayList<>();
        f.before =
                (method, arguments) -> {
                    if (method.equals("complete")) {
                        outcomes.add((DeliveryOutcome) arguments[0]);
                    }
                };
        assertTrue(f.engine.onDue(new ScheduleEntry("1-1", NOW)));
        f.waitFor("1-1", MessageStatus.DELIVERED);
        assertEquals(NOW + 250, outcomes.getFirst().startedAt());
        assertEquals(NOW + 290, outcomes.getFirst().finishedAt());
        f.waitUntilIdle();
        MessageState state = f.state("1-1");
        assertEquals(NOW + 290, state.deliveredAt());
        assertNull(state.lastError());
        assertEquals(0, state.retryCount());
        DeliveryRequest request = f.sinks.requests.getFirst();
        assertEquals("1-1", request.messageId());
        assertEquals(1, request.attempt());
        assertEquals(NOW, request.deliverAt());
        assertArrayEquals(Fixture.PAYLOAD.getBytes(StandardCharsets.UTF_8), request.payload());
        assertEquals("00-trace", request.traceParent());
        assertEquals(Map.of(), f.wheels.get("1").entries);
        Waiting.until(5, () -> !f.metrics.finished.isEmpty());
        assertEquals(List.of("test:250"), f.metrics.started);
        assertEquals(List.of("test:delivered:40"), f.metrics.finished);
    }

    /** The delays are those of the policy of the test, from the end of the delivery. */
    @Test
    void failuresAreRetriedFiveTimes() {
        f.sinks.behavior =
                request -> {
                    f.clock.advance(Duration.ofSeconds(2));
                    return DeliveryResult.retryable("HTTP_503", "busy " + request.attempt());
                };
        f.deliver("1-1", "a");
        long at = NOW;
        for (int retry = 0; retry < 5; retry++) {
            long next = at + 2_000 + (30_000L << retry);
            int count = retry + 1;
            Waiting.until(10, () -> Map.of("1-1", next).equals(f.wheels.get("1").entries));
            MessageState state = f.state("1-1");
            assertEquals(MessageStatus.PENDING, state.status());
            assertEquals(next, state.nextAttemptAt());
            assertEquals(count, state.retryCount());
            assertEquals("HTTP_503: busy " + count, state.lastError());
            f.clock.set(Instant.ofEpochMilli(next));
            f.wheels.get("1").trigger(next, f.engine);
            at = next;
        }
        f.waitFor("1-1", MessageStatus.FAILED);
        f.waitUntilIdle();
        assertEquals(6, f.sinks.requests.size());
        assertEquals(5, f.state("1-1").retryCount());
        assertEquals("HTTP_503: busy 6", f.state("1-1").lastError());
        assertEquals(Map.of(), f.wheels.get("1").entries);
        // Only the first delivery says how punctual it is.
        assertEquals(1, f.metrics.started.size());
        Waiting.until(5, () -> f.metrics.finished.size() == 6);
        assertEquals("test:retry:2000", f.metrics.finished.getFirst());
        assertEquals("test:failed:2000", f.metrics.finished.getLast());
    }

    @Test
    void aPermanentFailureIsNotRetried() {
        f.sinks.behavior = request -> DeliveryResult.permanent("HTTP_400", null);
        f.deliver("1-1", "a");
        f.waitFor("1-1", MessageStatus.FAILED);
        assertEquals("HTTP_400", f.state("1-1").lastError());
        assertEquals(0, f.state("1-1").retryCount());
    }

    @ParameterizedTest
    @CsvSource({
        "missing, a, PENDING, SINK_NOT_INSTALLED",
        "test, invalid, FAILED, INVALID_SINK_CONFIG: url is wrong",
        "test, forbidden, FAILED, SINK_TARGET_NOT_ALLOWED: the target is forbidden",
        "test, broken, PENDING, SINK_ERROR: IllegalStateException",
    })
    void aSinkThatCannotBeUsed(String type, String config, MessageStatus status, String error) {
        f.engine.onDue(f.create("1-1", type, config, NOW));
        Waiting.until(10, () -> f.state("1-1").lastError() != null);
        assertEquals(status, f.state("1-1").status());
        assertTrue(f.state("1-1").lastError().startsWith(error), f.state("1-1").lastError());
        assertFalse(f.state("1-1").lastError().contains("Lm42"));
        Waiting.until(10, () -> f.engine.inflight() == 0);
        assertEquals(List.of(), f.sinks.requests);
    }

    @ParameterizedTest
    @ValueSource(strings = {"exception", "error", "null"})
    void aSinkThatDoesNotKeepItsContract(String kind) {
        Function<DeliveryRequest, DeliveryResult> broken =
                request -> {
                    switch (kind) {
                        case "exception" -> throw new IllegalArgumentException("secret-Lm42");
                        case "error" -> throw new NoClassDefFoundError("secret-Lm42");
                        default -> {
                            return null;
                        }
                    }
                };
        f.sinks.behavior = broken;
        f.deliver("1-1", "a");
        Waiting.until(10, () -> f.wheels.get("1").entries.containsKey("1-1"));
        MessageState state = f.state("1-1");
        assertEquals(1, state.retryCount());
        assertTrue(state.lastError().startsWith("SINK_ERROR"), state.lastError());
        assertFalse(state.lastError().contains("Lm42"), state.lastError());
        f.waitUntilIdle();
    }

    /** Another node has taken over and delivered the message again. */
    @Test
    void aResultThatIsRejectedChangesNothing() {
        f.sinks.behavior =
                request -> {
                    var attempt = f.state("1-1").attemptId();
                    var ref = MessageRef.parse("1-1");
                    assertTrue(f.storage.recover(ref, attempt, 2));
                    return DeliveryResult.retryable("HTTP_503", null);
                };
        f.deliver("1-1", "a");
        Waiting.until(10, () -> f.metrics.finished.size() == 1);
        f.waitUntilIdle();
        assertEquals("test:superseded:0", f.metrics.finished.getFirst());
        assertEquals(Map.of(), f.wheels.get("1").entries);
        assertEquals(0, f.state("1-1").retryCount());
    }

    /** The time wheel may trigger a message while the delivery still schedules it. */
    @Test
    void aRetryThatIsDueAtOnceIsNotLost() {
        List<Boolean> accepted = new CopyOnWriteArrayList<>();
        f.wheels.immediately =
                entry -> {
                    f.wheels.immediately = null;
                    f.clock.set(Instant.ofEpochMilli(entry.nextAttemptAt()));
                    accepted.add(f.engine.onDue(entry));
                    return accepted.getFirst();
                };
        f.sinks.behavior =
                request ->
                        request.attempt() == 1
                                ? DeliveryResult.retryable("HTTP_503", null)
                                : DeliveryResult.success();
        f.deliver("1-1", "a");
        Waiting.until(5, () -> !accepted.isEmpty());
        assertEquals(List.of(true), accepted);
        f.waitFor("1-1", MessageStatus.DELIVERED);
    }

    /** An interrupted delivery is not a failure. */
    @Test
    void aRecoveredMessageIsStillRetriedFiveTimes() {
        ScheduleEntry entry = f.create("1-1", "a");
        DeliveryLease lease = new DeliveryLease("other", NOW + 60_000);
        f.storage.claim(MessageRef.parse("1-1"), lease, 1).orElseThrow();
        f.clock.advance(Duration.ofSeconds(60));
        assertTrue(f.storage.recover(MessageRef.parse("1-1"), "other", 1));
        f.sinks.behavior = request -> DeliveryResult.retryable("HTTP_503", null);
        f.engine.onDue(entry);
        for (int retry = 1; retry <= 5; retry++) {
            int count = retry;
            Waiting.until(10, () -> f.state("1-1").retryCount() == count);
            Waiting.until(10, () -> f.wheels.get("1").entries.containsKey("1-1"));
            f.clock.advance(Duration.ofHours(1));
            f.wheels.get("1").trigger(f.clock.millis(), f.engine);
        }
        f.waitFor("1-1", MessageStatus.FAILED);
        assertEquals(6, f.sinks.requests.size());
    }
}

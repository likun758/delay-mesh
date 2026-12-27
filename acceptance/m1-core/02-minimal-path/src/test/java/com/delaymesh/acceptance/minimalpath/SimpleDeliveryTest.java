// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.minimalpath;

import static com.delaymesh.acceptance.minimalpath.Fixture.WHEEL;
import static com.delaymesh.acceptance.minimalpath.Fixture.leadership;
import static com.delaymesh.acceptance.minimalpath.Fixture.ref;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.delaymesh.common.PreparedSink;
import com.delaymesh.common.SinkRegistry;
import com.delaymesh.common.SwitchReason;
import com.delaymesh.common.TimeWheel;
import com.delaymesh.common.TimeWheelRegistry;
import com.delaymesh.common.UnsupportedSinkException;
import com.delaymesh.spi.DeliveryRequest;
import com.delaymesh.spi.DeliveryResult;
import com.delaymesh.spi.InvalidConfigException;
import com.delaymesh.spi.MessageStatus;
import com.delaymesh.spi.TargetNotAllowedException;
import com.delaymesh.spi.storage.DeliveryLease;
import com.delaymesh.spi.storage.MessageState;
import com.delaymesh.spi.storage.ScheduleEntry;
import com.delaymesh.spi.storage.StoragePlugin;
import com.delaymesh.spi.storage.StorageUnavailableException;
import com.delaymesh.testsupport.InMemoryStoragePlugin;
import com.delaymesh.testsupport.SimpleDelivery;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Optional;
import java.util.function.Function;
import org.junit.jupiter.api.Test;

/** The rules for {@code SimpleDelivery} in section 4 of the spec. */
class SimpleDeliveryTest {
    private static final long EPOCH = 3;

    private final List<String> events = new ArrayList<>();
    private final List<DeliveryRequest> requests = new ArrayList<>();
    private final List<ScheduleEntry> added = new ArrayList<>();
    private final InMemoryStoragePlugin memory = new InMemoryStoragePlugin();
    private final Fixture fixture = new Fixture(observed(memory));
    private Function<DeliveryRequest, DeliveryResult> sink = request -> DeliveryResult.success();
    private boolean leader = true;
    private DeliveryLease lease;

    private final SimpleDelivery stage =
            new SimpleDelivery(fixture.storage, sinks(), registry(), fixture.clock);

    SimpleDeliveryTest() {
        fixture.storage.takeOver(WHEEL, EPOCH);
        stage.listener().onAcquired(leadership(EPOCH), SwitchReason.FAILOVER);
    }

    private StoragePlugin observed(StoragePlugin real) {
        return Storages.intercept(
                real,
                (method, arguments, call) -> {
                    if (method.equals("claim")) {
                        lease = (DeliveryLease) arguments[1];
                        assertEquals(EPOCH, arguments[2], "the epoch of the claim");
                    }
                    Object result = call.proceed();
                    if (method.equals("complete")) {
                        events.add("complete " + result);
                    }
                    return result;
                });
    }

    private SinkRegistry sinks() {
        return (type, config) -> {
            switch (type) {
                case "invalid" -> throw new InvalidConfigException("url is required");
                case "forbidden" -> throw new TargetNotAllowedException("not allowed");
                case "unknown" -> throw new UnsupportedSinkException(type);
                default -> {}
            }
            return new PreparedSink() {
                @Override
                public String destination() {
                    return "downstream";
                }

                @Override
                public DeliveryResult deliver(DeliveryRequest request) {
                    requests.add(request);
                    return sink.apply(request);
                }
            };
        };
    }

    private TimeWheelRegistry registry() {
        TimeWheel wheel =
                new TimeWheel() {
                    @Override
                    public String id() {
                        return WHEEL;
                    }

                    @Override
                    public long epoch() {
                        return EPOCH;
                    }

                    @Override
                    public boolean hasCapacity() {
                        return true;
                    }

                    @Override
                    public boolean add(ScheduleEntry entry) {
                        events.add("add");
                        return added.add(entry);
                    }

                    @Override
                    public void remove(String messageId) {}

                    @Override
                    public void start() {}

                    @Override
                    public void stop() {}
                };
        return new TimeWheelRegistry() {
            @Override
            public Optional<TimeWheel> find(String twId) {
                return leader && twId.equals(WHEEL) ? Optional.of(wheel) : Optional.empty();
            }

            @Override
            public Collection<TimeWheel> all() {
                return leader ? List.of(wheel) : List.of();
            }

            @Override
            public void fence(String twId, long epoch) {
                events.add("fence " + twId + " " + epoch);
            }
        };
    }

    /** Creates a message that is due now, and delivers it. */
    private MessageState deliver(String sinkType) {
        ScheduleEntry entry = fixture.create(1, Duration.ZERO, EPOCH, sinkType, "{}");
        assertTrue(stage.handler().onDue(entry));
        stage.runUntilIdle();
        return fixture.state(1);
    }

    @Test
    void deliversOnlyWhenItRuns() {
        ScheduleEntry entry = fixture.create(1, Duration.ZERO, EPOCH);
        assertTrue(stage.handler().onDue(entry));
        assertFalse(stage.handler().onDue(entry), "the message is already waiting");
        assertEquals(List.of(), requests);
        stage.runUntilIdle();
        assertEquals(1, requests.size());
        DeliveryRequest request = requests.getFirst();
        assertEquals(entry.messageId(), request.messageId());
        assertEquals(1, request.attempt());
        assertEquals(entry.nextAttemptAt(), request.deliverAt());
        assertEquals("payload", new String(request.payload(), StandardCharsets.UTF_8));
        assertEquals(MessageStatus.DELIVERED, fixture.state(1).status());
        assertEquals(List.of("complete true"), events);
        assertTrue(stage.handler().onDue(entry), "the message is no longer waiting");
        stage.runUntilIdle();
        assertEquals(1, requests.size());
    }

    @Test
    void claimsForOneMinute() {
        sink =
                request -> {
                    assertEquals(MessageStatus.DELIVERING, fixture.state(1).status());
                    return DeliveryResult.success();
                };
        assertEquals(MessageStatus.DELIVERED, deliver("test").status());
        assertEquals(fixture.clock.millis() + 60_000, lease.leaseUntil());
    }

    @Test
    void retriesAfterThirtySecondsAndGivesUpAfterFiveRetries() {
        sink = request -> DeliveryResult.retryable("DOWN", "try again");
        MessageState state = deliver("test");
        for (int retry = 1; retry <= 5; retry++) {
            assertEquals(MessageStatus.PENDING, state.status());
            assertEquals(retry, state.retryCount());
            assertEquals(fixture.clock.millis() + 30_000, state.nextAttemptAt());
            assertEquals(retry, added.size());
            assertEquals(state.nextAttemptAt(), added.getLast().nextAttemptAt());
            fixture.clock.advance(Duration.ofSeconds(30));
            stage.handler().onDue(added.getLast());
            stage.runUntilIdle();
            state = fixture.state(1);
        }
        assertEquals(MessageStatus.FAILED, state.status());
        assertEquals(5, state.retryCount());
        assertEquals("DOWN: try again", state.lastError());
        assertEquals(List.of(1, 2, 3, 4, 5, 6), requests.stream().map(r -> r.attempt()).toList());
        assertEquals(5, added.size());
    }

    @Test
    void schedulesARetryAfterItIsStored() {
        sink = request -> DeliveryResult.retryable("DOWN", null);
        deliver("test");
        assertEquals(List.of("complete true", "add"), events);
    }

    @Test
    void ignoresAResultThatWasNotRecorded() {
        // Another node recovers the message while it is being delivered.
        sink =
                request -> {
                    assertTrue(fixture.storage.recover(ref(1), lease.attemptId(), EPOCH + 1));
                    return DeliveryResult.retryable("DOWN", null);
                };
        MessageState state = deliver("test");
        assertEquals(List.of("complete false"), events);
        assertEquals(0, state.retryCount());
        assertNull(state.lastError());
    }

    @Test
    void classifiesFailuresLikeIteration09() {
        assertFailure("invalid", MessageStatus.FAILED, "INVALID_SINK_CONFIG");
        assertFailure("forbidden", MessageStatus.FAILED, "SINK_TARGET_NOT_ALLOWED");
        assertFailure("unknown", MessageStatus.PENDING, "SINK_NOT_INSTALLED");
        sink = request -> DeliveryResult.permanent("GONE", null);
        assertFailure("test", MessageStatus.FAILED, "GONE");
        sink =
                request -> {
                    throw new IllegalStateException("bug");
                };
        assertFailure("test", MessageStatus.PENDING, "SINK_ERROR");
    }

    private long nextSnowflake = 100;

    private void assertFailure(String sinkType, MessageStatus status, String errorCode) {
        long snowflake = nextSnowflake++;
        stage.handler().onDue(fixture.create(snowflake, Duration.ZERO, EPOCH, sinkType, "{}"));
        stage.runUntilIdle();
        MessageState state = fixture.state(snowflake);
        assertEquals(status, state.status(), errorCode);
        assertTrue(state.lastError().startsWith(errorCode), state.lastError());
    }

    @Test
    void onLostClearsTheQueue() {
        stage.handler().onDue(fixture.create(1, Duration.ZERO, EPOCH));
        stage.listener().onLost(WHEEL, EPOCH);
        stage.runUntilIdle();
        assertEquals(MessageStatus.PENDING, fixture.state(1).status());
        assertEquals(List.of(), requests);
    }

    /** Iteration 06 triggers messages in threads of its own. */
    @Test
    void acceptsMessagesFromManyThreads() throws InterruptedException {
        int messages = 4_000;
        List<ScheduleEntry> entries = new ArrayList<>();
        for (int i = 1; i <= messages; i++) {
            entries.add(fixture.create(i, Duration.ZERO, EPOCH));
        }
        Concurrently.run(
                entries, entry -> assertTrue(stage.handler().onDue(entry)), stage::runUntilIdle);
        assertEquals(messages, requests.size());
        assertEquals(
                messages, requests.stream().map(DeliveryRequest::messageId).distinct().count());
    }

    @Test
    void doesNothingWithoutATimeWheel() {
        leader = false;
        assertEquals(MessageStatus.PENDING, deliver("test").status());
        assertEquals(List.of(), requests);
    }

    @Test
    void fencesATimeWheelWhoseEpochIsOver() {
        ScheduleEntry entry = fixture.create(1, Duration.ZERO, EPOCH);
        fixture.storage.takeOver(WHEEL, EPOCH + 1);
        stage.handler().onDue(entry);
        stage.runUntilIdle();
        assertEquals(List.of("fence " + WHEEL + " " + EPOCH), events);
        assertEquals(List.of(), requests);
    }

    @Test
    void doesNotHideAFailureOfTheStorage() {
        ScheduleEntry entry = fixture.create(1, Duration.ZERO, EPOCH);
        memory.failNext(
                InMemoryStoragePlugin.Operation.CLAIM, InMemoryStoragePlugin.Fault.UNAVAILABLE, 1);
        stage.handler().onDue(entry);
        assertThrows(StorageUnavailableException.class, stage::runUntilIdle);
    }
}

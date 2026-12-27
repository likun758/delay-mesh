// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.testsupport;

import static com.delaymesh.testsupport.TestStorage.OTHER_WHEEL;
import static com.delaymesh.testsupport.TestStorage.WHEEL;
import static com.delaymesh.testsupport.TestStorage.create;
import static com.delaymesh.testsupport.TestStorage.leadership;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.delaymesh.common.DueMessageHandler;
import com.delaymesh.common.PreparedSink;
import com.delaymesh.common.SinkRegistry;
import com.delaymesh.common.SwitchReason;
import com.delaymesh.common.TimeWheel;
import com.delaymesh.common.TimeWheelRegistry;
import com.delaymesh.common.UnsupportedSinkException;
import com.delaymesh.spi.DeliveryRequest;
import com.delaymesh.spi.DeliveryResult;
import com.delaymesh.spi.InvalidConfigException;
import com.delaymesh.spi.MessageRef;
import com.delaymesh.spi.MessageStatus;
import com.delaymesh.spi.TargetNotAllowedException;
import com.delaymesh.spi.storage.MessageState;
import com.delaymesh.spi.storage.ScheduleEntry;
import com.delaymesh.spi.storage.StorageUnavailableException;
import com.delaymesh.testsupport.InMemoryStoragePlugin.Fault;
import com.delaymesh.testsupport.InMemoryStoragePlugin.Operation;
import java.lang.reflect.Proxy;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.stream.Stream;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

class SimpleDeliveryTest {
    private static final SinkRegistry SUCCEEDS = sink(request -> DeliveryResult.success());

    private final MutableClock clock = new MutableClock(Instant.parse("2026-01-10T10:20:00Z"));
    private final InMemoryStoragePlugin storage = TestStorage.open(clock);
    private final RecordingDueMessageHandler due = new RecordingDueMessageHandler();
    private final SimpleTimeWheels timeWheels = new SimpleTimeWheels(storage, due, clock);

    private static SinkRegistry sink(Function<DeliveryRequest, DeliveryResult> deliver) {
        return (sinkType, sinkConfig) ->
                new PreparedSink() {
                    @Override
                    public String destination() {
                        return "d";
                    }

                    @Override
                    public DeliveryResult deliver(DeliveryRequest request) {
                        return deliver.apply(request);
                    }
                };
    }

    private SimpleDelivery delivery(SinkRegistry sinks) {
        SimpleDelivery delivery = new SimpleDelivery(storage, sinks, timeWheels.registry(), clock);
        delivery.listener().onAcquired(leadership(WHEEL, 1), SwitchReason.FAILOVER);
        return delivery;
    }

    @BeforeEach
    void acquireTimeWheel() {
        timeWheels.listener().onAcquired(leadership(WHEEL, 1), SwitchReason.FAILOVER);
    }

    private ScheduleEntry createDue() {
        return create(storage, 1, clock.millis(), 1);
    }

    private MessageState state(ScheduleEntry entry) {
        return storage.findState(MessageRef.parse(entry.messageId())).orElseThrow();
    }

    static Stream<Arguments> failures() {
        return Stream.of(
                Arguments.of(
                        sink(request -> {
                            throw new IllegalStateException("secret");
                        }),
                        MessageStatus.PENDING,
                        "SINK_ERROR: java.lang.IllegalStateException"),
                Arguments.of(
                        rejecting(new UnsupportedSinkException("test")),
                        MessageStatus.PENDING,
                        "SINK_NOT_INSTALLED: unsupported sink_type: test"),
                Arguments.of(
                        rejecting(new InvalidConfigException("url is required")),
                        MessageStatus.FAILED,
                        "INVALID_SINK_CONFIG: url is required"),
                Arguments.of(
                        rejecting(new TargetNotAllowedException("private address")),
                        MessageStatus.FAILED,
                        "SINK_TARGET_NOT_ALLOWED: private address"));
    }

    private static SinkRegistry rejecting(InvalidConfigException e) {
        return (sinkType, sinkConfig) -> {
            throw e;
        };
    }

    private static SinkRegistry rejecting(RuntimeException e) {
        return (sinkType, sinkConfig) -> {
            throw e;
        };
    }

    @ParameterizedTest
    @MethodSource("failures")
    void classifiesFailures(SinkRegistry sinks, MessageStatus status, String lastError) {
        ScheduleEntry entry = createDue();
        SimpleDelivery delivery = delivery(sinks);
        delivery.handler().onDue(entry);
        delivery.runUntilIdle();
        assertEquals(status, state(entry).status());
        assertEquals(lastError, state(entry).lastError());
    }

    @Test
    void aRetryIsDueAfter30Seconds() {
        ScheduleEntry entry = createDue();
        SimpleDelivery delivery = delivery(sink(request -> DeliveryResult.retryable("E", null)));
        delivery.handler().onDue(entry);
        delivery.runUntilIdle();
        long retryAt = entry.nextAttemptAt() + 30_000;
        assertEquals(retryAt, state(entry).nextAttemptAt());

        clock.advance(Duration.ofSeconds(30));
        timeWheels.runUntilIdle();
        assertEquals(new ScheduleEntry(entry.messageId(), retryAt), due.entries().getLast());
    }

    @Test
    void aResultThatIsNotRecordedIsIgnored() {
        ScheduleEntry entry = createDue();
        MessageRef ref = MessageRef.parse(entry.messageId());
        SimpleDelivery delivery =
                delivery(
                        sink(request -> {
                            // The lease expires and somebody recovers the message.
                            String attemptId = state(entry).attemptId();
                            clock.advance(Duration.ofSeconds(60));
                            assertTrue(storage.recover(ref, attemptId, 1));
                            return DeliveryResult.retryable("E", null);
                        }));
        delivery.handler().onDue(entry);
        delivery.runUntilIdle();
        assertEquals(0, state(entry).retryCount());
        clock.advance(Duration.ofSeconds(30));
        timeWheels.runUntilIdle();
        assertTrue(due.entries().isEmpty(), "the retry was added to the time wheel");
    }

    @Test
    void acceptsAMessageOnceWhileItIsWaiting() {
        ScheduleEntry entry = createDue();
        SimpleDelivery delivery = delivery(SUCCEEDS);
        assertTrue(delivery.handler().onDue(entry));
        assertFalse(delivery.handler().onDue(entry));
        delivery.runUntilIdle();
        assertEquals(MessageStatus.DELIVERED, state(entry).status());
        assertTrue(delivery.handler().onDue(entry));

        delivery.close();
        assertFalse(delivery.handler().onDue(create(storage, 2, clock.millis(), 1)));
    }

    @Test
    void rejectsAMessageWhileItIsBeingDelivered() {
        ScheduleEntry entry = createDue();
        AtomicReference<DueMessageHandler> handler = new AtomicReference<>();
        List<Boolean> accepted = new ArrayList<>();
        SimpleDelivery delivery =
                delivery(
                        sink(request -> {
                            accepted.add(handler.get().onDue(entry));
                            return DeliveryResult.retryable("E", null);
                        }));
        handler.set(delivery.handler());
        delivery.handler().onDue(entry);
        delivery.runUntilIdle();
        assertEquals(List.of(false), accepted);
        assertEquals(1, state(entry).attempt());
        assertTrue(delivery.handler().onDue(entry), "the message was not released");
    }

    @Test
    void aRetryCanBeTriggeredAsSoonAsItIsInTheTimeWheel() {
        ScheduleEntry entry = createDue();
        AtomicReference<DueMessageHandler> handler = new AtomicReference<>();
        List<Boolean> accepted = new ArrayList<>();
        TimeWheel triggersAtOnce =
                (TimeWheel)
                        Proxy.newProxyInstance(
                                TimeWheel.class.getClassLoader(),
                                new Class<?>[] {TimeWheel.class},
                                (proxy, method, args) ->
                                        switch (method.getName()) {
                                            case "epoch" -> 1L;
                                            case "add" ->
                                                    accepted.add(
                                                            handler.get()
                                                                    .onDue(
                                                                            (ScheduleEntry)
                                                                                    args[0]));
                                            default ->
                                                    throw new UnsupportedOperationException(
                                                            method.getName());
                                        });
        SimpleDelivery delivery =
                new SimpleDelivery(
                        storage,
                        sink(request ->
                                request.attempt() == 1
                                        ? DeliveryResult.retryable("E", null)
                                        : DeliveryResult.success()),
                        registryOf(triggersAtOnce),
                        clock);
        handler.set(delivery.handler());
        delivery.handler().onDue(entry);
        delivery.runUntilIdle();
        assertEquals(List.of(true), accepted);
        assertEquals(MessageStatus.DELIVERED, state(entry).status());
    }

    private static TimeWheelRegistry registryOf(TimeWheel wheel) {
        return new TimeWheelRegistry() {
            @Override
            public Optional<TimeWheel> find(String twId) {
                return Optional.of(wheel);
            }

            @Override
            public Collection<TimeWheel> all() {
                return List.of(wheel);
            }

            @Override
            public void fence(String twId, long epoch) {
                throw new UnsupportedOperationException();
            }
        };
    }

    @Test
    void aDeliveryContinuesWhileTheLeaderChanges() {
        ScheduleEntry entry = createDue();
        AtomicReference<SimpleDelivery> stage = new AtomicReference<>();
        List<Boolean> accepted = new ArrayList<>();
        SimpleDelivery delivery =
                delivery(
                        sink(request -> {
                            timeWheels.listener().onLost(WHEEL, 1);
                            stage.get().listener().onLost(WHEEL, 1);
                            timeWheels
                                    .listener()
                                    .onAcquired(leadership(WHEEL, 2), SwitchReason.PLANNED);
                            stage.get()
                                    .listener()
                                    .onAcquired(leadership(WHEEL, 2), SwitchReason.PLANNED);
                            accepted.add(stage.get().handler().onDue(entry));
                            return DeliveryResult.retryable("E", null);
                        }));
        stage.set(delivery);
        delivery.handler().onDue(entry);
        delivery.runUntilIdle();
        assertEquals(List.of(false), accepted);
        assertEquals(1, state(entry).retryCount());

        clock.advance(Duration.ofSeconds(30));
        timeWheels.runUntilIdle();
        assertEquals(1, due.entries().size(), "the new time wheel does not have the retry");
    }

    @Test
    void aStaleEpochStopsTheTimeWheel() {
        ScheduleEntry entry = createDue();
        SimpleDelivery delivery = delivery(SUCCEEDS);
        storage.takeOver(WHEEL, 2);
        delivery.handler().onDue(entry);
        delivery.runUntilIdle();
        assertEquals(Optional.empty(), timeWheels.registry().find(WHEEL));
        assertEquals(MessageStatus.PENDING, state(entry).status());
    }

    @Test
    void otherStorageFailuresAreThrown() {
        SimpleDelivery delivery = delivery(SUCCEEDS);
        for (Operation operation : new Operation[] {Operation.CLAIM, Operation.COMPLETE}) {
            storage.failNext(operation, Fault.UNAVAILABLE, 1);
            ScheduleEntry entry = create(storage, operation.ordinal() + 1, clock.millis(), 1);
            delivery.handler().onDue(entry);
            assertThrows(StorageUnavailableException.class, delivery::runUntilIdle);
            assertTrue(delivery.handler().onDue(entry), "the message was not released");
            delivery.runUntilIdle();
        }
    }

    @Test
    void withoutATimeWheelNothingIsDelivered() {
        ScheduleEntry entry = createDue();
        SimpleDelivery delivery = delivery(SUCCEEDS);
        delivery.handler().onDue(entry);
        timeWheels.listener().onLost(WHEEL, 1);
        delivery.runUntilIdle();
        assertEquals(MessageStatus.PENDING, state(entry).status());
    }

    @Test
    void aLostTimeWheelLeavesTheQueue() {
        ScheduleEntry entry = createDue();
        SimpleDelivery delivery = delivery(SUCCEEDS);
        delivery.listener().onAcquired(leadership(WHEEL, 2), SwitchReason.PLANNED);
        delivery.handler().onDue(entry);
        delivery.listener().onLost(OTHER_WHEEL, 2);
        delivery.listener().onLost(WHEEL, 1);
        assertFalse(delivery.handler().onDue(entry), "the message has left the queue");

        delivery.listener().onLost(WHEEL, 2);
        delivery.runUntilIdle();
        assertEquals(MessageStatus.PENDING, state(entry).status());
    }
}

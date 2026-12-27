// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.testsupport;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.delaymesh.common.DueMessageHandler;
import com.delaymesh.common.Leadership;
import com.delaymesh.common.NodeEndpoint;
import com.delaymesh.common.PreparedSink;
import com.delaymesh.common.SinkRegistry;
import com.delaymesh.common.SwitchReason;
import com.delaymesh.common.TimeWheel;
import com.delaymesh.common.TimeWheelLifecycle;
import com.delaymesh.common.TimeWheelRegistry;
import com.delaymesh.common.UnsupportedSinkException;
import com.delaymesh.spi.DeliveryRequest;
import com.delaymesh.spi.DeliveryResult;
import com.delaymesh.spi.InvalidConfigException;
import com.delaymesh.spi.MessageRef;
import com.delaymesh.spi.MessageStatus;
import com.delaymesh.spi.PluginContext;
import com.delaymesh.spi.storage.CancelResult;
import com.delaymesh.spi.storage.CreateCommand;
import com.delaymesh.spi.storage.CreateResult;
import com.delaymesh.spi.storage.MessageState;
import com.delaymesh.spi.storage.ScheduleEntry;
import com.delaymesh.spi.storage.StoragePlugin;
import com.delaymesh.spi.storage.TimeRange;
import com.delaymesh.spi.storage.TimeWheelMeta;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * The path of a message from its submission until the result of its delivery is stored.
 *
 * <p>A module checks that its implementation fits into this path by extending this class and
 * replacing one of the three stages. The others are in memory. The tests only use the contracts
 * between the modules, and assume neither when a message is retried nor in which thread anything
 * happens.
 */
public abstract class MinimalPathContract {
    private static final String WHEEL = "1";
    private static final TimeWheelMeta WHEEL_META = new TimeWheelMeta(WHEEL, "tw1-0");
    private static final NodeEndpoint NODE = new NodeEndpoint("node-1", "localhost", 1);
    private static final MessageRef REF = MessageRef.of(WHEEL, 1);
    private static final byte[] PAYLOAD = "payload".getBytes(StandardCharsets.UTF_8);

    private static final Duration DELAY = Duration.ofMinutes(1);
    private static final Duration ONE_MILLI = Duration.ofMillis(1);

    /** Long enough for all retries. */
    private static final Duration RETRY_TIME = Duration.ofHours(3);

    private static final String SUCCEEDS = "{\"destination\":\"d\"}";
    private static final String FAILS_TWICE = "{\"destination\":\"d\",\"failTimes\":2}";
    private static final String ALWAYS_FAILS = "{\"destination\":\"d\",\"failTimes\":1000}";
    private static final String FAILS_PERMANENTLY =
            "{\"destination\":\"d\",\"permanentFailure\":true}";

    private static final Map<String, RecordingSinkConfig> SINK_CONFIGS =
            Map.of(
                    SUCCEEDS, new RecordingSinkConfig("d", null, null, null),
                    FAILS_TWICE, new RecordingSinkConfig("d", 2, null, null),
                    ALWAYS_FAILS, new RecordingSinkConfig("d", 1000, null, null),
                    FAILS_PERMANENTLY, new RecordingSinkConfig("d", null, true, null));

    // Subclasses are told not to use their fields in initialTime().
    @SuppressWarnings("this-escape")
    protected final MutableClock clock = new MutableClock(initialTime());

    protected final RecordingSink sink = new RecordingSink();

    private final SinkRegistry sinks = new TestSinkRegistry();
    private StoragePlugin storage;
    private TimeWheelStage timeWheels;
    private DeliveryStage delivery;

    /**
     * Returns when a test starts. With a storage that expires data in real time, this must be close
     * to the current time. Called by the constructor, so it must not use fields of a subclass.
     */
    protected Instant initialTime() {
        return Instant.now();
    }

    /**
     * Creates a plugin that has not been initialized. Called once per test, which also initializes
     * and closes it.
     */
    protected StoragePlugin createStorage() {
        return new InMemoryStoragePlugin();
    }

    /** Returns further settings that the storage needs, such as the address of Redis. */
    protected Map<String, String> config() {
        return Map.of();
    }

    /** Creates the time wheels. Called once per test, which also closes them. */
    protected TimeWheelStage createTimeWheels(
            StoragePlugin storage, DueMessageHandler handler, Clock clock) {
        return new SimpleTimeWheels(storage, handler, clock);
    }

    /** Creates the delivery. Called once per test, which also closes it. */
    protected DeliveryStage createDelivery(
            StoragePlugin storage, SinkRegistry sinks, TimeWheelRegistry timeWheels, Clock clock) {
        return new SimpleDelivery(storage, sinks, timeWheels, clock);
    }

    /**
     * Moves the clock forward and runs both stages, at the start, at the end and whenever a message
     * is due in between. A zero duration only runs them.
     */
    protected final void advance(Duration duration) {
        Instant end = clock.instant().plus(duration);
        runStages();
        while (clock.instant().isBefore(end)) {
            clock.set(nextStop(end));
            runStages();
        }
    }

    private void runStages() {
        timeWheels.runUntilIdle();
        delivery.runUntilIdle();
    }

    /**
     * Returns when the next message is due, but at most {@code end}. Messages that are due already
     * do not count: if a stage leaves them behind, the test has to end and report it.
     */
    private Instant nextStop(Instant end) {
        long none = Long.MAX_VALUE;
        AtomicLong earliest = new AtomicLong(none);
        storage.scanPending(
                WHEEL,
                new TimeRange(clock.millis() + 1, end.toEpochMilli() + 1),
                entry -> earliest.accumulateAndGet(entry.nextAttemptAt(), Math::min));
        return earliest.get() == none ? end : Instant.ofEpochMilli(earliest.get());
    }

    /** Opens all stages with one time wheel, whose Leader is this node in epoch 1. */
    @BeforeEach
    void openStages() {
        PluginContext context =
                new Context("minimal-path-" + UUID.randomUUID(), Map.copyOf(config()), clock);
        storage = createStorage();
        storage.init(context);
        sink.init(context);
        storage.saveTimeWheel(WHEEL_META, 2);
        // The time wheels and the delivery need each other, so one of them gets the other later.
        AtomicReference<DueMessageHandler> handler = new AtomicReference<>();
        timeWheels = createTimeWheels(storage, entry -> handler.get().onDue(entry), clock);
        delivery = createDelivery(storage, sinks, timeWheels.registry(), clock);
        handler.set(delivery.handler());
        acquire(1);
    }

    /** Closes the delivery first and the storage last, even if one of them fails. */
    @AfterEach
    void closeStages() {
        StoragePlugin openStorage = storage;
        TimeWheelStage openTimeWheels = timeWheels;
        DeliveryStage openDelivery = delivery;
        // Resources are closed in reverse order. Those that were never opened are null and skipped.
        try (openStorage;
                openTimeWheels;
                openDelivery) {}
    }

    private record Context(String clusterName, Map<String, String> config, Clock clock)
            implements PluginContext {

        /** Leaves out the settings, which may contain a password. */
        @Override
        public String toString() {
            return "Context[" + clusterName + "]";
        }
    }

    @Test
    void aMessageIsDeliveredWhenItIsDue() {
        long deliverAt = submitDueAfter(DELAY, SUCCEEDS);
        advance(DELAY.minus(ONE_MILLI));
        assertNotDelivered(MessageStatus.PENDING);

        advance(ONE_MILLI);
        assertAttempts(1);
        DeliveryRequest request = sink.requests().getFirst();
        assertEquals(REF.messageId(), request.messageId());
        assertEquals(deliverAt, request.deliverAt());
        assertArrayEquals(PAYLOAD, request.payload());
        MessageState state = state();
        assertEquals(MessageStatus.DELIVERED, state.status());
        assertEquals(deliverAt, state.deliveredAt());
        assertEquals(0, state.retryCount());
        assertNull(state.lastError());

        advance(RETRY_TIME);
        assertAttempts(1);
    }

    @Test
    void aCancelledMessageIsNotDelivered() {
        submitDueAfter(DELAY, SUCCEEDS);
        advance(DELAY.minus(ONE_MILLI));
        // It stays in the time wheel: only the storage decides whether it may be delivered.
        CancelResult result = storage.cancel(REF, timeWheel().epoch());
        assertEquals(CancelResult.Type.CANCELLED, result.type());

        advance(RETRY_TIME);
        assertNotDelivered(MessageStatus.CANCELLED);
    }

    @Test
    void aFailedDeliveryIsRetriedUntilItSucceeds() {
        long deliverAt = submitDueAfter(DELAY, FAILS_TWICE);
        advance(DELAY);
        assertAttempts(1);
        MessageState waiting = state();
        assertEquals(MessageStatus.PENDING, waiting.status());
        assertEquals(1, waiting.retryCount());
        assertTrue(waiting.nextAttemptAt() > deliverAt, "the retry is due immediately");

        advance(RETRY_TIME);
        assertAttempts(1, 2, 3);
        MessageState state = state();
        assertEquals(MessageStatus.DELIVERED, state.status());
        assertEquals(2, state.retryCount());
        assertEquals(state.nextAttemptAt(), state.deliveredAt());
    }

    @Test
    void aPermanentFailureIsNotRetried() {
        submitDueAfter(DELAY, FAILS_PERMANENTLY);
        advance(DELAY.plus(RETRY_TIME));
        assertAttempts(1);
        assertFailed(0);
    }

    @Test
    void aMessageFailsAfterTheLastRetry() {
        submitDueAfter(DELAY, ALWAYS_FAILS);
        advance(DELAY.plus(RETRY_TIME));
        assertAttempts(1, 2, 3, 4, 5, 6);
        assertFailed(5);
    }

    @Test
    void aMessageBeyondTheHorizonIsLoadedLater() {
        Duration delay = Duration.ofHours(3);
        ScheduleEntry entry = create(delay, SUCCEEDS);
        assertFalse(timeWheel().add(entry), "the message is beyond the horizon");
        advance(delay.minus(ONE_MILLI));
        assertNotDelivered(MessageStatus.PENDING);

        advance(ONE_MILLI);
        assertAttempts(1);
        assertEquals(MessageStatus.DELIVERED, state().status());
    }

    @Test
    void aMessageThatIsTriggeredAgainIsDeliveredOnce() {
        ScheduleEntry entry = new ScheduleEntry(REF.messageId(), submitDueAfter(DELAY, SUCCEEDS));
        clock.advance(DELAY);
        delivery.handler().onDue(entry);
        delivery.handler().onDue(entry);
        advance(Duration.ZERO);
        assertAttempts(1);
        assertEquals(MessageStatus.DELIVERED, state().status());

        delivery.handler().onDue(entry);
        advance(DELAY);
        assertAttempts(1);
        assertEquals(MessageStatus.DELIVERED, state().status());
    }

    @Test
    void aMessageThatIsDueWithoutALeaderIsDeliveredAfterTheTakeover() {
        submitDueAfter(DELAY, SUCCEEDS);
        timeWheels.listener().onLost(WHEEL, 1);
        delivery.listener().onLost(WHEEL, 1);
        assertTrue(timeWheels.registry().find(WHEEL).isEmpty(), "the time wheel is still there");
        advance(DELAY.multipliedBy(2));
        assertNotDelivered(MessageStatus.PENDING);

        acquire(2);
        assertEquals(2, storage.currentEpoch(WHEEL));
        assertEquals(2, timeWheel().epoch());
        advance(Duration.ZERO);
        assertAttempts(1);
        assertEquals(MessageStatus.DELIVERED, state().status());
    }

    private void acquire(long epoch) {
        Leadership leadership = new Leadership(WHEEL, NODE, epoch, TimeWheelLifecycle.ACTIVE);
        timeWheels.listener().onAcquired(leadership, SwitchReason.FAILOVER);
        delivery.listener().onAcquired(leadership, SwitchReason.FAILOVER);
    }

    private TimeWheel timeWheel() {
        return timeWheels.registry().find(WHEEL).orElseThrow();
    }

    /** Submits the message in the order that the contracts require, and returns when it is due. */
    private long submitDueAfter(Duration delay, String sinkConfig) {
        ScheduleEntry entry = create(delay, sinkConfig);
        assertTrue(timeWheel().add(entry), "the message was not added to the time wheel");
        return entry.nextAttemptAt();
    }

    private ScheduleEntry create(Duration delay, String sinkConfig) {
        long now = clock.millis();
        long deliverAt = now + delay.toMillis();
        CreateCommand command =
                new CreateCommand(
                        REF,
                        sink.type(),
                        sinkConfig,
                        sink.destination(SINK_CONFIGS.get(sinkConfig)),
                        PAYLOAD,
                        null,
                        now,
                        deliverAt,
                        null,
                        null);
        assertEquals(
                CreateResult.Type.CREATED, storage.create(command, timeWheel().epoch()).type());
        return new ScheduleEntry(REF.messageId(), deliverAt);
    }

    private MessageState state() {
        return storage.findState(REF).orElseThrow();
    }

    private void assertAttempts(Integer... attempts) {
        assertEquals(
                List.of(attempts),
                sink.requests().stream().map(DeliveryRequest::attempt).toList(),
                "attempts that the sink has received");
    }

    private void assertNotDelivered(MessageStatus status) {
        assertAttempts();
        assertEquals(status, state().status());
    }

    private void assertFailed(int retryCount) {
        MessageState state = state();
        assertEquals(MessageStatus.FAILED, state.status());
        assertEquals(retryCount, state.retryCount());
        assertNotNull(state.lastError());
    }

    /** Knows the configurations of the tests only, so that it does not need a JSON library. */
    private final class TestSinkRegistry implements SinkRegistry {
        @Override
        public PreparedSink prepare(String sinkType, String sinkConfig)
                throws InvalidConfigException {
            if (!sink.type().equals(sinkType)) {
                throw new UnsupportedSinkException(sinkType);
            }
            RecordingSinkConfig config = SINK_CONFIGS.get(sinkConfig);
            if (config == null) {
                throw new InvalidConfigException("sink_config is not one of the tests");
            }
            sink.validate(config);
            return new TestPreparedSink(config);
        }
    }

    private final class TestPreparedSink implements PreparedSink {
        private final RecordingSinkConfig config;

        private TestPreparedSink(RecordingSinkConfig config) {
            this.config = config;
        }

        @Override
        public String destination() {
            return sink.destination(config);
        }

        @Override
        public DeliveryResult deliver(DeliveryRequest request) {
            return sink.deliver(request, config);
        }
    }
}

// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.testsupport;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.delaymesh.spi.MessageRef;
import com.delaymesh.spi.MessageStatus;
import com.delaymesh.spi.PluginContext;
import com.delaymesh.spi.storage.CancelResult;
import com.delaymesh.spi.storage.ClaimedMessage;
import com.delaymesh.spi.storage.ClusterMeta;
import com.delaymesh.spi.storage.CreateCommand;
import com.delaymesh.spi.storage.CreateResult;
import com.delaymesh.spi.storage.DeliveryLease;
import com.delaymesh.spi.storage.DeliveryOutcome;
import com.delaymesh.spi.storage.IdempotencyRecord;
import com.delaymesh.spi.storage.InflightEntry;
import com.delaymesh.spi.storage.MessageState;
import com.delaymesh.spi.storage.RedeliverResult;
import com.delaymesh.spi.storage.ScheduleEntry;
import com.delaymesh.spi.storage.StaleEpochException;
import com.delaymesh.spi.storage.StoragePlugin;
import com.delaymesh.spi.storage.TimeRange;
import com.delaymesh.spi.storage.TimeWheelMeta;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.function.IntFunction;
import java.util.function.LongConsumer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * The behavior that every {@link StoragePlugin} must have. A plugin tests itself by extending this
 * class.
 *
 * <p>The tests only use the methods of {@code StoragePlugin}. Each of them uses its own cluster
 * name, so they do not affect each other and leave their data behind.
 */
public abstract class StoragePluginContract {
    private static final String WHEEL = "1";
    private static final TimeWheelMeta WHEEL_META = new TimeWheelMeta(WHEEL, "tw1-0");
    private static final MessageRef REF = ref(1);

    private static final long HOUR = Duration.ofHours(1).toMillis();
    private static final long DAY = Duration.ofDays(1).toMillis();
    private static final long LEASE = Duration.ofMinutes(1).toMillis();

    /** Differs from the 7 days for unfinished messages, so that a mix-up is noticed. */
    private static final long RETENTION = 2 * DAY;

    private static final long UNFINISHED_RETENTION = 7 * DAY;

    private static final String SINK_CONFIG = "{\"destination\":\"d\"}";
    private static final byte[] PAYLOAD = "payload".getBytes(StandardCharsets.UTF_8);

    private final MutableClock clock = new MutableClock(Instant.now());
    private StoragePlugin storage;

    /**
     * Creates a plugin that has not been initialized. Called once per test, which also closes it.
     */
    protected abstract StoragePlugin createPlugin();

    /**
     * Returns further settings that the plugin needs, such as the address of Redis. The tests set
     * {@code status-retention} themselves.
     */
    protected Map<String, String> config() {
        return Map.of();
    }

    /**
     * Returns when a test of the expiry starts.
     *
     * @param lifetime the time from the start until the data expires
     */
    protected Instant expiryTestStart(Duration lifetime) {
        return Instant.now();
    }

    /**
     * Lets data expire by setting the clock to a time after {@code expiresAt}. If the data of a
     * plugin expires in real time, it also has to wait.
     */
    protected void awaitExpiry(MutableClock clock, Instant expiresAt) {
        clock.set(expiresAt.plusMillis(1));
    }

    /** Opens a storage with one time wheel, whose Leader has epoch 1. */
    @BeforeEach
    void openStorage() {
        Map<String, String> config = new HashMap<>(config());
        config.put("status-retention", Long.toString(RETENTION));
        storage = createPlugin();
        storage.init(new Context("contract-" + UUID.randomUUID(), Map.copyOf(config), clock));
        assertEquals(new ClusterMeta(List.of(), 1), storage.loadMeta(), "a new cluster has data");
        storage.saveTimeWheel(WHEEL_META, 2);
        storage.takeOver(WHEEL, 1);
    }

    @AfterEach
    void closeStorage() {
        if (storage != null) {
            storage.close();
        }
    }

    private record Context(String clusterName, Map<String, String> config, Clock clock)
            implements PluginContext {

        /** Leaves out the settings, which may contain a password. */
        @Override
        public String toString() {
            return "Context[" + clusterName + "]";
        }
    }

    // Claiming and cancelling

    @Test
    void onlyOneCallerClaimsAMessage() throws Exception {
        int callers = 32;
        try (ExecutorService pool = Executors.newFixedThreadPool(callers)) {
            for (int round = 1; round <= 1_000; round++) {
                MessageRef ref = createPending(round);
                List<Optional<ClaimedMessage>> results =
                        callTogether(pool, callers, caller -> claim(ref, "attempt-" + caller, 1));
                List<ClaimedMessage> claimed = results.stream().flatMap(Optional::stream).toList();
                assertEquals(1, claimed.size(), "callers that have claimed the message");
                assertEquals(state(ref), claimed.getFirst().state());
                assertEquals(1, state(ref).attempt());
            }
        }
    }

    @Test
    void aMessageIsEitherClaimedOrCancelled() throws Exception {
        int callers = 8;
        try (ExecutorService pool = Executors.newFixedThreadPool(callers)) {
            for (int round = 1; round <= 1_000; round++) {
                MessageRef ref = createPending(round);
                List<Boolean> results =
                        callTogether(
                                pool,
                                callers,
                                caller ->
                                        caller % 2 == 0
                                                ? claim(ref, "attempt-" + caller, 1).isPresent()
                                                : storage.cancel(ref, 1).type()
                                                        == CancelResult.Type.CANCELLED);
                assertEquals(1, Collections.frequency(results, true), "successful callers");
                assertEquals(
                        results.indexOf(true) % 2 == 0
                                ? MessageStatus.DELIVERING
                                : MessageStatus.CANCELLED,
                        state(ref).status());
            }
        }
    }

    @Test
    void operationsRequireTheRightStatus() {
        MessageRef pending = createPending(1);
        MessageRef delivering = createDelivering(2);
        MessageRef delivered = createDelivering(3);
        assertTrue(storage.complete(success(delivered, "attempt-3")));
        MessageRef failed = createFailed(4);
        MessageRef cancelled = createPending(5);
        storage.cancel(cancelled, 1);
        MessageRef missing = ref(6);
        List<Object> before = observe(pending, delivering, delivered, failed, cancelled, missing);

        for (MessageRef ref : List.of(delivering, delivered, failed, cancelled)) {
            assertEquals(
                    new CancelResult(CancelResult.Type.STATE_CONFLICT, state(ref)),
                    storage.cancel(ref, 1));
        }
        for (MessageRef ref : List.of(pending, delivering, delivered, cancelled)) {
            assertEquals(
                    new RedeliverResult(RedeliverResult.Type.STATE_CONFLICT, state(ref)),
                    storage.redeliver(ref, 1));
        }
        for (MessageRef ref : List.of(delivering, delivered, failed, cancelled, missing)) {
            assertEquals(Optional.empty(), claim(ref, "other", 1));
        }
        for (MessageRef ref : List.of(pending, delivering, delivered, failed, cancelled, missing)) {
            assertFalse(storage.complete(success(ref, "other")));
            assertFalse(storage.recover(ref, "other", 1));
        }
        assertEquals(
                new CancelResult(CancelResult.Type.NOT_FOUND, null), storage.cancel(missing, 1));
        assertEquals(
                new RedeliverResult(RedeliverResult.Type.NOT_FOUND, null),
                storage.redeliver(missing, 1));
        assertEquals(before, observe(pending, delivering, delivered, failed, cancelled, missing));
    }

    // Creating messages, idempotency keys

    @Test
    void aRepeatedSubmissionReturnsTheExistingMessage() {
        storage.create(command(REF, now() + HOUR, "hash"), 1);
        claim(REF, "a", 1).orElseThrow();
        List<Object> before = observe(REF);
        assertEquals(
                new CreateResult(CreateResult.Type.DUPLICATE, state(REF)),
                storage.create(command(REF, now() + HOUR, "hash"), 1));
        assertEquals(before, observe(REF));
    }

    @Test
    void anIdConflictDoesNotOverwriteTheMessage() {
        MessageRef withKey = ref(1);
        MessageRef withoutKey = ref(2);
        storage.create(command(withKey, now() + HOUR, "hash"), 1);
        storage.create(command(withoutKey, now() + HOUR, null), 1);
        List<Object> before = observe(withKey, withoutKey);

        assertIdConflict(withKey, "other");
        assertIdConflict(withKey, null);
        assertIdConflict(withoutKey, "hash");
        assertIdConflict(withoutKey, null);
        assertEquals(before, observe(withKey, withoutKey));
        assertContent(claim(withKey, "a", 1).orElseThrow());
        assertContent(claim(withoutKey, "b", 1).orElseThrow());
    }

    private void assertIdConflict(MessageRef ref, String hash) {
        CreateCommand other =
                new CreateCommand(
                        ref, "other", "{}", "other", new byte[0], null, 1, now(), hash, null);
        assertEquals(
                new CreateResult(CreateResult.Type.ID_CONFLICT, null), storage.create(other, 1));
    }

    @Test
    void concurrentCallersGetTheSameIdempotencyRecord() throws Exception {
        int callers = 32;
        long deliverAt = now() + HOUR;
        try (ExecutorService pool = Executors.newFixedThreadPool(callers)) {
            for (int round = 0; round < 100; round++) {
                String key = "key-" + round;
                List<IdempotencyRecord> results =
                        callTogether(
                                pool,
                                callers,
                                caller ->
                                        storage.reserve(
                                                new IdempotencyRecord(
                                                        key,
                                                        ref(caller + 1).messageId(),
                                                        deliverAt,
                                                        "f")));
                assertEquals(1, Set.copyOf(results).size(), "different records");
                assertEquals(Optional.of(results.getFirst()), storage.findIdempotency(key));
            }
        }
    }

    @Test
    void replacesOnlyTheExpectedIdempotencyRecord() {
        long deliverAt = now() + HOUR;
        IdempotencyRecord first = new IdempotencyRecord("key", "1-1", deliverAt, "f");
        IdempotencyRecord second = new IdempotencyRecord("key", "1-2", deliverAt, "f");
        assertFalse(storage.replace(first, second), "there is no record");
        assertEquals(Optional.empty(), storage.findIdempotency("key"));

        assertEquals(first, storage.reserve(first));
        for (IdempotencyRecord different :
                List.of(
                        second,
                        new IdempotencyRecord("key", "1-1", deliverAt + 1, "f"),
                        new IdempotencyRecord("key", "1-1", deliverAt, "g"))) {
            assertFalse(storage.replace(different, second));
            assertEquals(Optional.of(first), storage.findIdempotency("key"));
        }
        assertTrue(storage.replace(first, second));
        assertEquals(Optional.of(second), storage.findIdempotency("key"));
        assertEquals(second, storage.reserve(first));
    }

    // Epochs

    @Test
    void rejectsWritesOfAFormerEpoch() {
        Map<String, LongConsumer> writes = writesWithEpoch();
        storage.takeOver(WHEEL, 3);
        assertAllRejected(writes, 2, false);
        assertEquals(3, storage.currentEpoch(WHEEL));
    }

    @Test
    void rejectsWritesToAClosedTimeWheel() {
        Map<String, LongConsumer> writes = writesWithEpoch();
        storage.takeOver(WHEEL, StoragePlugin.CLOSED_EPOCH);
        storage.takeOver(WHEEL, StoragePlugin.CLOSED_EPOCH);
        assertEquals(StoragePlugin.CLOSED_EPOCH, storage.currentEpoch(WHEEL));
        assertAllRejected(writes, 1_000, true);
    }

    @Test
    void rejectsWritesToADeletedTimeWheel() {
        Map<String, LongConsumer> writes = writesWithEpoch();
        storage.takeOver(WHEEL, StoragePlugin.CLOSED_EPOCH);
        storage.deleteTimeWheel(WHEEL);
        assertAllRejected(writes, 1_000, true);
    }

    /**
     * Prepares messages 1 to 3, and returns every write with an epoch: first in a status in which
     * it would succeed, then in one that it would report as a conflict, because the epoch comes
     * first.
     */
    private Map<String, LongConsumer> writesWithEpoch() {
        MessageRef pending = createPending(1);
        MessageRef delivering = createDelivering(2);
        MessageRef failed = createFailed(3);
        clock.advance(Duration.ofMillis(LEASE));
        Map<String, LongConsumer> writes = new LinkedHashMap<>();
        writes.put("create", e -> storage.create(command(ref(4), now(), null), e));
        writes.put("cancel", e -> storage.cancel(pending, e));
        writes.put("claim", e -> claim(pending, "x", e));
        writes.put("recover", e -> storage.recover(delivering, "attempt-2", e));
        writes.put("redeliver", e -> storage.redeliver(failed, e));
        writes.put("takeOver", e -> storage.takeOver(WHEEL, e));
        writes.put("recount", e -> storage.recount(WHEEL, e));
        writes.put(
                "create an existing one",
                e -> storage.create(command(pending, now() - HOUR, null), e));
        writes.put("cancel in delivery", e -> storage.cancel(delivering, e));
        writes.put("claim in delivery", e -> claim(delivering, "x", e));
        writes.put("recover another attempt", e -> storage.recover(delivering, "x", e));
        writes.put("redeliver a pending one", e -> storage.redeliver(pending, e));
        return writes;
    }

    private void assertAllRejected(Map<String, LongConsumer> writes, long epoch, boolean closed) {
        List<Object> before = observe(ref(1), ref(2), ref(3), ref(4));
        writes.forEach((name, write) -> {
            StaleEpochException e =
                    assertThrows(StaleEpochException.class, () -> write.accept(epoch), name);
            assertEquals(closed, e.isClosed(), name);
            assertEquals(before, observe(ref(1), ref(2), ref(3), ref(4)), name);
        });
    }

    @Test
    void aFormerLeaderCanRecordTheResultOfItsDelivery() {
        createDelivering(1);
        storage.takeOver(WHEEL, 2);
        assertTrue(storage.complete(success(REF, "attempt-1")));
        assertEquals(MessageStatus.DELIVERED, state(REF).status());
        assertEquals(2, storage.currentEpoch(WHEEL));
    }

    @Test
    void aWriteWithANewerEpochUpdatesTheEpoch() {
        createPending(1);
        createPending(2);
        assertEquals(5L, claim(REF, "a", 5).orElseThrow().state().attemptEpoch());
        assertEquals(5, storage.currentEpoch(WHEEL));
        assertThrows(StaleEpochException.class, () -> storage.cancel(ref(2), 4));
        storage.takeOver(WHEEL, 5);
        assertEquals(5, storage.currentEpoch(WHEEL));
    }

    @Test
    void anUnknownTimeWheelIsEmptyAndClosed() {
        String unknown = "42";
        MessageRef ref = MessageRef.of(unknown, 1);
        assertEquals(Optional.empty(), storage.findState(ref));
        assertEquals(0, storage.currentEpoch(unknown));
        assertEquals(0, storage.stat(unknown).pending());
        assertEquals(0, storage.stat(unknown).inflight());
        assertEquals(List.of(), storage.findInterrupted(unknown, now(), 1, 10));
        assertEquals(List.of(), scan(unknown, now() - HOUR, now() + HOUR));
        assertFalse(storage.complete(success(ref, "a")));

        Map<String, LongConsumer> writes = new LinkedHashMap<>();
        writes.put("create", e -> storage.create(command(ref, now(), null), e));
        writes.put("cancel", e -> storage.cancel(ref, e));
        writes.put("claim", e -> claim(ref, "a", e));
        writes.put("recover", e -> storage.recover(ref, "a", e));
        writes.put("redeliver", e -> storage.redeliver(ref, e));
        writes.put("takeOver", e -> storage.takeOver(unknown, e));
        writes.put("recount", e -> storage.recount(unknown, e));
        assertAllRejected(writes, 1, true);
        assertEquals(Optional.empty(), storage.findState(ref));
    }

    // Recovery

    @Test
    void recoversADeliveryWhenItsLeaseExpires() {
        createDelivering(1);
        long leaseUntil = now() + LEASE;
        InflightEntry entry = new InflightEntry(REF, "attempt-1", 1, leaseUntil);
        assertEquals(List.of(), storage.findInterrupted(WHEEL, leaseUntil - 1, 0, 10));
        assertEquals(List.of(entry), storage.findInterrupted(WHEEL, leaseUntil, 0, 10));

        clock.advance(Duration.ofMillis(LEASE - 1));
        assertNotRecovered("attempt-1", 1);
        clock.advance(Duration.ofMillis(1));
        assertNotRecovered("other", 1);
        assertTrue(storage.recover(REF, "attempt-1", 1), "lease_until is the current time");
        assertNotRecovered("attempt-1", 1);
        assertEquals(List.of(), storage.findInterrupted(WHEEL, leaseUntil, 0, 10));

        claim(REF, "b", 1).orElseThrow();
        clock.advance(Duration.ofMillis(LEASE + 1));
        assertTrue(storage.recover(REF, "b", 1), "lease_until is in the past");
    }

    @Test
    void recoversDeliveriesOfAFormerEpochImmediately() {
        createDelivering(1);
        createPending(2);
        storage.takeOver(WHEEL, 2);
        claim(ref(2), "own", 2).orElseThrow();
        assertEquals(List.of(), storage.findInterrupted(WHEEL, now(), 0, 10));
        assertEquals(
                List.of(new InflightEntry(REF, "attempt-1", 1, now() + LEASE)),
                storage.findInterrupted(WHEEL, now(), 2, 10));
        assertFalse(storage.recover(ref(2), "own", 2), "belongs to the current epoch");
        assertTrue(storage.recover(REF, "attempt-1", 2));
        assertEquals(0, state(REF).retryCount());
    }

    private void assertNotRecovered(String attemptId, long epoch) {
        List<Object> before = observe(REF);
        assertFalse(storage.recover(REF, attemptId, epoch));
        assertEquals(before, observe(REF));
    }

    @Test
    void ignoresTheResultOfAnEarlierAttempt() {
        createDelivering(1);
        storage.takeOver(WHEEL, 2);
        assertTrue(storage.recover(REF, "attempt-1", 2));
        assertResultsIgnored("attempt-1");
        claim(REF, "b", 2).orElseThrow();
        assertResultsIgnored("attempt-1");

        assertTrue(storage.complete(failure(REF, "b")));
        assertResultsIgnored("b");
        storage.redeliver(REF, 2);
        assertResultsIgnored("b");
        claim(REF, "c", 2).orElseThrow();
        assertResultsIgnored("b");
        assertTrue(storage.complete(success(REF, "c")));
    }

    private void assertResultsIgnored(String attemptId) {
        List<Object> before = observe(REF);
        assertFalse(storage.complete(success(REF, attemptId)));
        assertFalse(storage.complete(retry(REF, attemptId, now() + HOUR)));
        assertFalse(storage.complete(failure(REF, attemptId)));
        assertEquals(before, observe(REF));
    }

    @Test
    void limitsTheInterruptedDeliveries() {
        for (int i = 1; i <= 5; i++) {
            createDelivering(i);
        }
        long later = now() + LEASE;
        assertEquals(3, Set.copyOf(storage.findInterrupted(WHEEL, later, 0, 3)).size());
        assertEquals(5, Set.copyOf(storage.findInterrupted(WHEEL, later, 0, 10)).size());
    }

    // Retries, fields, scans

    @Test
    void aRetryIsScheduledAtItsNewTime() {
        createDelivering(1);
        long next = now() + 2 * HOUR;
        assertTrue(storage.complete(retry(REF, "attempt-1", next)));
        assertEquals(1, state(REF).retryCount());
        assertEquals(List.of(new ScheduleEntry("1-1", next)), scan(WHEEL, next, next + 1));
        assertEquals(List.of(), scan(WHEEL, now() - HOUR, next));
    }

    @Test
    void redeliveryRestartsTheRetriesButNotTheAttempts() {
        createDelivering(1);
        storage.complete(retry(REF, "attempt-1", now()));
        claim(REF, "b", 1).orElseThrow();
        storage.complete(failure(REF, "b"));
        assertEquals(1, state(REF).retryCount());
        assertEquals(List.of(), scan(WHEEL, now() - HOUR, now() + 2 * HOUR));

        clock.advance(Duration.ofMillis(5));
        assertEquals(RedeliverResult.Type.REDELIVERED, storage.redeliver(REF, 1).type());
        assertEquals(0, state(REF).retryCount());
        assertEquals(
                List.of(new ScheduleEntry("1-1", now())),
                scan(WHEEL, now() - HOUR, now() + 2 * HOUR));
        ClaimedMessage claimed = claim(REF, "c", 1).orElseThrow();
        assertContent(claimed);
        assertEquals(3, claimed.state().attempt());
    }

    @Test
    void eachOperationUpdatesItsFieldsOnly() {
        long due = now() + HOUR;
        CreateCommand command = command(REF, due, "hash");
        MessageState expected =
                expected(command, MessageStatus.PENDING, due, null, 0, null, 0, null);
        assertEquals(
                new CreateResult(CreateResult.Type.CREATED, expected), storage.create(command, 1));
        assertEquals(expected, state(REF));

        clock.advance(Duration.ofMillis(HOUR));
        InflightEntry first = new InflightEntry(REF, "a", 1, now() + LEASE);
        expected = expected(command, MessageStatus.DELIVERING, due, null, 0, null, 1, first);
        ClaimedMessage claimed = claim(REF, "a", 1).orElseThrow();
        assertContent(claimed);
        assertEquals(expected, claimed.state());
        assertEquals(expected, state(REF));

        clock.advance(Duration.ofMillis(10));
        long retryAt = now() + 30_000;
        String busy = "HTTP_503: busy";
        assertTrue(storage.complete(retry(REF, "a", retryAt)));
        assertEquals(
                expected(command, MessageStatus.PENDING, retryAt, null, 1, busy, 1, null),
                state(REF));

        clock.advance(Duration.ofMillis(30_000));
        InflightEntry second = new InflightEntry(REF, "b", 2, now() + LEASE);
        claim(REF, "b", 2).orElseThrow();
        assertEquals(
                expected(command, MessageStatus.DELIVERING, retryAt, null, 1, busy, 2, second),
                state(REF));

        clock.advance(Duration.ofMillis(LEASE));
        long recoveredAt = now();
        assertTrue(storage.recover(REF, "b", 2));
        assertEquals(
                expected(command, MessageStatus.PENDING, recoveredAt, null, 1, busy, 2, null),
                state(REF));

        clock.advance(Duration.ofMillis(10));
        claim(REF, "c", 2).orElseThrow();
        assertTrue(storage.complete(failure(REF, "c")));
        String rejected = "HTTP_400";
        assertEquals(
                expected(command, MessageStatus.FAILED, recoveredAt, null, 1, rejected, 3, null),
                state(REF));

        clock.advance(Duration.ofMillis(10));
        long redeliveredAt = now();
        expected =
                expected(command, MessageStatus.PENDING, redeliveredAt, null, 0, rejected, 3, null);
        assertEquals(
                new RedeliverResult(RedeliverResult.Type.REDELIVERED, expected),
                storage.redeliver(REF, 2));
        assertEquals(expected, state(REF));

        clock.advance(Duration.ofMillis(10));
        claim(REF, "d", 2).orElseThrow();
        DeliveryOutcome success = success(REF, "d");
        assertTrue(storage.complete(success));
        assertEquals(
                expected(
                        command,
                        MessageStatus.DELIVERED,
                        redeliveredAt,
                        success.finishedAt(),
                        0,
                        rejected,
                        4,
                        null),
                state(REF));
    }

    @Test
    void cancellingOnlyChangesTheStatus() {
        CreateCommand command = command(REF, now(), null);
        storage.create(command, 1);
        claim(REF, "a", 1).orElseThrow();
        long retryAt = now() + HOUR;
        storage.complete(retry(REF, "a", retryAt));
        clock.advance(Duration.ofMillis(10));
        MessageState expected =
                expected(
                        command,
                        MessageStatus.CANCELLED,
                        retryAt,
                        null,
                        1,
                        "HTTP_503: busy",
                        1,
                        null);
        assertEquals(
                new CancelResult(CancelResult.Type.CANCELLED, expected), storage.cancel(REF, 1));
        assertEquals(expected, state(REF));
        assertEquals(List.of(), scan(WHEEL, now() - HOUR, now() + 2 * HOUR));
    }

    /**
     * Returns a state with the content of the command. {@code delivery} is null if there is none.
     */
    private static MessageState expected(
            CreateCommand command,
            MessageStatus status,
            long nextAttemptAt,
            Long deliveredAt,
            int retryCount,
            String lastError,
            int attempt,
            InflightEntry delivery) {
        return new MessageState(
                command.ref(),
                status,
                command.sinkType(),
                command.destination(),
                command.businessTag(),
                command.createdAt(),
                command.deliverAt(),
                nextAttemptAt,
                deliveredAt,
                retryCount,
                lastError,
                attempt,
                delivery == null ? null : delivery.attemptId(),
                delivery == null ? null : delivery.attemptEpoch(),
                delivery == null ? null : delivery.leaseUntil(),
                command.idempotencyHash(),
                command.traceParent());
    }

    @Test
    void scansPendingMessagesHourByHour() {
        long hour = now() / HOUR * HOUR + HOUR;
        long[] dueTimes = {hour + 2 * HOUR, hour + HOUR, hour, hour + HOUR - 1, hour + 3 * HOUR};
        for (int i = 0; i < dueTimes.length; i++) {
            storage.create(command(ref(i + 1), dueTimes[i], null), 1);
        }
        storage.create(command(ref(6), hour, null), 1);
        claim(ref(6), "a", 1).orElseThrow();
        storage.create(command(ref(7), hour, null), 1);
        storage.cancel(ref(7), 1);

        List<ScheduleEntry> entries = scan(WHEEL, hour, hour + 3 * HOUR);
        assertEquals(4, entries.size(), entries::toString);
        assertEquals(
                Set.of(new ScheduleEntry("1-3", hour), new ScheduleEntry("1-4", hour + HOUR - 1)),
                Set.copyOf(entries.subList(0, 2)));
        assertEquals(
                List.of(
                        new ScheduleEntry("1-2", hour + HOUR),
                        new ScheduleEntry("1-1", hour + 2 * HOUR)),
                entries.subList(2, 4));
        assertEquals(List.of(), scan(WHEEL, hour + 1, hour + HOUR - 1));
    }

    // Expiry. Data that a test needs must not expire before the lifetime it asks for, because a
    // storage may use the real time, which is then shortly before the end of the lifetime.

    @Test
    void finishedMessagesExpireAfterTheRetention() {
        Instant expiresAt = startExpiryTest(RETENTION);
        MessageRef delivered = createDelivering(1);
        storage.complete(success(delivered, "attempt-1"));
        MessageRef cancelled = createPending(2);
        storage.cancel(cancelled, 1);
        MessageRef failed = createFailed(3);
        MessageRef redelivered = createFailed(4);

        clock.set(expiresAt.minusMillis(1));
        for (MessageRef ref : List.of(delivered, cancelled, failed)) {
            assertTrue(storage.findState(ref).isPresent(), "expired too early");
        }
        assertEquals(RedeliverResult.Type.REDELIVERED, storage.redeliver(redelivered, 1).type());

        awaitExpiry(clock, expiresAt);
        for (MessageRef ref : List.of(delivered, cancelled, failed)) {
            assertEquals(Optional.empty(), storage.findState(ref), "not expired");
        }
        assertEquals(RedeliverResult.Type.NOT_FOUND, storage.redeliver(failed, 1).type());
        assertContent(claim(redelivered, "b", 1).orElseThrow());
    }

    @Test
    void aMessageThatWouldHaveExpiredIsNotCreated() {
        assertThrows(
                IllegalArgumentException.class,
                () -> storage.create(command(REF, now() - UNFINISHED_RETENTION, null), 1));
        assertEquals(Optional.empty(), storage.findState(REF));
        assertEquals(0, storage.stat(WHEEL).pending());
        assertEquals(
                CreateResult.Type.CREATED,
                storage.create(command(REF, now() - UNFINISHED_RETENTION + HOUR, null), 1).type());
    }

    @Test
    void theAgeOfAMessageIsCheckedLast() {
        long tooOld = now() - UNFINISHED_RETENTION;
        storage.create(command(REF, now(), "hash"), 2);
        assertEquals(
                CreateResult.Type.DUPLICATE,
                storage.create(command(REF, tooOld, "hash"), 2).type());
        assertEquals(
                CreateResult.Type.ID_CONFLICT,
                storage.create(command(REF, tooOld, "other"), 2).type());
        assertThrows(
                StaleEpochException.class, () -> storage.create(command(ref(2), tooOld, null), 1));
    }

    @Test
    void unfinishedMessagesExpireSevenDaysAfterTheNextAttempt() {
        Instant expiresAt = startExpiryTest(UNFINISHED_RETENTION);
        long start = now();
        for (int i = 1; i <= 3; i++) {
            storage.create(command(ref(i), start, null), 1);
        }
        MessageRef pending = ref(1);
        MessageRef delivering = ref(2);
        MessageRef retried = ref(3);
        claim(delivering, "a", 1).orElseThrow();
        claim(retried, "b", 1).orElseThrow();
        storage.complete(retry(retried, "b", start + HOUR));

        clock.set(expiresAt.minusMillis(1));
        assertTrue(storage.findState(pending).isPresent(), "expired too early");
        assertTrue(storage.findState(delivering).isPresent(), "expired too early");

        awaitExpiry(clock, expiresAt);
        assertEquals(Optional.empty(), storage.findState(pending), "not expired");
        assertEquals(Optional.empty(), storage.findState(delivering), "not expired");
        assertEquals(Optional.empty(), claim(pending, "c", 1));
        assertFalse(storage.complete(success(delivering, "a")));
        assertContent(claim(retried, "d", 1).orElseThrow());
    }

    @Test
    void theStateOutlivesTheIdempotencyRecord() {
        Instant recordExpiresAt = startExpiryTest(HOUR + RETENTION);
        long deliverAt = now() + HOUR;
        IdempotencyRecord record = new IdempotencyRecord("key", "1-1", deliverAt, "f");
        storage.reserve(record);
        storage.create(command(REF, deliverAt, "key"), 1);
        storage.cancel(REF, 1);

        clock.set(recordExpiresAt.minusMillis(1));
        assertEquals(Optional.of(record), storage.findIdempotency("key"));
        assertEquals(
                new CreateResult(CreateResult.Type.DUPLICATE, state(REF)),
                storage.create(command(REF, deliverAt, "key"), 1));

        awaitExpiry(clock, recordExpiresAt);
        assertEquals(Optional.empty(), storage.findIdempotency("key"), "not expired");
        clock.set(recordExpiresAt.plusMillis(HOUR - 1));
        assertEquals(MessageStatus.CANCELLED, state(REF).status());
    }

    @Test
    void recountCorrectsTheCountAfterMessagesHaveExpired() {
        Instant expiresAt = startExpiryTest(UNFINISHED_RETENTION);
        storage.create(command(REF, now(), null), 1);
        storage.create(command(ref(2), now() + DAY, null), 1);
        assertEquals(2, storage.recount(WHEEL, 1));

        awaitExpiry(clock, expiresAt);
        // An index may outlive its messages for a while. Claiming one removes it from the index.
        assertEquals(Optional.empty(), claim(REF, "a", 1));
        assertEquals(1, storage.recount(WHEEL, 1));
        assertEquals(1, storage.stat(WHEEL).pending());
    }

    @Test
    void recountDoesNotMissWhatHappensMeanwhile() throws Exception {
        try (ExecutorService pool = Executors.newFixedThreadPool(3)) {
            for (int round = 1; round <= 1_000; round++) {
                MessageRef claimed = createPending(2 * round);
                MessageRef created = ref(2 * round + 1);
                // Every now and then, later than all messages before.
                long dueTime = now() + Duration.ofHours(round / 10).toMillis();
                callTogether(
                        pool,
                        3,
                        caller ->
                                switch (caller) {
                                    case 0 -> claim(claimed, "a", 1);
                                    case 1 -> storage.create(command(created, dueTime, null), 1);
                                    default -> storage.recount(WHEEL, 1);
                                });
                assertEquals(1, storage.stat(WHEEL).pending(), "round " + round);
                storage.cancel(created, 1);
            }
        }
    }

    /** Sets the clock to the start, and returns the end of the lifetime. */
    private Instant startExpiryTest(long lifetime) {
        clock.set(expiryTestStart(Duration.ofMillis(lifetime)));
        return Instant.ofEpochMilli(now() + lifetime);
    }

    // Counts and metadata

    @Test
    void countsPendingAndInflightMessages() {
        assertCounts(0, 0);
        createPending(1);
        createPending(2);
        storage.create(command(REF, now(), null), 1);
        assertCounts(2, 0);
        claim(REF, "a", 1).orElseThrow();
        assertCounts(1, 1);
        storage.complete(retry(REF, "a", now()));
        assertCounts(2, 0);
        claim(REF, "b", 1).orElseThrow();
        clock.advance(Duration.ofMillis(LEASE));
        storage.recover(REF, "b", 1);
        assertCounts(2, 0);
        claim(REF, "c", 1).orElseThrow();
        storage.complete(failure(REF, "c"));
        assertCounts(1, 0);
        storage.redeliver(REF, 1);
        assertCounts(2, 0);
        storage.cancel(REF, 1);
        assertCounts(1, 0);
        assertTrue(storage.stat(WHEEL).latestStateExpiry() >= now() + RETENTION);
    }

    private void assertCounts(long pending, long inflight) {
        assertEquals(pending, storage.stat(WHEEL).pending(), "pending");
        assertEquals(inflight, storage.stat(WHEEL).inflight(), "inflight");
        assertEquals(pending, storage.recount(WHEEL, 1), "recount");
    }

    @Test
    void savingATimeWheelAgainChangesNothing() {
        TimeWheelMeta second = new TimeWheelMeta("2", "tw2-3");
        storage.saveTimeWheel(second, 3);
        storage.saveTimeWheel(second, 3);
        storage.saveTimeWheel(new TimeWheelMeta("2", "other"), 2);
        assertMeta(Set.of(WHEEL_META, second), 3);

        storage.deleteTimeWheel("2");
        storage.deleteTimeWheel("2");
        assertMeta(Set.of(WHEEL_META), 3);
    }

    private void assertMeta(Set<TimeWheelMeta> timeWheels, long nextTwId) {
        ClusterMeta meta = storage.loadMeta();
        assertEquals(timeWheels, Set.copyOf(meta.timeWheels()));
        assertEquals(timeWheels.size(), meta.timeWheels().size());
        assertEquals(nextTwId, meta.nextTwId());
    }

    @Test
    void timeWheelsDoNotAffectEachOther() {
        storage.saveTimeWheel(new TimeWheelMeta("2", "tw2-3"), 3);
        storage.takeOver("2", 7);
        assertEquals(1, storage.currentEpoch(WHEEL));
        MessageRef other = MessageRef.of("2", 1);
        storage.create(command(other, now(), null), 7);
        createPending(1);
        claim(other, "a", 7).orElseThrow();
        assertCounts(1, 0);
        assertEquals(0, storage.stat("2").pending());
        assertEquals(1, storage.stat("2").inflight());
        assertEquals(List.of(), storage.findInterrupted(WHEEL, now() + HOUR, 0, 10));
        assertEquals(List.of(), scan("2", now() - HOUR, now() + 2 * HOUR));
        assertNull(state(REF).attemptId());
    }

    // Helpers

    private long now() {
        return clock.millis();
    }

    private static MessageRef ref(long snowflake) {
        return MessageRef.of(WHEEL, snowflake);
    }

    private CreateCommand command(MessageRef ref, long deliverAt, String idempotencyHash) {
        return new CreateCommand(
                ref,
                "test",
                SINK_CONFIG,
                "d",
                PAYLOAD,
                "tag",
                now(),
                deliverAt,
                idempotencyHash,
                "trace");
    }

    private static void assertContent(ClaimedMessage message) {
        assertEquals(SINK_CONFIG, message.sinkConfig());
        assertArrayEquals(PAYLOAD, message.payload());
    }

    /** Creates a message that is due in an hour. */
    private MessageRef createPending(long snowflake) {
        MessageRef ref = ref(snowflake);
        assertEquals(
                CreateResult.Type.CREATED,
                storage.create(command(ref, now() + HOUR, null), 1).type());
        return ref;
    }

    /** The ID of the attempt is {@code attempt-<snowflake>}, and its epoch is 1. */
    private MessageRef createDelivering(long snowflake) {
        MessageRef ref = createPending(snowflake);
        claim(ref, "attempt-" + snowflake, 1).orElseThrow();
        return ref;
    }

    private MessageRef createFailed(long snowflake) {
        MessageRef ref = createDelivering(snowflake);
        assertTrue(storage.complete(failure(ref, "attempt-" + snowflake)));
        return ref;
    }

    private Optional<ClaimedMessage> claim(MessageRef ref, String attemptId, long epoch) {
        return storage.claim(ref, new DeliveryLease(attemptId, now() + LEASE), epoch);
    }

    private DeliveryOutcome success(MessageRef ref, String attemptId) {
        return new DeliveryOutcome(
                ref, attemptId, MessageStatus.DELIVERED, now() - 7, now() - 3, null, null, null);
    }

    private DeliveryOutcome retry(MessageRef ref, String attemptId, long nextAttemptAt) {
        return new DeliveryOutcome(
                ref,
                attemptId,
                MessageStatus.PENDING,
                now() - 7,
                now() - 3,
                nextAttemptAt,
                "HTTP_503",
                "busy");
    }

    private DeliveryOutcome failure(MessageRef ref, String attemptId) {
        return new DeliveryOutcome(
                ref, attemptId, MessageStatus.FAILED, now() - 7, now() - 3, null, "HTTP_400", null);
    }

    private MessageState state(MessageRef ref) {
        return storage.findState(ref).orElseThrow();
    }

    private List<ScheduleEntry> scan(String twId, long from, long to) {
        List<ScheduleEntry> entries = new ArrayList<>();
        storage.scanPending(twId, new TimeRange(from, to), entries::add);
        return entries;
    }

    /** Returns all that can be seen of the messages, to check that a call has changed nothing. */
    private List<Object> observe(MessageRef... refs) {
        List<Object> all = new ArrayList<>();
        for (MessageRef ref : refs) {
            all.add(storage.findState(ref));
        }
        all.add(storage.currentEpoch(WHEEL));
        all.add(storage.stat(WHEEL));
        all.add(storage.loadMeta());
        all.add(Set.copyOf(scan(WHEEL, now() - 2 * HOUR, now() + 2 * HOUR)));
        all.add(Set.copyOf(storage.findInterrupted(WHEEL, now() + HOUR, 0, 100)));
        return all;
    }

    /** Lets all callers start at the same time, and returns their results in order. */
    private static <T> List<T> callTogether(ExecutorService pool, int callers, IntFunction<T> call)
            throws Exception {
        CyclicBarrier start = new CyclicBarrier(callers);
        List<Future<T>> futures = new ArrayList<>();
        for (int i = 0; i < callers; i++) {
            int caller = i;
            futures.add(
                    pool.submit(() -> {
                        start.await(30, TimeUnit.SECONDS);
                        return call.apply(caller);
                    }));
        }
        List<T> results = new ArrayList<>();
        for (Future<T> future : futures) {
            results.add(future.get(60, TimeUnit.SECONDS));
        }
        return results;
    }
}

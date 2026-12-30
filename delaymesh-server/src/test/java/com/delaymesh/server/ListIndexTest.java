// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.server;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.delaymesh.common.Leadership;
import com.delaymesh.common.NodeEndpoint;
import com.delaymesh.common.SwitchReason;
import com.delaymesh.common.TimeWheelLifecycle;
import com.delaymesh.spi.MessageRef;
import com.delaymesh.spi.storage.CreateCommand;
import com.delaymesh.spi.storage.CreateResult;
import com.delaymesh.spi.storage.MessageQueries;
import com.delaymesh.spi.storage.MessageQueries.IndexEntry;
import com.delaymesh.spi.storage.StoragePlugin;
import com.delaymesh.spi.storage.StorageTimeoutException;
import com.delaymesh.spi.storage.StorageUnavailableException;
import com.delaymesh.spi.storage.TimeWheelMeta;
import com.delaymesh.testsupport.InMemoryStoragePlugin;
import com.delaymesh.testsupport.InMemoryStoragePlugin.Fault;
import com.delaymesh.testsupport.InMemoryStoragePlugin.Operation;
import com.delaymesh.testsupport.MutableClock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** How messages get into the index of the list, and what happens if that fails. */
@Timeout(60)
class ListIndexTest {
    private static final long START = Duration.ofDays(1_000).toMillis();
    private static final long MINUTE = Duration.ofMinutes(1).toMillis();
    private static final long HOUR = Duration.ofHours(1).toMillis();

    private final MutableClock clock = new MutableClock(Instant.ofEpochMilli(START));
    private final InMemoryStoragePlugin storage = new InMemoryStoragePlugin();
    private final Index index = new Index();
    private final ListIndexRepair repair = new ListIndexRepair(storage, index, clock);
    private final BlockingQueue<String> dropped = new LinkedBlockingQueue<>();
    private final ListIndexQueue queue = new ListIndexQueue(index, dropped::add);

    /** Records what is written, and fails as often as the test wants. */
    private static final class Index implements MessageQueries {
        private final List<List<IndexEntry>> batches = new CopyOnWriteArrayList<>();
        private final AtomicInteger calls = new AtomicInteger();
        private final AtomicInteger failures = new AtomicInteger();
        private final CountDownLatch hanging = new CountDownLatch(1);
        private volatile boolean hangs;
        private volatile RuntimeException failure =
                new StorageUnavailableException("a failure of the test", null);

        @Override
        public void index(List<IndexEntry> entries) {
            calls.incrementAndGet();
            if (hangs) {
                hang();
            }
            if (failures.getAndUpdate(count -> Math.max(0, count - 1)) > 0) {
                throw failure;
            }
            batches.add(List.copyOf(entries));
        }

        /** Behaves like the Redis storage when it is interrupted. */
        private void hang() {
            hanging.countDown();
            try {
                new CountDownLatch(1).await();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new StorageTimeoutException("interrupted", null);
            }
        }

        List<IndexEntry> written() {
            return batches.stream().flatMap(List::stream).toList();
        }

        @Override
        public MessagePage list(MessageQuery query) {
            throw new UnsupportedOperationException();
        }

        @Override
        public List<AttemptRecord> attempts(MessageRef ref) {
            throw new UnsupportedOperationException();
        }
    }

    @BeforeEach
    void createTimeWheels() {
        storage.init(new ServerPluginContext("test", Map.of(), clock));
        storage.saveTimeWheel(new TimeWheelMeta("1", "tag-1"), 2);
        storage.saveTimeWheel(new TimeWheelMeta("2", "tag-2"), 3);
    }

    @AfterEach
    void close() {
        queue.close();
        repair.close();
    }

    private static CreateCommand message(String twId, long number, long deliverAt, String hash) {
        return new CreateCommand(
                MessageRef.of(twId, number),
                "test",
                "{}",
                "destination",
                new byte[0],
                null,
                START,
                deliverAt,
                hash,
                null);
    }

    private void acquire(String twId, long epoch) {
        repair.onAcquired(
                new Leadership(
                        twId,
                        new NodeEndpoint("node-1", "127.0.0.1", 9_080),
                        epoch,
                        TimeWheelLifecycle.ACTIVE),
                SwitchReason.PLANNED);
    }

    @Test
    void reportsEveryMessageThatMayExist() {
        List<IndexEntry> created = new ArrayList<>();
        StoragePlugin indexed = IndexedStorage.of(storage, index, created::add);
        assertEquals(
                CreateResult.Type.CREATED,
                indexed.create(message("1", 1, START + 5, "hash"), 1).type());
        // The entry of the existing message, not of the request.
        assertEquals(
                CreateResult.Type.DUPLICATE,
                indexed.create(message("1", 1, START + 6, "hash"), 1).type());
        assertEquals(
                List.of(new IndexEntry("1-1", START + 5), new IndexEntry("1-1", START + 5)),
                created);

        created.clear();
        assertEquals(
                CreateResult.Type.ID_CONFLICT,
                indexed.create(message("1", 1, START + 6, "other"), 1).type());
        storage.failNext(Operation.CREATE, Fault.UNAVAILABLE, 1);
        assertThrows(
                StorageUnavailableException.class,
                () -> indexed.create(message("1", 2, START + 7, null), 1));
        assertEquals(List.of(), created);

        storage.failNext(Operation.CREATE, Fault.TIMEOUT_APPLIED, 1);
        assertThrows(
                StorageTimeoutException.class,
                () -> indexed.create(message("1", 3, START + 8, null), 1));
        assertEquals(List.of(new IndexEntry("1-3", START + 8)), created);
        assertTrue(indexed.findState(MessageRef.of("1", 3)).isPresent());
        assertEquals(index, indexed.queries().orElseThrow());
    }

    @Test
    void writesInBatches() {
        for (int i = 1; i <= ListIndexQueue.MAX_BATCH + 1; i++) {
            queue.offer(new IndexEntry("1-" + i, START + i));
        }
        queue.start();
        TestNode.await(() -> index.batches.size() == 2);
        assertEquals(ListIndexQueue.MAX_BATCH, index.batches.get(0).size());
        assertEquals(1, index.batches.get(1).size());
        assertEquals(new IndexEntry("1-1", START + 1), index.written().getFirst());
    }

    @Test
    void triesAgainBeforeItGivesUp() throws InterruptedException {
        index.failures.set(3);
        queue.start();
        queue.offer(new IndexEntry("1-1", START));
        TestNode.await(() -> index.batches.size() == 1);
        assertEquals(4, index.calls.get());
        assertTrue(dropped.isEmpty());

        index.failures.set(4);
        queue.offer(new IndexEntry("2-1", START));
        assertEquals("2", dropped.take());
        assertEquals(8, index.calls.get());
        queue.offer(new IndexEntry("2-2", START));
        TestNode.await(() -> index.batches.size() == 2);
        assertEquals(List.of(new IndexEntry("2-2", START)), index.batches.getLast());
    }

    @Test
    void anUnexpectedFailureDoesNotEndTheWriting() throws InterruptedException {
        try (RecordedLogs logs = new RecordedLogs()) {
            index.failure = new IllegalStateException("a failure of the test");
            index.failures.set(4);
            queue.start();
            queue.offer(new IndexEntry("1-1", START));
            assertEquals("1", dropped.take());
            queue.offer(new IndexEntry("1-2", START));
            TestNode.await(() -> index.batches.size() == 1);
            assertEquals(1, logs.containing("failed unexpectedly").size());
        }
    }

    @Test
    void dropsMessagesInsteadOfWaiting() {
        for (int i = 1; i <= ListIndexQueue.CAPACITY; i++) {
            queue.offer(new IndexEntry("1-" + i, START));
        }
        assertTrue(dropped.isEmpty());
        queue.offer(new IndexEntry("2-1", START));
        assertEquals(List.of("2"), List.copyOf(dropped));
    }

    @Test
    void doesNotWaitForTheQueueWhenItIsClosed() throws InterruptedException {
        index.hangs = true;
        queue.start();
        queue.offer(new IndexEntry("1-1", START));
        index.hanging.await();
        queue.close();
        assertFalse(
                Thread.getAllStackTraces().keySet().stream()
                        .anyMatch(thread -> thread.getName().equals("dm-server-list-index")));
    }

    @Test
    void repairsAfterTakingOverAndEveryHour() {
        for (int i = 1; i <= ListIndexQueue.MAX_BATCH + 1; i++) {
            storage.create(message("1", i, START + i, null), 1);
        }
        storage.create(message("1", 9_999, START + 2 * HOUR, null), 1);
        storage.create(message("2", 1, START + 1, null), 1);
        acquire("1", 1);
        assertEquals(0, index.calls.get());
        repair.repairDue();
        assertEquals(2, index.batches.size());
        assertEquals(ListIndexQueue.MAX_BATCH + 1, index.written().size());
        assertTrue(index.written().contains(new IndexEntry("1-1", START + 1)));

        clock.advance(Duration.ofMillis(HOUR - 1));
        repair.repairDue();
        assertEquals(2, index.batches.size());
        clock.advance(Duration.ofMillis(1));
        repair.repairDue();
        assertEquals(List.of(new IndexEntry("1-9999", START + 2 * HOUR)), index.batches.get(2));
    }

    @Test
    void repairsSoonAfterMessagesWereDropped() {
        storage.create(message("1", 1, START + HOUR, null), 1);
        acquire("1", 1);
        repair.repairDue();
        repair.missing("1");
        repair.missing("2");
        clock.advance(Duration.ofMillis(MINUTE / 2));
        // Must not postpone it again and again.
        repair.missing("1");
        repair.repairDue();
        assertEquals(1, index.batches.size());
        clock.advance(Duration.ofMillis(MINUTE / 2));
        repair.repairDue();
        assertEquals(2, index.batches.size());
        clock.advance(Duration.ofMillis(MINUTE));
        repair.repairDue();
        assertEquals(2, index.batches.size());
    }

    @Test
    void repeatsAFailedRepairUntilItSucceeds() {
        storage.create(message("1", 1, START + HOUR, null), 1);
        acquire("1", 1);
        index.failures.set(1);
        repair.repairDue();
        storage.failNext(Operation.SCAN_PENDING, Fault.UNAVAILABLE, 1);
        clock.advance(Duration.ofMillis(MINUTE));
        repair.repairDue();
        index.failure = new IllegalStateException("a failure of the test");
        index.failures.set(1);
        clock.advance(Duration.ofMillis(MINUTE));
        repair.repairDue();
        assertEquals(2, index.calls.get());
        assertEquals(List.of(), index.written());

        clock.advance(Duration.ofMillis(MINUTE));
        repair.repairDue();
        assertEquals(1, index.written().size());
        clock.advance(Duration.ofMillis(MINUTE));
        repair.repairDue();
        assertEquals(1, index.written().size());
    }

    @Test
    void onlyRepairsWhatItLeads() {
        storage.create(message("1", 1, START + HOUR, null), 1);
        acquire("1", 2);
        // Belongs to an earlier epoch.
        repair.onLost("1", 1);
        repair.repairDue();
        assertEquals(1, index.batches.size());
        repair.onLost("1", 2);
        repair.missing("1");
        clock.advance(Duration.ofMillis(HOUR));
        repair.repairDue();
        assertEquals(1, index.batches.size());
    }

    @Test
    void repairsInItsOwnThread() {
        storage.create(message("1", 1, START + HOUR, null), 1);
        repair.start();
        acquire("1", 1);
        TestNode.await(() -> index.batches.size() == 1);
    }
}

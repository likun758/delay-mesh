// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.storageredis;

import static com.delaymesh.acceptance.storageredis.Messages.command;
import static com.delaymesh.acceptance.storageredis.Messages.failure;
import static com.delaymesh.acceptance.storageredis.Messages.lease;
import static com.delaymesh.acceptance.storageredis.Messages.ref;
import static com.delaymesh.acceptance.storageredis.Messages.retry;
import static com.delaymesh.acceptance.storageredis.Messages.success;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.delaymesh.spi.MessageRef;
import com.delaymesh.spi.storage.CreateResult;
import com.delaymesh.spi.storage.DeliveryLease;
import com.delaymesh.spi.storage.DeliveryOutcome;
import com.delaymesh.spi.storage.InflightEntry;
import com.delaymesh.spi.storage.StoragePlugin;
import com.delaymesh.spi.storage.StorageTimeoutException;
import com.delaymesh.spi.storage.StorageUnavailableException;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.NavigableSet;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentSkipListSet;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;

/** Check 7: many threads and two processes work on the same messages for a minute. */
class ConcurrencyTest {
    private static final int THREADS = 50;
    private static final int MESSAGES = 5_000;

    /** After so many steps, the threads leave the oldest message and add a new one. */
    private static final int STEPS_PER_MESSAGE = 50;

    /**
     * The storage waits for a second at most, and a computer that is shared can stand still for
     * longer. This test is about the keys, not about the time, and allows for one such pause.
     */
    private static final long MAX_PAUSE = 5_000;

    /** What the storage says when it got no answer. All other failures are errors. */
    private static final List<String> NO_ANSWER =
            List.of(
                    "Redis has not answered in time",
                    "the connection has failed",
                    "Redis is not connected");

    private final Set<String> ended = ConcurrentHashMap.newKeySet();
    private final AtomicLong steps = new AtomicLong();
    private final AtomicInteger created = new AtomicInteger();
    private final AtomicInteger attempts = new AtomicInteger();
    private final AtomicInteger recorded = new AtomicInteger();

    /** Messages of which it is unknown whether they have been created. */
    private final AtomicInteger perhapsCreated = new AtomicInteger();

    /** When there was no answer, in milliseconds. */
    private final NavigableSet<Long> withoutAnswer = new ConcurrentSkipListSet<>();

    @Test
    void theKeysStayConsistent() throws Exception {
        String cluster = RedisServers.newClusterName();
        try (RedisServers servers = RedisServers.standalone("redis:8.12.2");
                StoragePlugin one =
                        RedisServers.open(servers.config(), cluster, Clock.systemUTC());
                StoragePlugin two =
                        RedisServers.open(servers.config(), cluster, Clock.systemUTC());
                ExecutorService pool = Executors.newFixedThreadPool(THREADS)) {
            Messages.takeOver(one);
            long end = System.nanoTime() + Duration.ofMinutes(1).toNanos();
            List<Future<?>> workers = new ArrayList<>();
            for (int i = 0; i < THREADS; i++) {
                StoragePlugin storage = i % 2 == 0 ? one : two;
                workers.add(
                        pool.submit(() -> {
                            while (System.nanoTime() < end) {
                                stepOrPause(storage);
                            }
                        }));
            }
            for (Future<?> worker : workers) {
                worker.get();
            }
            if (!withoutAnswer.isEmpty()) {
                long pause = withoutAnswer.last() - withoutAnswer.first();
                System.out.println("Redis did not answer for a while, seen for " + pause + " ms");
                assertTrue(pause <= MAX_PAUSE, () -> "no answer again after " + pause + " ms");
                // Redis may still have to execute what nobody waits for any more.
                Waiting.sleep(3_000);
            }
            Map<String, Integer> counts = Consistency.check(servers.commands(0), cluster);
            int found = counts.values().stream().mapToInt(i -> i).sum();
            assertTrue(
                    found >= created.get() && found <= created.get() + perhapsCreated.get(),
                    () ->
                            "%d messages, created: %s, unknown: %s"
                                    .formatted(found, created, perhapsCreated));
            assertEquals(
                    5,
                    counts.size(),
                    () -> "not every status occurs after " + steps + " steps: " + counts);
            assertTrue(attempts.get() > 1_000, () -> "only " + attempts + " attempts");
            assertTrue(recorded.get() > 0 && recorded.get() < attempts.get());
        }
    }

    /**
     * One instance is slow, so that the message changes hands between any two of its requests. The
     * result of the slow one is either recorded before, or not at all.
     */
    @Test
    void aResultIsNotRecordedForTheNextAttempt() throws Exception {
        String cluster = RedisServers.newClusterName();
        try (RedisServers servers = RedisServers.standalone("redis:8.12.2");
                CuttingProxy proxy = new CuttingProxy(servers.port());
                StoragePlugin fast =
                        RedisServers.open(servers.config(), cluster, Clock.systemUTC());
                ExecutorService pool = Executors.newVirtualThreadPerTaskExecutor()) {
            Messages.takeOver(fast);
            Map<String, String> config = new HashMap<>(servers.config());
            config.put("nodes", "127.0.0.1:" + proxy.port());
            try (StoragePlugin slow = RedisServers.open(config, cluster, Clock.systemUTC())) {
                // Reads the metadata of the time wheel, so that only the operation follows.
                slow.currentEpoch("1");
                proxy.delay = 100;
                for (int i = 0; i < 20; i++) {
                    MessageRef ref = ref(MESSAGES + 1 + i);
                    long now = System.currentTimeMillis();
                    fast.create(command(ref, now), 1);
                    fast.claim(ref, new DeliveryLease("first", now), 1).orElseThrow();
                    Future<Boolean> recorded =
                            pool.submit(() -> slow.complete(success(ref, "first")));
                    Waiting.sleep(i * 20);
                    boolean recovered = fast.recover(ref, "first", 1);
                    if (recovered) {
                        fast.claim(ref, lease("second"), 1).orElseThrow();
                    }
                    assertEquals(!recovered, recorded.get(), "delay " + i * 20);
                }
            }
        }
    }

    private void stepOrPause(StoragePlugin storage) {
        try {
            step(storage);
        } catch (StorageUnavailableException | StorageTimeoutException e) {
            if (NO_ANSWER.stream().noneMatch(e.getMessage()::endsWith)) {
                throw e;
            }
            withoutAnswer.add(System.nanoTime() / 1_000_000);
            // The connection is being replaced.
            Waiting.sleep(50);
        }
    }

    private void step(StoragePlugin storage) {
        ThreadLocalRandom random = ThreadLocalRandom.current();
        // With the same messages all the time, a fast computer would bring all of them to an end.
        int oldest = (int) (steps.incrementAndGet() / STEPS_PER_MESSAGE);
        MessageRef ref = ref(oldest + random.nextInt(1, MESSAGES + 1));
        // Also other hours, so that the time buckets change.
        long due = System.currentTimeMillis() + random.nextInt(4) * Messages.HOUR;
        switch (random.nextInt(8)) {
            case 0, 1 -> create(storage, ref, due);
            case 2 -> {
                if (random.nextInt(10) == 0) {
                    storage.cancel(ref, 1);
                }
            }
            case 3 -> storage.redeliver(ref, 1);
            case 4 -> {
                for (InflightEntry entry :
                        storage.findInterrupted("1", System.currentTimeMillis(), 0, 5)) {
                    if (storage.recover(entry.ref(), entry.attemptId(), 1)) {
                        assertEndsOnce(entry.attemptId());
                    }
                }
            }
            default -> deliver(storage, ref, due);
        }
    }

    private void create(StoragePlugin storage, MessageRef ref, long due) {
        try {
            if (storage.create(command(ref, due), 1).type() == CreateResult.Type.CREATED) {
                created.incrementAndGet();
            }
        } catch (StorageTimeoutException e) {
            perhapsCreated.incrementAndGet();
            throw e;
        }
    }

    private void deliver(StoragePlugin storage, MessageRef ref, long due) {
        int number = attempts.incrementAndGet();
        String attempt = "attempt-" + number;
        // Some leases expire during the delivery, so that another thread recovers it. A few last
        // longer than the test.
        boolean lost = number % 500 == 0;
        long lease = System.currentTimeMillis() + (lost ? 600_000 : number % 3);
        if (storage.claim(ref, new DeliveryLease(attempt, lease), 1).isEmpty()) {
            return;
        }
        if (lost || number % 7 == 0) {
            return;
        }
        DeliveryOutcome outcome =
                switch (number % 10) {
                    case 0 -> success(ref, attempt);
                    case 1, 2, 3 -> failure(ref, attempt);
                    default -> retry(ref, attempt, due);
                };
        if (storage.complete(outcome)) {
            recorded.incrementAndGet();
            assertEndsOnce(attempt);
        }
    }

    /** Otherwise the result was recorded for the attempt of another thread. */
    private void assertEndsOnce(String attempt) {
        assertTrue(ended.add(attempt), () -> attempt + " was recovered and has a result");
    }
}

// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.storage.redis;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.delaymesh.spi.storage.StaleEpochException;
import com.delaymesh.spi.storage.StorageUnavailableException;
import com.delaymesh.testsupport.MutableClock;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(30)
class TimeWheelDirectoryTest {
    private final Map<String, String> meta = new ConcurrentHashMap<>();
    private final MutableClock clock = new MutableClock(Instant.ofEpochSecond(1_000));
    private final RedisKeys keys = new RedisKeys("c");
    private final AtomicInteger loads = new AtomicInteger();
    private volatile RuntimeException failure;

    private final TimeWheelDirectory directory = new TimeWheelDirectory(keys, clock, this::load);

    private Map<String, String> load() {
        loads.incrementAndGet();
        if (failure != null) {
            throw failure;
        }
        return Map.copyOf(meta);
    }

    @Test
    void readsTheMetadataOnce() {
        meta.put("1", "a");
        for (int i = 0; i < 3; i++) {
            assertEquals(Optional.of(keys.wheel("a")), directory.find("1"));
        }
        assertEquals(1, loads.get());
    }

    @Test
    void looksForUnknownTimeWheelsOncePerSecond() {
        assertEquals(Optional.empty(), directory.find("1"));
        meta.put("1", "a");
        clock.advance(Duration.ofMillis(999));
        assertEquals(Optional.empty(), directory.find("1"));
        assertEquals(Optional.empty(), directory.find("2"));
        assertEquals(1, loads.get());
        clock.advance(Duration.ofMillis(1));
        assertTrue(directory.find("1").isPresent());
        assertEquals(2, loads.get());
    }

    @Test
    void readsAgainAfterTheClockWasSetBack() {
        directory.find("1");
        meta.put("1", "a");
        clock.set(Instant.ofEpochSecond(500));
        assertTrue(directory.find("1").isPresent());
    }

    @Test
    void aFailureIsNotAMissingTimeWheelAndDoesNotCount() {
        meta.put("1", "a");
        failure = new StorageUnavailableException("simulated", null);
        assertSame(
                failure,
                assertThrows(StorageUnavailableException.class, () -> directory.find("1")));
        failure = null;
        assertTrue(directory.find("1").isPresent());
    }

    @Test
    void anElectionAlwaysReads() {
        directory.find("1");
        StaleEpochException e =
                assertThrows(StaleEpochException.class, () -> directory.requireLatest("1", 1));
        assertTrue(e.isClosed());
        meta.put("1", "a");
        assertEquals(keys.wheel("a"), directory.requireLatest("1", 1));
        directory.requireLatest("1", 1);
        assertEquals(3, loads.get());
    }

    @Test
    void writesToUnknownTimeWheelsAreStale() {
        assertTrue(
                assertThrows(StaleEpochException.class, () -> directory.require("1", 1))
                        .isClosed());
        directory.add("1", "a");
        assertEquals(keys.wheel("a"), directory.require("1", 1));
        directory.remove("1");
        assertEquals(Optional.empty(), directory.find("1"));
    }

    @Test
    void threadsShareAReload() throws Exception {
        meta.put("1", "a");
        assertTrue(findWhileAnotherThreadReads().get().isPresent());
        assertEquals(1, loads.get());
    }

    @Test
    void threadsShareAFailure() throws Exception {
        failure = new StorageUnavailableException("simulated", null);
        CompletableFuture<?> waiting = findWhileAnotherThreadReads();
        assertSame(failure, assertThrows(ExecutionException.class, () -> waiting.get()).getCause());
        assertEquals(1, loads.get());
    }

    /** Returns the result of the thread that waits for the other one. */
    private CompletableFuture<Optional<RedisKeys.Wheel>> findWhileAnotherThreadReads()
            throws Exception {
        CountDownLatch started = new CountDownLatch(1);
        CountDownLatch end = new CountDownLatch(1);
        TimeWheelDirectory slow =
                new TimeWheelDirectory(
                        keys,
                        clock,
                        () -> {
                            started.countDown();
                            try {
                                assertTrue(end.await(10, TimeUnit.SECONDS));
                            } catch (InterruptedException e) {
                                throw new AssertionError(e);
                            }
                            return load();
                        });
        Thread reader = Thread.ofVirtual().unstarted(() -> slow.find("1"));
        reader.setUncaughtExceptionHandler((thread, e) -> assertSame(failure, e));
        reader.start();
        assertTrue(started.await(10, TimeUnit.SECONDS));
        CompletableFuture<Optional<RedisKeys.Wheel>> result = new CompletableFuture<>();
        Thread waiting =
                Thread.ofPlatform()
                        .daemon()
                        .start(() -> {
                            try {
                                result.complete(slow.find("1"));
                            } catch (RuntimeException e) {
                                result.completeExceptionally(e);
                            }
                        });
        while (waiting.getState() != Thread.State.WAITING) {
            Thread.onSpinWait();
        }
        end.countDown();
        return result;
    }
}

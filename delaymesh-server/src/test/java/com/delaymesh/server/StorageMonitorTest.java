// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.server;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.delaymesh.spi.storage.StoragePlugin;
import com.delaymesh.spi.storage.StorageUnavailableException;
import com.delaymesh.testsupport.InMemoryStoragePlugin;
import com.delaymesh.testsupport.InMemoryStoragePlugin.Fault;
import com.delaymesh.testsupport.InMemoryStoragePlugin.Operation;
import java.lang.reflect.Proxy;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

class StorageMonitorTest {
    private final InMemoryStoragePlugin storage = new InMemoryStoragePlugin();
    private final StorageMonitor monitor = new StorageMonitor(storage);
    private final List<Boolean> reported = new ArrayList<>();

    @AfterEach
    void close() {
        monitor.close();
    }

    private void check(int times) {
        for (int i = 0; i < times; i++) {
            monitor.check(reported::add);
        }
    }

    @Test
    void reportsChanges() {
        check(2);
        assertEquals(List.of(true), reported);
        storage.failNext(Operation.LOAD_META, Fault.UNAVAILABLE, 3);
        check(1);
        assertEquals(List.of(true), reported);
        check(2);
        assertEquals(List.of(true, false), reported);
        check(1);
        assertEquals(List.of(true, false, true), reported);
    }

    @Test
    void oneFailureIsNotEnough() {
        check(1);
        storage.failNext(Operation.LOAD_META, Fault.UNAVAILABLE, 1);
        check(2);
        storage.failNext(Operation.LOAD_META, Fault.TIMEOUT_NOT_APPLIED, 1);
        check(2);
        assertEquals(List.of(true), reported);
    }

    @Test
    void reportsAStorageThatWasNeverAvailable() {
        storage.failNext(Operation.LOAD_META, Fault.UNAVAILABLE, 2);
        check(2);
        assertEquals(List.of(false), reported);
    }

    /**
     * Each check of a storage that hangs takes a second, which is the limit of the Redis storage.
     */
    @Test
    @Timeout(30)
    void checksWithoutAPauseWhenTheStorageHangs() throws InterruptedException {
        BlockingQueue<Long> begun = new LinkedBlockingQueue<>();
        CountDownLatch never = new CountDownLatch(1);
        AtomicInteger running = new AtomicInteger();
        AtomicBoolean overlapped = new AtomicBoolean();
        StoragePlugin hanging =
                (StoragePlugin)
                        Proxy.newProxyInstance(
                                getClass().getClassLoader(),
                                new Class<?>[] {StoragePlugin.class},
                                (proxy, method, arguments) -> {
                                    assertEquals("loadMeta", method.getName());
                                    if (running.incrementAndGet() > 1) {
                                        overlapped.set(true);
                                    }
                                    begun.add(System.nanoTime());
                                    assertFalse(never.await(1_100, TimeUnit.MILLISECONDS));
                                    running.decrementAndGet();
                                    throw new StorageUnavailableException("hangs", null);
                                });
        try (StorageMonitor started = new StorageMonitor(hanging)) {
            started.start(available -> {});
            long first = begun.take();
            begun.take();
            begun.take();
            Duration threeChecks = Duration.ofNanos(begun.take() - first);
            // It would be more than 6 seconds with a pause of a second after each check.
            assertTrue(threeChecks.compareTo(Duration.ofMillis(4_500)) < 0, "" + threeChecks);
            assertFalse(overlapped.get());
        }
    }
}

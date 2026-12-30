// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.sink.http;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.delaymesh.spi.DeliveryResult;
import java.net.InetAddress;
import java.net.UnknownHostException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.LockSupport;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

class NameResolverTest {
    private static final InetAddress ADDRESS = Addresses.parse("10.0.0.1");
    private static final Duration LONG = Duration.ofSeconds(60);

    private final AtomicInteger lookups = new AtomicInteger();
    private final Semaphore begun = new Semaphore(0);
    private final CountDownLatch released = new CountDownLatch(1);
    private final NameResolver resolver =
            new NameResolver(this::find, new TargetPolicy(null, false));

    @AfterEach
    void close() {
        released.countDown();
        resolver.close();
    }

    private InetAddress[] find(String name) throws UnknownHostException {
        lookups.incrementAndGet();
        begun.release();
        if (name.startsWith("slow")) {
            try {
                released.await();
            } catch (InterruptedException e) {
                throw new IllegalStateException(e);
            }
        }
        if (name.equals("unknown")) {
            throw new UnknownHostException(name);
        }
        return new InetAddress[] {
            name.equals("metadata") ? Addresses.parse("169.254.169.254") : ADDRESS
        };
    }

    private List<InetAddress> lookup(String name, Duration limit) throws UnknownHostException {
        resolver.setDeadline(System.nanoTime() + limit.toNanos());
        try {
            return resolver.lookup(name);
        } finally {
            resolver.clearDeadline();
        }
    }

    private DeliveryResult failure(String name, Duration limit) {
        return assertThrows(NameResolver.LookupFailedException.class, () -> lookup(name, limit))
                .result();
    }

    private void awaitBegun(int count) throws InterruptedException {
        assertTrue(begun.tryAcquire(count, 60, TimeUnit.SECONDS));
    }

    @Test
    void keepsNoAnswer() throws Exception {
        assertEquals(List.of(ADDRESS), lookup("a", LONG));
        assertEquals(List.of(ADDRESS), lookup("a", LONG));
        assertEquals(2, lookups.get());
    }

    @Test
    void reportsFailures() {
        assertSame(HttpResults.DNS_FAILED, failure("unknown", LONG));
        assertEquals("SINK_TARGET_NOT_ALLOWED", failure("metadata", LONG).errorCode());
    }

    @Test
    void aNameIsOnlyLookedUpOnceAtATime() throws Exception {
        try (ExecutorService threads = Executors.newVirtualThreadPerTaskExecutor()) {
            Future<List<InetAddress>> first = threads.submit(() -> lookup("slow", LONG));
            awaitBegun(1);
            for (int i = 0; i < 300; i++) {
                assertSame(HttpResults.TIMEOUT, failure("slow", Duration.ofMillis(1)));
            }
            released.countDown();
            assertEquals(List.of(ADDRESS), first.get(60, TimeUnit.SECONDS));
        }
        assertEquals(1, lookups.get());
    }

    @Test
    void theNumberOfLookupsIsLimited() throws Exception {
        try (ExecutorService threads = Executors.newVirtualThreadPerTaskExecutor()) {
            List<Future<List<InetAddress>>> slow = new ArrayList<>();
            for (int i = 0; i < NameResolver.MAX_LOOKUPS; i++) {
                String name = "slow" + i;
                slow.add(threads.submit(() -> lookup(name, LONG)));
            }
            awaitBegun(NameResolver.MAX_LOOKUPS);
            assertSame(HttpResults.DNS_FAILED, failure("a", LONG));
            // One that is running already needs no further thread.
            assertSame(HttpResults.TIMEOUT, failure("slow0", Duration.ofMillis(1)));
            released.countDown();
            for (Future<List<InetAddress>> result : slow) {
                assertEquals(List.of(ADDRESS), result.get(60, TimeUnit.SECONDS));
            }
        }
        // The name that was refused is not blocked. The threads may need a moment to be free.
        long end = System.nanoTime() + LONG.toNanos();
        while (true) {
            try {
                assertEquals(List.of(ADDRESS), lookup("a", LONG));
                return;
            } catch (NameResolver.LookupFailedException e) {
                assertTrue(System.nanoTime() < end, "still refused");
                LockSupport.parkNanos(1_000_000);
            }
        }
    }

    @Test
    void anInterruptedCallEnds() {
        Thread.currentThread().interrupt();
        assertSame(HttpResults.DNS_FAILED, failure("slow", LONG));
        assertTrue(Thread.interrupted());
    }
}

// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster.etcd;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

import io.grpc.Status;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/** The connections are never used, so they do not even look up the hosts. */
class ConnectionPoolTest {
    private static final List<String> ENDPOINTS = List.of("http://a:1", "http://b:1", "http://c:1");

    private final AtomicLong time = new AtomicLong(Long.MAX_VALUE - 1_000);
    private final List<List<String>> orders = new ArrayList<>();
    private final ExecutorService executor = Executors.newSingleThreadExecutor();
    private final ScheduledExecutorService timer = Executors.newScheduledThreadPool(1);
    private final ConnectionPool pool =
            new ConnectionPool(ENDPOINTS, this::connect, timer, time::get);

    @AfterEach
    void close() {
        pool.close();
        timer.shutdownNow();
        executor.shutdownNow();
    }

    private EtcdConnection connect(List<String> endpoints) {
        orders.add(endpoints);
        return new EtcdConnection(new EtcdConfig(endpoints, null, null), endpoints, executor);
    }

    private void breakCurrent() {
        pool.get().broken().complete(Status.UNAVAILABLE);
    }

    /** Checks that the next connection is made after this time, and not before. */
    private void assertDelay(Duration delay) {
        time.addAndGet(delay.toNanos() - 1);
        assertThrows(EtcdUnavailableException.class, pool::get);
        time.incrementAndGet();
        pool.get();
    }

    @Test
    void keepsAConnectionThatWorks() {
        EtcdConnection first = pool.get();
        assertSame(first, pool.get());
        first.broken().complete(Status.UNAVAILABLE);
        time.addAndGet(Duration.ofSeconds(1).toNanos());
        assertNotSame(first, pool.get());
    }

    @Test
    void startsWithTheNextEndpointEachTime() {
        for (int i = 0; i < 4; i++) {
            breakCurrent();
            time.addAndGet(Duration.ofSeconds(2).toNanos());
        }
        assertEquals(
                List.of(
                        ENDPOINTS,
                        List.of("http://b:1", "http://c:1", "http://a:1"),
                        List.of("http://c:1", "http://a:1", "http://b:1"),
                        ENDPOINTS),
                orders);
    }

    @Test
    void waitsLongerAfterEachFailure() {
        for (int millis : new int[] {200, 400, 800, 1_600, 2_000, 2_000}) {
            breakCurrent();
            assertDelay(Duration.ofMillis(millis));
        }
    }

    @Test
    void aClosedPoolHasNoConnections() {
        EtcdConnection connection = pool.get();
        pool.close();
        connection.broken().complete(Status.UNAVAILABLE);
        assertThrows(IllegalStateException.class, pool::get);
    }
}

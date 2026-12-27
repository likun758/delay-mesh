// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.etcdmetadata;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.delaymesh.cluster.etcd.Condition;
import com.delaymesh.cluster.etcd.EtcdException;
import com.delaymesh.cluster.etcd.EtcdStore;
import com.delaymesh.cluster.etcd.LeaseKeeper;
import com.delaymesh.cluster.etcd.Write;
import java.io.IOException;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** Checks 5 and 6: a lease lasts as long as its owner can renew it. */
class LeaseTest {
    private static final Duration TTL = Duration.ofSeconds(6);

    private final String cluster = EtcdServer.newClusterName();
    private final String prefix = EtcdServer.prefix(cluster);
    private final AtomicInteger lost = new AtomicInteger();
    private EtcdServer server;
    private TcpProxy proxy;
    private EtcdStore store;
    private EtcdStore renewals;
    private LeaseKeeper keeper;

    @BeforeEach
    void open() throws IOException {
        server = new EtcdServer(EtcdServer.LATEST);
        proxy = new TcpProxy(server.port());
        // With the same settings, which must not lead to the same client.
        store = EtcdServer.open(cluster, proxy.port());
        renewals = EtcdServer.open(cluster, proxy.port());
        keeper = LeaseKeeper.create(renewals, TTL, lost::incrementAndGet);
    }

    @AfterEach
    void close() throws IOException {
        keeper.close();
        renewals.close();
        store.close();
        proxy.close();
        server.close();
    }

    private void register(long lease) {
        assertTrue(
                store.commit(
                        List.of(new Condition.Absent("nodes/a")),
                        List.of(new Write.Put("nodes/a", "{}", lease))));
    }

    private boolean registered() {
        return server.read(prefix).containsKey("nodes/a");
    }

    @Test
    void isRenewedWhileTheOtherClientIsBusy() throws Exception {
        register(keeper.acquire());
        assertThrows(IllegalStateException.class, keeper::acquire);
        long end = System.nanoTime() + Duration.ofSeconds(30).toNanos();
        AtomicLong requests = new AtomicLong();
        try (ExecutorService pool = Executors.newVirtualThreadPerTaskExecutor()) {
            for (int i = 0; i < 200; i++) {
                String key = "x/" + i;
                pool.submit(() -> {
                    while (System.nanoTime() < end) {
                        try {
                            store.commit(
                                    List.of(new Condition.Unchanged(key, 1)),
                                    List.of(new Write.Put(key, "1", 0)));
                        } catch (EtcdException e) {
                            // Too busy, which is the purpose of this test.
                        }
                        requests.incrementAndGet();
                    }
                });
            }
            while (System.nanoTime() < end) {
                assertTrue(registered(), "the lease has expired");
                Waiting.sleep(500);
            }
        }
        assertEquals(0, lost.get());
        assertTrue(proxy.connections() >= 2, "both use the same connection");
        assertTrue(requests.get() > 5_000, () -> "only " + requests + " requests");
    }

    @Test
    void tellsWhenTheLeaseIsGone() {
        long lease = keeper.acquire();
        register(lease);
        server.revoke(lease);
        Waiting.until(Duration.ofSeconds(3), () -> lost.get() == 1, "the owner knows");
        Waiting.sleep(5_000);
        assertEquals(1, lost.get());

        long next = keeper.acquire();
        assertNotEquals(lease, next);
        register(next);
        Waiting.sleep(8_000);
        assertTrue(registered());
        server.revoke(next);
        Waiting.until(Duration.ofSeconds(3), () -> lost.get() == 2, "the owner knows again");
    }

    @Test
    void theOwnerMayAcquireTheNextLeaseImmediately() {
        AtomicLong next = new AtomicLong();
        LeaseKeeper[] own = new LeaseKeeper[1];
        try (LeaseKeeper other =
                LeaseKeeper.create(renewals, TTL, () -> next.set(own[0].acquire()))) {
            own[0] = other;
            server.revoke(other.acquire());
            Waiting.until(Duration.ofSeconds(4), () -> next.get() != 0, "the next lease");
            register(next.get());
            Waiting.sleep(8_000);
            assertTrue(registered());
        }
        assertFalse(registered());
    }

    /** Nobody can know whether the lease still exists. */
    @Test
    void doesNotReportALostConnection() {
        register(keeper.acquire());
        proxy.refuse(true);
        Waiting.sleep(1_000);
        proxy.refuse(false);
        Waiting.sleep(7_000);
        assertTrue(registered(), "not renewed after a short interruption");
        assertEquals(0, lost.get());

        proxy.silent = true;
        Waiting.sleep(12_000);
        assertFalse(registered());
        assertEquals(0, lost.get());
        proxy.silent = false;
        Waiting.until(Duration.ofSeconds(7), () -> lost.get() == 1, "the owner knows");
    }

    @Test
    void closingRevokesTheLease() {
        register(keeper.acquire());
        keeper.close();
        assertFalse(registered());
        keeper.close();
        Waiting.sleep(3_000);
        assertEquals(0, lost.get());
        assertThrows(IllegalStateException.class, keeper::acquire);
    }

    @Test
    void closesWithoutEtcd() {
        keeper.acquire();
        server.stop();
        long start = System.nanoTime();
        keeper.close();
        Duration time = Duration.ofNanos(System.nanoTime() - start);
        assertTrue(time.toMillis() < 6_000, () -> "took " + time);
        try (LeaseKeeper other = LeaseKeeper.create(renewals, TTL, lost::incrementAndGet)) {
            assertThrows(EtcdException.class, other::acquire);
        }
        assertEquals(0, lost.get());
    }
}

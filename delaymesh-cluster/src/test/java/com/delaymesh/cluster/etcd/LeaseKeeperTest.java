// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster.etcd;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

class LeaseKeeperTest {
    private static final Duration TTL = Duration.ofSeconds(6);

    private final InMemoryEtcd etcd = new InMemoryEtcd();
    private final InMemoryEtcdStore store = etcd.open();
    private final BlockingQueue<Long> next = new LinkedBlockingQueue<>();
    private final BlockingQueue<String> losses = new LinkedBlockingQueue<>();
    private final LeaseKeeper keeper = LeaseKeeper.create(store, TTL, () -> losses.add("lost"));

    @AfterEach
    void close() {
        keeper.close();
        store.close();
    }

    @Test
    void holdsOneLease() {
        long lease = keeper.acquire();
        assertTrue(etcd.hasLease(lease));
        assertThrows(IllegalStateException.class, keeper::acquire);
        keeper.close();
        keeper.close();
        assertFalse(etcd.hasLease(lease));
        assertThrows(IllegalStateException.class, keeper::acquire);
        assertTrue(losses.isEmpty());
    }

    @Test
    void canTryAgainAfterAFailure() {
        store.setConnected(false);
        assertThrows(EtcdUnavailableException.class, keeper::acquire);
        store.setConnected(true);
        assertTrue(etcd.hasLease(keeper.acquire()));
    }

    @Test
    void reportsALossOnceAndOnlyWhenItIsCertain() throws Exception {
        long lease = keeper.acquire();
        etcd.endLease(lease);
        store.setConnected(false);
        // Longer than one renewal.
        assertNull(losses.poll(2_500, TimeUnit.MILLISECONDS));
        store.setConnected(true);
        assertNotNull(losses.poll(3, TimeUnit.SECONDS));
        assertNotEquals(lease, keeper.acquire());
        assertNull(losses.poll(2_500, TimeUnit.MILLISECONDS));
    }

    @Test
    void anErrorDoesNotEndTheRenewals() throws Exception {
        CountDownLatch failed = new CountDownLatch(1);
        EtcdStore broken =
                new DelegatingStore(store) {
                    @Override
                    public boolean keepAlive(long leaseId) {
                        if (failed.getCount() > 0) {
                            failed.countDown();
                            throw new AssertionError("a broken store");
                        }
                        return super.keepAlive(leaseId);
                    }
                };
        try (LeaseKeeper other = LeaseKeeper.create(broken, TTL, () -> losses.add("lost"))) {
            etcd.endLease(other.acquire());
            assertTrue(failed.await(3, TimeUnit.SECONDS));
            assertNotNull(losses.poll(3, TimeUnit.SECONDS), "there are no more renewals");
        }
    }

    @Test
    void theOwnerMayAcquireAnotherLeaseAtOnce() throws Exception {
        LeaseKeeper[] own = new LeaseKeeper[1];
        try (LeaseKeeper other = LeaseKeeper.create(store, TTL, () -> next.add(own[0].acquire()))) {
            own[0] = other;
            etcd.endLease(other.acquire());
            Long second = next.poll(3, TimeUnit.SECONDS);
            assertNotNull(second);
            etcd.endLease(second);
            assertNotNull(next.poll(3, TimeUnit.SECONDS), "the second lease is not renewed");
        }
    }

    @Test
    void theOwnerMayCloseTheKeeper() throws Exception {
        LeaseKeeper[] own = new LeaseKeeper[1];
        own[0] =
                LeaseKeeper.create(
                        store,
                        TTL,
                        () -> {
                            own[0].close();
                            losses.add("closed");
                        });
        etcd.endLease(own[0].acquire());
        assertEquals("closed", losses.poll(4, TimeUnit.SECONDS));
    }

    @Test
    void aLeaseHasToOutliveTheNextRenewal() {
        assertThrows(
                IllegalArgumentException.class,
                () -> LeaseKeeper.create(store, Duration.ofSeconds(2), () -> {}));
    }
}

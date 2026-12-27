// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster.etcd;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

/** What happens when the connection does not work. */
@Testcontainers
class ConnectionIT {
    @Container private static final EtcdContainer ETCD = new EtcdContainer(EtcdContainer.LATEST);

    private final String cluster = EtcdContainer.newClusterName();
    private final RecordingListener listener = new RecordingListener();
    private EtcdStore direct;
    private TcpProxy proxy;
    private EtcdStore store;

    @BeforeEach
    void open() throws Exception {
        direct = EtcdContainer.open(cluster, ETCD.port());
        proxy = new TcpProxy(ETCD.port());
        store = EtcdContainer.open(cluster, proxy.port());
    }

    @AfterEach
    void close() throws Exception {
        store.close();
        proxy.close();
        direct.close();
    }

    private static boolean create(EtcdStore store, String key) {
        return store.commit(
                List.of(new Condition.Absent(key)), List.of(new Write.Put(key, "1", 0)));
    }

    private static void delete(EtcdStore store, String key) {
        long revision = store.readAll().entries().get(key).modRevision();
        assertTrue(
                store.commit(
                        List.of(new Condition.Unchanged(key, revision)),
                        List.of(new Write.Delete(key))));
    }

    /** Interrupts the connection in one of several ways, and checks how the mirror gets over it. */
    private void interrupt(Runnable begin, Runnable end) throws Exception {
        create(direct, "deleted");
        try (EtcdMirror mirror = EtcdMirror.create(store)) {
            mirror.start();
            mirror.addListener(listener);
            EtcdSnapshot before = listener.next().current();
            begin.run();
            RecordingListener.Update update = listener.next();
            assertEquals(new RecordingListener.Update(before, Set.of(), false), update);
            delete(direct, "deleted");
            create(direct, "new");
            assertEquals(before, mirror.current());
            end.run();
            update = listener.next();
            assertTrue(update.connected());
            assertEquals(Set.of("deleted", "new"), update.changedKeys());
            assertEquals(direct.readAll(), update.current());
            create(direct, "later");
            assertEquals(Set.of("later"), listener.next().changedKeys());
        }
    }

    @Test
    void aMirrorRecoversFromAClosedConnection() throws Exception {
        interrupt(
                () -> {
                    proxy.refuse = true;
                    proxy.closeConnections();
                },
                () -> proxy.refuse = false);
    }

    @Test
    void aMirrorRecoversFromASilentConnection() throws Exception {
        interrupt(
                () -> proxy.silent = true,
                () -> {
                    proxy.silent = false;
                    proxy.closeConnections();
                });
    }

    @Test
    void usesTheNextEndpointIfOneIsSilent() throws Exception {
        try (EtcdStore several = EtcdContainer.open(cluster, proxy.port(), ETCD.port());
                EtcdMirror mirror = EtcdMirror.create(several)) {
            mirror.start();
            mirror.addListener(listener);
            listener.next();
            proxy.silent = true;
            assertFalse(listener.next().connected());
            assertTrue(listener.next().connected());
            create(direct, "new");
            assertEquals(Set.of("new"), listener.next().changedKeys());
        }
    }

    /** While one endpoint is silent and the other one refuses, every attempt takes long. */
    @Test
    void recoversInTimeWhenOneOfTwoEndpointsIsBack() throws Exception {
        try (TcpProxy other = new TcpProxy(ETCD.port());
                EtcdStore several = EtcdContainer.open(cluster, proxy.port(), other.port());
                EtcdMirror mirror = EtcdMirror.create(several)) {
            mirror.start();
            mirror.addListener(listener);
            listener.next();
            other.refuse = true;
            proxy.silent = true;
            assertFalse(listener.next().connected());
            // Each time an attempt begins with the endpoint that refuses. After three of them, the
            // delays have reached their maximum. Being back right after this is the worst moment.
            assertTrue(other.refused.tryAcquire(3, 30, TimeUnit.SECONDS));
            other.refuse = false;
            long start = System.nanoTime();
            assertTrue(listener.next().connected());
            Duration time = Duration.ofNanos(System.nanoTime() - start);
            assertTrue(time.toMillis() < 5_000, () -> "took " + time);
        }
    }

    /** The threads that start the calls are busy until the caller has given up. */
    @Test
    void nothingIsSentAfterTheCallerHasGivenUp() throws Exception {
        CountDownLatch release = new CountDownLatch(1);
        CallStarter starter = new CallStarter();
        EtcdConfig config = new EtcdConfig(List.of("http://127.0.0.1:" + proxy.port()), null, null);
        try (EtcdStore busy = new JetcdStore(config, cluster, starter)) {
            for (int i = 0; i < starter.getMaximumPoolSize(); i++) {
                starter.submit(() -> release.await(30, TimeUnit.SECONDS));
            }
            assertThrows(EtcdTimeoutException.class, () -> create(busy, "a"));
            release.countDown();
            // Is started after the write, and shows that the client still works.
            assertEquals(Set.of(), busy.readAll().entries().keySet());
            assertTrue(create(busy, "b"));
            assertEquals(Set.of("b"), direct.readAll().entries().keySet());
        }
    }

    @Test
    void aLostResponseLeavesTheResultUnknown() {
        store.readAll();
        proxy.dropResponses = true;
        assertThrows(EtcdTimeoutException.class, () -> create(store, "a"));
        assertEquals(Set.of("a"), direct.readAll().entries().keySet());
    }

    @Test
    void withoutAConnectionNothingIsSent() {
        proxy.refuse = true;
        assertThrows(EtcdUnavailableException.class, () -> create(store, "a"));
        // It is too early for another connection.
        assertThrows(EtcdUnavailableException.class, () -> create(store, "a"));
    }

    @Test
    void theLeaseSurvivesAShortInterruption() throws Exception {
        CountDownLatch lost = new CountDownLatch(1);
        try (LeaseKeeper keeper =
                LeaseKeeper.create(store, Duration.ofSeconds(6), lost::countDown)) {
            long lease = keeper.acquire();
            assertTrue(
                    direct.commit(
                            List.of(new Condition.Absent("a")),
                            List.of(new Write.Put("a", "1", lease))));
            proxy.closeConnections();
            // Longer than the lease.
            assertFalse(lost.await(8, TimeUnit.SECONDS));
            assertEquals(Set.of("a"), direct.readAll().entries().keySet());
            direct.revoke(lease);
            assertTrue(lost.await(3, TimeUnit.SECONDS));
        }
    }

    /** After ETCD was restored from a backup, the watch would wait for a very long time. */
    @Test
    void aWatchFromAFarRevisionEnds() throws Exception {
        RecordingWatchHandler handler = new RecordingWatchHandler();
        store.watch(direct.readAll().revision() + 1_000_000, handler);
        assertEquals(RecordingWatchHandler.Call.END, handler.next());
    }
}

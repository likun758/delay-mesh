// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster.etcd;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

class EtcdMirrorTest {
    private static final String RING = "{\"version\":1,\"tw_ids\":[]}";

    private final InMemoryEtcd etcd = new InMemoryEtcd();
    private final InMemoryEtcdStore store = etcd.open();
    private final EtcdMirror mirror = EtcdMirror.create(store);
    private final RecordingListener listener = new RecordingListener();

    @AfterEach
    void close() {
        mirror.close();
        store.close();
    }

    private void startWithListener() throws InterruptedException {
        mirror.start();
        mirror.addListener(listener);
        listener.next();
    }

    @Test
    void isEmptyBeforeTheStart() throws Exception {
        etcd.put("a", "1");
        assertEquals(new EtcdSnapshot(0, Map.of()), mirror.current());
        assertFalse(mirror.connected());
        mirror.addListener(listener);
        assertEquals(
                new RecordingListener.Update(mirror.current(), Set.of(), false), listener.next());
        mirror.start();
        mirror.start();
        assertTrue(mirror.connected());
        assertEquals(
                new RecordingListener.Update(etcd.snapshot(), Set.of("a"), true), listener.next());
    }

    @Test
    void followsEveryChange() throws Exception {
        etcd.put("a", "1");
        startWithListener();
        etcd.put("b", "1");
        RecordingListener.Update update = listener.next();
        assertEquals(etcd.snapshot(), update.current());
        assertEquals(Set.of("b"), update.changedKeys());
        etcd.delete("a");
        update = listener.next();
        assertEquals(etcd.snapshot(), update.current());
        assertEquals(Set.of("a"), update.changedKeys());
    }

    /** What happens after the read and before the watch must not be lost. */
    @Test
    void seesAChangeBetweenReadingAndWatching() throws Exception {
        EtcdStore changing =
                new DelegatingStore(store) {
                    @Override
                    public EtcdSnapshot readAll() {
                        EtcdSnapshot read = super.readAll();
                        etcd.put("a", "2");
                        return read;
                    }
                };
        etcd.put("a", "1");
        try (EtcdMirror other = EtcdMirror.create(changing)) {
            other.addListener(listener);
            other.start();
            listener.next(update -> update.connected() && update.value("a").equals("2"));
        }
    }

    @Test
    void keepsTheContentWithoutAConnection() throws Exception {
        etcd.put("deleted", "1");
        etcd.put("changed", "1");
        etcd.put("created-again", "1");
        etcd.put("same", "1");
        startWithListener();
        EtcdSnapshot before = mirror.current();
        assertEquals(1, mirror.connections());
        store.setConnected(false);
        assertEquals(new RecordingListener.Update(before, Set.of(), false), listener.next());
        etcd.delete("deleted");
        etcd.put("changed", "2");
        etcd.delete("created-again");
        etcd.put("created-again", "1");
        etcd.put("new", "1");
        assertEquals(before, mirror.current());
        assertFalse(mirror.connected());
        assertEquals(1, mirror.connections());

        store.setConnected(true);
        assertEquals(
                new RecordingListener.Update(
                        etcd.snapshot(),
                        Set.of("deleted", "changed", "created-again", "new"),
                        true),
                listener.next());
        etcd.put("later", "1");
        assertEquals(Set.of("later"), listener.next().changedKeys());
        assertEquals(2, mirror.connections());
    }

    @Test
    void acceptsAnOlderEtcd() throws Exception {
        etcd.put("a", "1");
        etcd.put("b", "1");
        InMemoryEtcd backup = new InMemoryEtcd();
        backup.put("a", "0");
        InMemoryEtcdStore restored = backup.open();
        CompletableFuture<EtcdStore> current = new CompletableFuture<>();
        EtcdStore switching =
                new DelegatingStore(store) {
                    @Override
                    EtcdStore target() {
                        return current.getNow(store);
                    }
                };
        try (EtcdMirror other = EtcdMirror.create(switching)) {
            other.start();
            other.addListener(listener);
            listener.next();
            current.complete(restored);
            store.setConnected(false);
            RecordingListener.Update update = listener.next(RecordingListener.Update::connected);
            assertEquals(backup.snapshot(), update.current());
            assertEquals(Set.of("a", "b"), update.changedKeys());
        }
        restored.close();
    }

    /** A watch from a later revision would wait until the older ETCD gets there. */
    @Test
    void acceptsAnOlderEtcdBetweenReadingAndWatching() throws Exception {
        etcd.put("a", "1");
        etcd.put("b", "1");
        InMemoryEtcd backup = new InMemoryEtcd();
        backup.put("a", "0");
        InMemoryEtcdStore restored = backup.open();
        EtcdStore switching =
                new DelegatingStore(store) {
                    private boolean read;

                    @Override
                    EtcdStore target() {
                        return read ? restored : store;
                    }

                    @Override
                    public EtcdSnapshot readAll() {
                        EtcdSnapshot result = super.readAll();
                        read = true;
                        return result;
                    }
                };
        try (EtcdMirror other = EtcdMirror.create(switching)) {
            other.addListener(listener);
            other.start();
            listener.next(
                    update -> update.connected() && update.current().equals(backup.snapshot()));
        }
        restored.close();
    }

    @Test
    void keepsTheLastValidContent() throws Exception {
        long valid = etcd.put(EtcdKeys.RING, RING);
        etcd.put(EtcdKeys.node("a"), "{");
        etcd.put("future/a", "{");
        startWithListener();
        assertEquals(Set.of("ring", "future/a"), mirror.current().entries().keySet());

        etcd.put(EtcdKeys.RING, "{}");
        etcd.put(EtcdKeys.CONTROLLER, "5");
        etcd.put(EtcdKeys.NEXT_TW_ID, "1.5");
        etcd.put(EtcdKeys.worker(1), "not JSON");
        etcd.put(EtcdKeys.timeWheel("1"), "[]");
        etcd.put("x", "1");
        EtcdEntry expected = new EtcdEntry(EtcdKeys.RING, RING, valid, valid);
        RecordingListener.Update update = listener.next();
        assertEquals(Set.of("x"), update.changedKeys());
        assertEquals(Set.of("ring", "future/a", "x"), update.current().entries().keySet());
        assertEquals(expected, update.current().entries().get("ring"));

        store.setConnected(false);
        store.setConnected(true);
        update = listener.next(RecordingListener.Update::connected);
        assertEquals(Set.of(), update.changedKeys());
        assertEquals(expected, update.current().entries().get("ring"));

        etcd.put(EtcdKeys.CONTROLLER, "\"node-1\"");
        etcd.put(EtcdKeys.NEXT_TW_ID, "5");
        etcd.put(EtcdKeys.worker(1), "\"node-1\"");
        etcd.delete(EtcdKeys.RING);
        update = listener.next(u -> !u.current().entries().containsKey("ring"));
        assertEquals(
                Set.of("controller", "config/next_tw_id", "workers/1", "future/a", "x"),
                update.current().entries().keySet());
    }

    @Test
    void combinesChangesForASlowListener() throws Exception {
        CountDownLatch called = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        RecordingListener slow =
                new RecordingListener() {
                    @Override
                    public void onUpdate(
                            EtcdSnapshot current, Set<String> changedKeys, boolean connected) {
                        super.onUpdate(current, changedKeys, connected);
                        called.countDown();
                        try {
                            release.await();
                        } catch (InterruptedException e) {
                            throw new IllegalStateException(e);
                        }
                    }
                };
        mirror.start();
        mirror.addListener(slow);
        assertTrue(called.await(10, TimeUnit.SECONDS));
        mirror.addListener((current, changedKeys, connected) -> {
            throw new IllegalStateException("a broken listener");
        });
        mirror.addListener(listener);
        Set<String> all = new HashSet<>();
        for (int i = 0; i < 20; i++) {
            etcd.put("k" + i, "1");
            all.add("k" + i);
        }
        listener.next(update -> update.current().equals(etcd.snapshot()));
        slow.next();
        assertTrue(slow.isEmpty());
        release.countDown();
        assertEquals(new RecordingListener.Update(etcd.snapshot(), all, true), slow.next());
    }

    @Test
    void waitsForEtcd() throws Exception {
        store.setConnected(false);
        CompletableFuture<Void> started = CompletableFuture.runAsync(mirror::start);
        InMemoryEtcdStore distant = etcd.open();
        distant.setConnected(false);
        CountDownLatch tried = new CountDownLatch(2);
        EtcdMirror other =
                EtcdMirror.create(
                        new DelegatingStore(distant) {
                            @Override
                            public EtcdSnapshot readAll() {
                                tried.countDown();
                                return super.readAll();
                            }
                        });
        CompletableFuture<Void> closed = CompletableFuture.runAsync(other::start);
        assertTrue(tried.await(10, TimeUnit.SECONDS), "it does not try again");
        other.close();
        ExecutionException e =
                assertThrows(ExecutionException.class, () -> closed.get(5, TimeUnit.SECONDS));
        assertInstanceOf(IllegalStateException.class, e.getCause());

        assertFalse(started.isDone());
        store.setConnected(true);
        started.get(5, TimeUnit.SECONDS);
        assertTrue(mirror.connected());
    }

    @Test
    void isSilentAfterItIsClosed() throws Exception {
        startWithListener();
        mirror.close();
        // While it is closing, it may still say that the connection is lost.
        listener.clear();
        mirror.close();
        assertFalse(mirror.connected());
        assertThrows(IllegalStateException.class, mirror::start);
        assertThrows(IllegalStateException.class, () -> mirror.addListener(listener));
        etcd.put("a", "1");
        assertTrue(listener.isEmpty());
        assertEquals(1, store.readAll().entries().size());
    }

    @Test
    void aListenerMayCloseTheMirror() throws Exception {
        CountDownLatch closed = new CountDownLatch(1);
        mirror.start();
        mirror.addListener((current, changedKeys, connected) -> {
            mirror.close();
            closed.countDown();
        });
        assertTrue(closed.await(3, TimeUnit.SECONDS));
    }

    /** The time of a slow attempt counts, so that ETCD is found again soon after it is back. */
    @Test
    void doesNotWaitAgainAfterASlowAttempt() throws Exception {
        BlockingQueue<Long> starts = new LinkedBlockingQueue<>();
        CountDownLatch never = new CountDownLatch(1);
        EtcdStore failing =
                new DelegatingStore(store) {
                    private int attempts;

                    @Override
                    public EtcdSnapshot readAll() {
                        starts.add(System.nanoTime());
                        attempts++;
                        if (attempts > 5) {
                            // As long as an operation of ETCD may take.
                            await(never, EtcdLimits.OPERATION_TIMEOUT);
                        }
                        throw new EtcdTimeoutException("a test", null);
                    }
                };
        CompletableFuture<Void> start;
        try (EtcdMirror other = EtcdMirror.create(failing)) {
            start = CompletableFuture.runAsync(other::start);
            long[] times = new long[7];
            for (int i = 0; i < times.length; i++) {
                Long time = starts.poll(10, TimeUnit.SECONDS);
                assertNotNull(time, "it does not try again");
                times[i] = time;
            }
            Duration slow = Duration.ofNanos(times[6] - times[5]);
            assertTrue(slow.toMillis() < 3_000, () -> "waited " + slow);
            Duration fast = Duration.ofNanos(times[4] - times[3]);
            assertTrue(fast.toMillis() >= 1_600, () -> "waited only " + fast);
        }
        assertThrows(ExecutionException.class, () -> start.get(5, TimeUnit.SECONDS));
    }

    private static void await(CountDownLatch latch, Duration limit) {
        try {
            latch.await(limit.toMillis(), TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}

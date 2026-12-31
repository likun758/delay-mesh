// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.etcdmetadata;

import static com.delaymesh.acceptance.etcdmetadata.RecordingListener.values;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.delaymesh.cluster.etcd.EtcdEntry;
import com.delaymesh.cluster.etcd.EtcdMirror;
import com.delaymesh.cluster.etcd.EtcdSnapshot;
import com.delaymesh.cluster.etcd.EtcdStore;
import java.time.Duration;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** Check 8, and how a mirror tells its listeners about changes. */
class MirrorTest {
    private static final Duration LIMIT = Duration.ofSeconds(10);
    private static final String VALID =
            "{\"hash_tag\":\"tw1-0\",\"epoch\":1,\"status\":\"running\",\"lifecycle\":\"active\"}";

    private static EtcdServer server;

    private final String cluster = EtcdServer.newClusterName();
    private final String prefix = EtcdServer.prefix(cluster);
    private EtcdStore store;
    private EtcdMirror mirror;

    @BeforeAll
    static void startServer() {
        server = new EtcdServer(EtcdServer.LATEST);
    }

    @AfterAll
    static void stopServer() {
        server.close();
    }

    @BeforeEach
    void open() {
        store = server.open(cluster);
        mirror = EtcdMirror.create(store);
    }

    @AfterEach
    void close() {
        mirror.close();
        store.close();
    }

    private void waitFor(String key, String value) {
        Waiting.until(
                LIMIT, () -> value.equals(values(mirror.current()).get(key)), key + " = " + value);
    }

    @Test
    void followsTheChanges() {
        assertEquals(new EtcdSnapshot(0, Map.of()), mirror.current());
        assertFalse(mirror.connected());
        RecordingListener early = new RecordingListener();
        mirror.addListener(early);
        Waiting.until(LIMIT, () -> early.updates.size() == 1, "the first notification");
        assertEquals(new RecordingListener.Update(mirror.current(), Set.of(), false), early.last());

        server.put(prefix + "x/a", "1");
        long revision = server.put(prefix + "x/b", "1");
        mirror.start();
        assertTrue(mirror.connected());
        assertEquals(Map.of("x/a", "1", "x/b", "1"), values(mirror.current()));
        assertEquals(
                new EtcdEntry("x/b", "1", revision, revision),
                mirror.current().entries().get("x/b"));
        Waiting.until(LIMIT, () -> early.updates.size() == 2, "the first load");
        assertEquals(
                new RecordingListener.Update(mirror.current(), Set.of("x/a", "x/b"), true),
                early.last());

        RecordingListener late = new RecordingListener();
        mirror.addListener(late);
        Waiting.until(LIMIT, () -> late.updates.size() == 1, "the first notification");
        assertEquals(early.last(), late.last());

        long deleted = server.delete(prefix + "x/a");
        for (RecordingListener listener : Set.of(early, late)) {
            Waiting.until(
                    LIMIT, () -> listener.last().changedKeys().equals(Set.of("x/a")), "deletion");
            assertEquals(Set.of("x/b"), listener.last().current().entries().keySet());
            assertEquals(deleted, listener.last().current().revision());
            assertTrue(listener.last().connected());
        }
    }

    /** What changes between the first read and the start of the watch must not be lost. */
    @Test
    void missesNothingAtTheStart() throws Exception {
        AtomicBoolean done = new AtomicBoolean();
        CompletableFuture<Void> writer =
                CompletableFuture.runAsync(() -> {
                    for (int i = 1; !done.get(); i++) {
                        server.put(prefix + "x/" + i, "1");
                    }
                });
        try {
            for (int i = 0; i < 20; i++) {
                try (EtcdMirror other = EtcdMirror.create(store)) {
                    other.start();
                    long seen = other.current().revision();
                    Waiting.until(LIMIT, () -> other.current().revision() > seen + 5, "changes");
                    int size = other.current().entries().size();
                    Set<String> keys = other.current().entries().keySet();
                    for (int k = 1; k <= size; k++) {
                        int key = k;
                        assertTrue(keys.contains("x/" + key), () -> "without x/" + key);
                    }
                }
            }
        } finally {
            done.set(true);
        }
        writer.get(60, TimeUnit.SECONDS);
    }

    @Test
    void aSlowOrBrokenListenerDoesNotAffectOthers() {
        CountDownLatch release = new CountDownLatch(1);
        RecordingListener slow =
                new RecordingListener() {
                    @Override
                    public void onUpdate(
                            EtcdSnapshot current, Set<String> changedKeys, boolean connected) {
                        super.onUpdate(current, changedKeys, connected);
                        try {
                            release.await();
                        } catch (InterruptedException e) {
                            throw new IllegalStateException(e);
                        }
                    }
                };
        RecordingListener broken =
                new RecordingListener() {
                    @Override
                    public void onUpdate(
                            EtcdSnapshot current, Set<String> changedKeys, boolean connected) {
                        super.onUpdate(current, changedKeys, connected);
                        throw new IllegalStateException("a broken listener");
                    }
                };
        RecordingListener good = new RecordingListener();
        mirror.start();
        mirror.addListener(slow);
        mirror.addListener(broken);
        mirror.addListener(good);
        Set<String> all = new HashSet<>();
        for (int i = 0; i < 50; i++) {
            server.put(prefix + "x/" + i, "1");
            all.add("x/" + i);
        }
        server.delete(prefix + "x/0");
        // Not only their number: it is the same after the first 49 of them.
        Map<String, String> remaining = new HashMap<>();
        all.forEach(key -> remaining.put(key, "1"));
        remaining.remove("x/0");
        for (RecordingListener listener : Set.of(broken, good)) {
            Waiting.until(
                    LIMIT,
                    () -> values(listener.last().current()).equals(remaining),
                    "the latest state");
            Set<String> changed = new HashSet<>();
            listener.updates.forEach(update -> changed.addAll(update.changedKeys()));
            assertEquals(all, changed);
        }

        assertEquals(1, slow.updates.size());
        release.countDown();
        Waiting.until(
                LIMIT, () -> values(slow.last().current()).equals(remaining), "the latest state");
        Set<String> changed = new HashSet<>();
        slow.updates.forEach(update -> changed.addAll(update.changedKeys()));
        assertEquals(all, changed);
    }

    @Test
    void ignoresWhatItCannotRead() {
        String changed = VALID.replace("\"epoch\":1", "\"epoch\":2");
        long valid = server.put(prefix + "timewheels/1", VALID);
        server.put(prefix + "timewheels/2", "{broken");
        server.put(prefix + "future/1", "not JSON");
        mirror.start();
        RecordingListener listener = new RecordingListener();
        mirror.addListener(listener);
        assertEquals(
                Map.of("timewheels/1", VALID, "future/1", "not JSON"), values(mirror.current()));

        for (String key :
                Set.of("nodes/a", "workers/1", "controller", "ring", "config/next_tw_id")) {
            server.put(prefix + key, "{");
        }
        server.put(prefix + "ring", "[]");
        server.put(prefix + "config/next_tw_id", "\"5\"");
        server.put(prefix + "controller", "{}");
        server.put(prefix + "timewheels/1", VALID.replace("running", "unheard-of"));
        server.put(prefix + "timewheels/3", VALID);
        waitFor("timewheels/3", VALID);
        assertEquals(
                Set.of("timewheels/1", "timewheels/3", "future/1"),
                mirror.current().entries().keySet());
        // With its former revision, so that a write that relies on it fails.
        assertEquals(
                new EtcdEntry("timewheels/1", VALID, valid, valid),
                mirror.current().entries().get("timewheels/1"));

        server.put(prefix + "timewheels/1", changed);
        server.put(prefix + "controller", "\"node-1\"");
        server.put(prefix + "workers/1", "\"node-1\"");
        server.put(prefix + "config/next_tw_id", "5");
        server.put(prefix + "ring", "{\"version\":1,\"tw_ids\":[\"1\"]}");
        waitFor("ring", "{\"version\":1,\"tw_ids\":[\"1\"]}");
        assertEquals(changed, values(mirror.current()).get("timewheels/1"));
        assertEquals("\"node-1\"", values(mirror.current()).get("workers/1"));
        assertEquals("5", values(mirror.current()).get("config/next_tw_id"));
        server.put(prefix + "timewheels/1", "null");
        server.delete(prefix + "timewheels/1");
        Waiting.until(
                LIMIT,
                () -> !mirror.current().entries().containsKey("timewheels/1"),
                "an invalid entry can be deleted");
    }

    @Test
    void stopsNotifyingWhenItIsClosed() {
        mirror.start();
        RecordingListener listener = new RecordingListener();
        mirror.addListener(listener);
        Waiting.until(LIMIT, () -> listener.updates.size() == 1, "the first notification");
        mirror.close();
        mirror.close();
        int before = listener.updates.size();
        server.put(prefix + "x/a", "1");
        Waiting.sleep(1_000);
        assertEquals(before, listener.updates.size());
        // The store belongs to someone else.
        assertEquals(1, store.readAll().entries().size());
    }

    @Test
    void waitsForEtcdWhenItStarts() throws Exception {
        try (TcpProxy proxy = new TcpProxy(server.port())) {
            proxy.refuse(true);
            server.put(prefix + "x/a", "1");
            try (EtcdStore distant = EtcdServer.open(cluster, proxy.port());
                    EtcdMirror first = EtcdMirror.create(distant)) {
                EtcdMirror second = EtcdMirror.create(distant);
                CompletableFuture<Void> start = CompletableFuture.runAsync(first::start);
                CompletableFuture<Void> closed = CompletableFuture.runAsync(second::start);
                Waiting.sleep(3_000);
                assertFalse(start.isDone());
                assertFalse(first.connected());
                second.close();
                ExecutionException e =
                        assertThrows(
                                ExecutionException.class, () -> closed.get(5, TimeUnit.SECONDS));
                assertEquals(IllegalStateException.class, e.getCause().getClass());
                assertThrows(IllegalStateException.class, second::start);

                proxy.refuse(false);
                start.get(8, TimeUnit.SECONDS);
                assertTrue(first.connected());
                assertEquals(Map.of("x/a", "1"), values(first.current()));
            }
        }
    }
}

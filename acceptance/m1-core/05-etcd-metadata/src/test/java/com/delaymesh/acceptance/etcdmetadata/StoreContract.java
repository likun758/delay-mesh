// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.etcdmetadata;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.delaymesh.cluster.etcd.Condition;
import com.delaymesh.cluster.etcd.EtcdEntry;
import com.delaymesh.cluster.etcd.EtcdSnapshot;
import com.delaymesh.cluster.etcd.EtcdStore;
import com.delaymesh.cluster.etcd.EtcdUnavailableException;
import com.delaymesh.cluster.etcd.Write;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;

/** Checks 3 and 9, and the operations that the others are based on. */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
abstract class StoreContract {
    private static final Duration LIMIT = Duration.ofSeconds(10);
    private static final Duration TTL = Duration.ofSeconds(6);

    private final String version;
    private EtcdServer server;
    private String cluster;
    private String prefix;
    private EtcdStore store;

    StoreContract(String version) {
        this.version = version;
    }

    @BeforeAll
    void start() {
        server = new EtcdServer(version);
    }

    @AfterAll
    void stop() {
        server.close();
    }

    @BeforeEach
    void open() {
        cluster = EtcdServer.newClusterName();
        prefix = EtcdServer.prefix(cluster);
        store = server.open(cluster);
    }

    @AfterEach
    void close() {
        store.close();
    }

    private static Write put(String key, String value) {
        return new Write.Put(key, value, 0);
    }

    private boolean create(String key, String value) {
        return store.commit(List.of(new Condition.Absent(key)), List.of(put(key, value)));
    }

    @Test
    void readsTheKeysOfThisClusterOnly() {
        assertEquals(Map.of(), store.readAll().entries());
        server.put("/delaymesh/" + cluster + "2/ring", "other");
        server.put("/delaymesh/" + cluster, "other");
        long first = server.put(prefix + "a/b", "1");
        long second = server.put(prefix + "c", "时间轮");
        server.put(prefix + "a/b", "2");
        long last = server.put("/other", "x");

        EtcdSnapshot snapshot = store.readAll();
        assertEquals(last, snapshot.revision());
        assertEquals(
                Map.of(
                        "a/b", new EtcdEntry("a/b", "2", first, second + 1),
                        "c", new EtcdEntry("c", "时间轮", second, second)),
                snapshot.entries());
    }

    @Test
    void writesOnlyIfAllConditionsHold() {
        assertTrue(create("a", "1"));
        assertFalse(create("a", "2"));
        EtcdEntry created = store.readAll().entries().get("a");
        assertEquals("1", created.value());

        long revision = created.modRevision();
        assertTrue(
                store.commit(
                        List.of(new Condition.Unchanged("a", revision), new Condition.Absent("b")),
                        List.of(put("a", "2"), put("b", "1"))));
        EtcdSnapshot before = store.readAll();
        assertEquals(revision + 1, before.entries().get("a").modRevision());
        assertEquals(revision + 1, before.entries().get("b").modRevision());

        // Only one of two conditions holds.
        List<Write> writes = List.of(put("a", "3"), new Write.Delete("b"));
        Condition.SameCreation same = new Condition.SameCreation("a", revision);
        assertFalse(store.commit(List.of(same, new Condition.Unchanged("a", revision)), writes));
        assertFalse(store.commit(List.of(same, new Condition.Absent("b")), writes));
        assertFalse(store.commit(List.of(new Condition.SameCreation("a", revision + 1)), writes));
        assertFalse(store.commit(List.of(new Condition.SameCreation("x", revision)), writes));
        assertFalse(store.commit(List.of(new Condition.Unchanged("x", revision)), writes));
        assertEquals(before, store.readAll());

        assertTrue(store.commit(List.of(same), writes));
        assertEquals(Map.of("a", "3"), server.read(prefix));
        // The key is not the same one after it has been created again.
        assertTrue(store.commit(List.of(same), List.of(new Write.Delete("a"))));
        assertTrue(create("a", "4"));
        assertFalse(store.commit(List.of(same), writes));
    }

    @Test
    void limitsTheSizeOfATransaction() {
        List<Condition> conditions = new ArrayList<>();
        List<Write> writes = new ArrayList<>();
        for (int i = 0; i < 128; i++) {
            conditions.add(new Condition.Absent("k" + i));
            writes.add(put("k" + i, "1"));
        }
        assertTrue(store.commit(conditions, writes));
        assertEquals(128, store.readAll().entries().size());

        List<Condition> one = List.of(new Condition.Absent("x"));
        writes.add(put("x", "1"));
        assertThrows(IllegalArgumentException.class, () -> store.commit(one, writes));
        conditions.add(one.getFirst());
        List<Write> write = List.of(put("x", "1"));
        assertThrows(IllegalArgumentException.class, () -> store.commit(conditions, write));
        assertThrows(IllegalArgumentException.class, () -> store.commit(List.of(), write));
        assertEquals(128, store.readAll().entries().size());
    }

    @Test
    void concurrentWritersDoNotOverwriteEachOther() throws Exception {
        assertTrue(create("counter", "0"));
        AtomicInteger succeeded = new AtomicInteger();
        AtomicInteger failed = new AtomicInteger();
        try (EtcdStore other = server.open(cluster);
                ExecutorService pool = Executors.newFixedThreadPool(20)) {
            List<Future<?>> workers = new ArrayList<>();
            for (int i = 0; i < 20; i++) {
                EtcdStore mine = i % 2 == 0 ? store : other;
                workers.add(
                        pool.submit(() -> {
                            for (int n = 0; n < 50; n++) {
                                EtcdEntry entry = mine.readAll().entries().get("counter");
                                int next = Integer.parseInt(entry.value()) + 1;
                                boolean written =
                                        mine.commit(
                                                List.of(
                                                        new Condition.Unchanged(
                                                                "counter", entry.modRevision())),
                                                List.of(put("counter", "" + next)));
                                (written ? succeeded : failed).incrementAndGet();
                            }
                        }));
            }
            for (Future<?> worker : workers) {
                worker.get();
            }
        }
        assertEquals("" + succeeded, server.read(prefix).get("counter"));
        assertTrue(failed.get() > 0, "no conflicts");
    }

    @Test
    void keysDisappearWithTheirLease() {
        long lease = store.grantLease(TTL);
        long other = store.grantLease(TTL);
        assertTrue(
                store.commit(
                        List.of(new Condition.Absent("n")),
                        List.of(new Write.Put("n", "1", lease), put("stays", "1"))));
        assertTrue(store.keepAlive(lease));
        store.revoke(lease);
        assertEquals(Map.of("stays", "1"), server.read(prefix));
        assertFalse(store.keepAlive(lease));
        assertThrows(
                EtcdUnavailableException.class,
                () ->
                        store.commit(
                                List.of(new Condition.Absent("n")),
                                List.of(new Write.Put("n", "1", lease))));

        assertTrue(
                store.commit(
                        List.of(new Condition.Absent("n")),
                        List.of(new Write.Put("n", "1", other))));
        // Longer than the lease.
        for (int i = 0; i < 5; i++) {
            Waiting.sleep(2_000);
            assertTrue(store.keepAlive(other));
        }
        assertEquals(Set.of("n", "stays"), server.read(prefix).keySet());
        Waiting.until(
                Duration.ofSeconds(15), () -> server.read(prefix).size() == 1, "lease expires");
        assertFalse(store.keepAlive(other));
    }

    @Test
    void watchesFromARevision() throws Exception {
        server.put(prefix + "a", "1");
        long from = server.put(prefix + "a", "2");
        server.put("/delaymesh/" + cluster + "2/a", "other");
        RecordingHandler handler = new RecordingHandler();
        AutoCloseable watch = store.watch(from, handler);
        assertTrue(
                store.commit(
                        List.of(new Condition.Absent("b")),
                        List.of(put("b", "1"), put("c", "1"), new Write.Delete("a"))));
        long last = server.put(prefix + "c", "2");
        Waiting.until(LIMIT, () -> handler.changes.size() == 3, "three changes");

        assertEquals(
                List.of(from, last - 1, last),
                handler.changes.stream().map(RecordingHandler.Change::revision).toList());
        RecordingHandler.Change first = handler.changes.getFirst();
        assertEquals(List.of(new EtcdEntry("a", "2", from - 1, from)), first.puts());
        // All changes of one transaction together.
        RecordingHandler.Change second = handler.changes.get(1);
        assertEquals(
                Set.of(
                        new EtcdEntry("b", "1", last - 1, last - 1),
                        new EtcdEntry("c", "1", last - 1, last - 1)),
                Set.copyOf(second.puts()));
        assertEquals(List.of("a"), second.deletes());

        watch.close();
        server.put(prefix + "c", "3");
        Waiting.sleep(1_000);
        assertEquals(3, handler.changes.size());
        assertEquals(0, handler.ended.get());
    }

    @Test
    void aHandlerMayUseTheStoreAndTakeItsTime() {
        List<Integer> sizes = new java.util.concurrent.CopyOnWriteArrayList<>();
        RecordingHandler handler =
                new RecordingHandler() {
                    @Override
                    public void onChanges(
                            long revision, List<EtcdEntry> puts, List<String> deletes) {
                        sizes.add(store.readAll().entries().size());
                        Waiting.sleep(200);
                        super.onChanges(revision, puts, deletes);
                    }
                };
        store.watch(store.readAll().revision() + 1, handler);
        for (int i = 0; i < 20; i++) {
            create("k" + i, "1");
        }
        Waiting.until(LIMIT, () -> handler.changes.size() == 20, "all changes");
        assertEquals(20, sizes.getLast());
        List<Long> revisions =
                handler.changes.stream().map(RecordingHandler.Change::revision).toList();
        assertEquals(revisions.stream().sorted().toList(), revisions);
        assertEquals(0, handler.ended.get());
    }

    @Test
    void aWatchOfACompactedRevisionEnds() {
        long from = server.put(prefix + "a", "1");
        server.put(prefix + "a", "2");
        server.compact(server.put(prefix + "a", "3"));
        RecordingHandler handler = new RecordingHandler();
        store.watch(from, handler);
        Waiting.until(LIMIT, () -> handler.ended.get() == 1, "the watch ends");
        server.put(prefix + "a", "4");
        Waiting.sleep(3_000);
        assertEquals(1, handler.ended.get());
        assertEquals(List.of(), handler.changes);
    }
}

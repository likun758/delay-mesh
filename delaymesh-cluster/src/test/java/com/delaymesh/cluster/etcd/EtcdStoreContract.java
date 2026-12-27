// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster.etcd;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** What every {@link EtcdStore} has to do, so that tests can use the one in memory. */
abstract class EtcdStoreContract {
    private static final Duration TTL = Duration.ofSeconds(6);

    private EtcdStore store;

    /** Opens a store of a cluster without data. */
    abstract EtcdStore open();

    @BeforeEach
    void openStore() {
        store = open();
    }

    @AfterEach
    void closeStore() {
        store.close();
    }

    private static Write put(String key, String value) {
        return new Write.Put(key, value, 0);
    }

    private void create(String key, String value) {
        assertTrue(store.commit(List.of(new Condition.Absent(key)), List.of(put(key, value))));
    }

    @Test
    void readsWhatWasWritten() {
        assertEquals(Map.of(), store.readAll().entries());
        create("a", "1");
        EtcdSnapshot first = store.readAll();
        long created = first.revision();
        assertEquals(new EtcdEntry("a", "1", created, created), first.entries().get("a"));

        assertTrue(
                store.commit(
                        List.of(new Condition.Unchanged("a", created)),
                        List.of(put("a", "时间轮"), put("b", "2"))));
        assertEquals(
                Map.of(
                        "a", new EtcdEntry("a", "时间轮", created, created + 1),
                        "b", new EtcdEntry("b", "2", created + 1, created + 1)),
                store.readAll().entries());
    }

    @Test
    void writesNothingUnlessAllConditionsHold() {
        create("a", "1");
        EtcdSnapshot before = store.readAll();
        long revision = before.revision();
        List<Condition> failing =
                List.of(
                        new Condition.Absent("a"),
                        new Condition.Unchanged("a", revision + 1),
                        new Condition.Unchanged("missing", revision),
                        new Condition.SameCreation("a", revision + 1),
                        new Condition.SameCreation("missing", revision));
        Condition holds = new Condition.SameCreation("a", revision);
        for (Condition condition : failing) {
            assertFalse(
                    store.commit(
                            List.of(holds, condition),
                            List.of(put("b", "1"), new Write.Delete("a"))),
                    condition::toString);
        }
        assertEquals(before, store.readAll());
    }

    @Test
    void distinguishesAKeyThatWasCreatedAgain() {
        create("a", "1");
        long created = store.readAll().revision();
        Condition same = new Condition.SameCreation("a", created);
        assertTrue(store.commit(List.of(same), List.of(put("a", "2"))));
        assertTrue(store.commit(List.of(same), List.of(new Write.Delete("a"))));
        create("a", "2");
        assertFalse(store.commit(List.of(same), List.of(put("a", "3"))));
    }

    @Test
    void limitsTransactions() {
        List<Condition> conditions =
                IntStream.range(0, 129)
                        .<Condition>mapToObj(i -> new Condition.Absent("k" + i))
                        .toList();
        List<Write> writes = IntStream.range(0, 129).mapToObj(i -> put("k" + i, "1")).toList();
        List<Condition> one = conditions.subList(0, 1);
        List<Write> write = writes.subList(0, 1);
        assertThrows(IllegalArgumentException.class, () -> store.commit(List.of(), write));
        assertThrows(IllegalArgumentException.class, () -> store.commit(conditions, write));
        assertThrows(IllegalArgumentException.class, () -> store.commit(one, writes));
        assertEquals(Map.of(), store.readAll().entries());
        assertTrue(store.commit(conditions.subList(0, 128), writes.subList(0, 128)));
        assertEquals(128, store.readAll().entries().size());
    }

    @Test
    void writesAKeyOnlyOncePerTransaction() {
        create("a", "1");
        EtcdSnapshot before = store.readAll();
        List<Condition> condition = List.of(new Condition.Absent("b"));
        for (List<Write> writes :
                List.of(
                        List.of(put("a", "2"), put("a", "3")),
                        List.of(put("a", "2"), new Write.Delete("a")),
                        List.of(new Write.Delete("a"), put("a", "2")))) {
            assertThrows(
                    EtcdUnavailableException.class,
                    () -> store.commit(condition, writes),
                    writes::toString);
        }
        assertEquals(before, store.readAll());
        // ETCD accepts this one.
        List<Write> deletes = List.of(new Write.Delete("a"), new Write.Delete("a"));
        assertTrue(store.commit(condition, deletes));
        assertEquals(Map.of(), store.readAll().entries());
    }

    @Test
    void concurrentUpdatesAreNotLost() throws Exception {
        create("counter", "0");
        int succeeded = 0;
        try (ExecutorService pool = Executors.newFixedThreadPool(8)) {
            List<Future<Integer>> results = new ArrayList<>();
            for (int i = 0; i < 8; i++) {
                results.add(pool.submit(() -> increment(25)));
            }
            for (Future<Integer> result : results) {
                succeeded += result.get();
            }
        }
        assertEquals("" + succeeded, store.readAll().entries().get("counter").value());
    }

    private int increment(int times) {
        int succeeded = 0;
        for (int i = 0; i < times; i++) {
            EtcdEntry entry = store.readAll().entries().get("counter");
            String next = "" + (Integer.parseInt(entry.value()) + 1);
            Condition unchanged = new Condition.Unchanged("counter", entry.modRevision());
            if (store.commit(List.of(unchanged), List.of(put("counter", next)))) {
                succeeded++;
            }
        }
        return succeeded;
    }

    @Test
    void aLeaseTakesItsKeysAlong() {
        long lease = store.grantLease(TTL);
        long other = store.grantLease(TTL);
        assertTrue(
                store.commit(
                        List.of(new Condition.Absent("a")),
                        List.of(
                                new Write.Put("a", "1", lease),
                                new Write.Put("b", "1", other),
                                put("c", "1"))));
        assertTrue(store.keepAlive(lease));
        store.revoke(lease);
        assertEquals(Set.of("b", "c"), store.readAll().entries().keySet());
        assertFalse(store.keepAlive(lease));
        assertTrue(store.keepAlive(other));
        assertThrows(EtcdUnavailableException.class, () -> store.revoke(lease));
        assertThrows(
                EtcdUnavailableException.class,
                () ->
                        store.commit(
                                List.of(new Condition.Absent("a")),
                                List.of(new Write.Put("a", "1", lease))));
    }

    @Test
    void reportsChangesFromARevisionOn() throws Exception {
        create("a", "1");
        create("b", "1");
        long from = store.readAll().revision();
        RecordingWatchHandler handler = new RecordingWatchHandler();
        AutoCloseable watch = store.watch(from, handler);
        assertTrue(
                store.commit(
                        List.of(new Condition.Unchanged("b", from)),
                        List.of(put("b", "2"), put("c", "1"), new Write.Delete("a"))));

        assertEquals(
                new RecordingWatchHandler.Call(
                        from, List.of(new EtcdEntry("b", "1", from, from)), List.of()),
                handler.next());
        RecordingWatchHandler.Call second = handler.next();
        assertEquals(from + 1, second.revision());
        assertEquals(
                Set.of("b", "c"),
                second.puts().stream().map(EtcdEntry::key).collect(Collectors.toSet()));
        assertEquals(List.of("a"), second.deletes());

        watch.close();
        RecordingWatchHandler other = new RecordingWatchHandler();
        store.watch(from + 2, other);
        create("d", "1");
        assertEquals(from + 2, other.next().revision());
        assertNull(handler.calls.peek(), "called after it was stopped");
    }

    @Test
    void aClosedStoreRejectsEverythingAndIsSilent() {
        RecordingWatchHandler handler = new RecordingWatchHandler();
        store.watch(store.readAll().revision() + 1, handler);
        store.close();
        store.close();
        assertThrows(IllegalStateException.class, store::readAll);
        assertThrows(IllegalStateException.class, () -> create("a", "1"));
        assertThrows(IllegalStateException.class, () -> store.grantLease(TTL));
        assertThrows(IllegalStateException.class, () -> store.keepAlive(1));
        assertThrows(IllegalStateException.class, () -> store.revoke(1));
        assertThrows(IllegalStateException.class, () -> store.watch(1, handler));
        assertNull(handler.calls.peek(), "called after the store was closed");
    }
}

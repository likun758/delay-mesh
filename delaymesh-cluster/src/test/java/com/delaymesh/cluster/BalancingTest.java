// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.delaymesh.cluster.etcd.EtcdKeys;
import com.delaymesh.cluster.etcd.EtcdTimeoutException;
import com.delaymesh.cluster.etcd.EtcdUnavailableException;
import com.delaymesh.cluster.etcd.NodeStatus;
import com.delaymesh.cluster.etcd.RingRecord;
import com.delaymesh.cluster.etcd.TimeWheelRecord;
import com.delaymesh.common.ClusterSnapshot;
import com.delaymesh.common.ClusterSnapshot.NodeView;
import com.delaymesh.common.ClusterSnapshot.TimeWheelView;
import com.delaymesh.common.NodeCountMismatchException;
import com.delaymesh.common.NotControllerException;
import com.delaymesh.common.SwitchReason;
import com.delaymesh.common.TimeWheelLifecycle;
import com.delaymesh.spi.storage.StoragePlugin;
import com.delaymesh.spi.storage.TimeWheelStat;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Predicate;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/** Nodes that join and leave, and an administrator. Each node should have 4 time wheels. */
class BalancingTest {
    private final TestCluster cluster = new TestCluster();

    @AfterEach
    void close() {
        cluster.close();
    }

    private TestNode startFirst() {
        TestNode first = cluster.start("a");
        cluster.awaitFirstTimeWheels();
        return first;
    }

    private long leadersOf(String node) {
        return cluster.timeWheels().values().stream()
                .filter(timeWheel -> node.equals(timeWheel.leader()))
                .count();
    }

    private void await(String what, Predicate<Map<String, TimeWheelRecord>> condition) {
        Await.until(what, () -> condition.test(cluster.timeWheels()));
    }

    @Test
    void newNodesShareTheWorkAndGetTimeWheels() {
        startFirst();
        TestNode b = cluster.start("b");
        Await.until(
                "Followers",
                () ->
                        cluster.timeWheels().values().stream()
                                .allMatch(timeWheel -> "b".equals(timeWheel.follower())));
        assertEquals(4, leadersOf("a"));
        cluster.skip(Duration.ofSeconds(31));
        Await.until("8 time wheels", () -> cluster.isRunning() && leadersOf("b") == 4);
        assertEquals(4, leadersOf("a"));
        assertEquals(new RingRecord(2, List.of("1", "2", "3", "4", "5", "6", "7", "8")), ring());
        assertEquals(9, cluster.state().nextNumber().value());
        // Two have been handed over, before the new ones were created.
        assertEquals(2, b.reasons.values().stream().filter(SwitchReason.PLANNED::equals).count());
        assertEquals(8, cluster.storage.loadMeta().timeWheels().size());
    }

    private RingRecord ring() {
        return cluster.state().ring().value();
    }

    @Test
    void everyNodeShowsTheCluster() {
        TestNode a = startFirst();
        TestNode b = cluster.start("b");
        Predicate<ClusterSnapshot> complete =
                snapshot ->
                        snapshot.nodes().stream().mapToInt(NodeView::followers).sum() == 4
                                && snapshot.nodes().getLast().status().equals("ready");
        Await.until("Followers", () -> complete.test(b.module.admin().snapshot()));
        ClusterSnapshot snapshot = b.module.admin().snapshot();
        assertTrue(snapshot.connected());
        assertEquals(cluster.clock.millis(), snapshot.updatedAt());
        assertEquals(Optional.of("a"), snapshot.controller());
        assertEquals(a.local().endpoint(), snapshot.nodes().getFirst().endpoint());
        assertEquals(4, snapshot.nodes().getFirst().leaders());
        assertEquals(4, snapshot.nodes().getLast().followers());
        assertEquals(
                new TimeWheelView(
                        "1",
                        Optional.of("a"),
                        Optional.of("b"),
                        1,
                        "running",
                        TimeWheelLifecycle.ACTIVE),
                snapshot.timeWheels().getFirst());

        long lost = cluster.clock.millis();
        cluster.setConnected(b, false);
        Await.until("disconnected", () -> !b.module.admin().snapshot().connected());
        cluster.clock.advance(Duration.ofMinutes(1));
        ClusterSnapshot old = b.module.admin().snapshot();
        assertEquals(lost, old.updatedAt());
        assertEquals(4, old.timeWheels().size());
        cluster.setConnected(b, true);
        Await.until("connected", () -> b.module.admin().snapshot().connected());
        assertEquals(cluster.clock.millis(), b.module.admin().snapshot().updatedAt());
    }

    @Test
    void onlyTheControllerShrinksAndOnlyWithTheRightNumber() {
        TestNode a = startFirst();
        TestNode b = cluster.start("b");
        // A node is registered before it is ready.
        Await.until(
                "two ready nodes",
                () ->
                        a.module.admin().snapshot().nodes().stream()
                                        .filter(node -> node.status().equals("ready"))
                                        .count()
                                == 2);
        NotControllerException elsewhere =
                assertThrows(NotControllerException.class, () -> b.module.admin().shrink(2));
        assertEquals(Optional.of(a.local().endpoint()), elsewhere.controller());
        NodeCountMismatchException wrong =
                assertThrows(NodeCountMismatchException.class, () -> a.module.admin().shrink(1));
        assertEquals(2, wrong.actual());
        // The number of all nodes and that of the ready ones are both wrong.
        b.module.membership().updateStatus(NodeStatus.NOT_READY);
        Await.until(
                "not ready",
                () -> a.module.admin().snapshot().nodes().getLast().status().equals("not_ready"));
        assertEquals(1, readyNodes(a, 1));
        assertEquals(1, readyNodes(a, 2));
        assertEquals(1, ring().version());
    }

    /** An administrator who has just seen the number must not be told an earlier one. */
    @Test
    void aReductionIsNotJudgedByAnOlderState() throws Exception {
        TestNode a = startFirst();
        cluster.awaitUpToDate();
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch released = new CountDownLatch(1);
        // The Controller reads the time right after the state.
        cluster.readingTime =
                () -> {
                    if (Thread.currentThread().getName().contains("controller")) {
                        entered.countDown();
                        Await.until("the test goes on", () -> released.getCount() == 0);
                    }
                };
        FutureTask<Integer> request = new FutureTask<>(() -> readyNodes(a, 3));
        try {
            cluster.put("1", cluster.timeWheels().get("1"));
            Await.until("a check has begun", () -> entered.getCount() == 0);
            a.module.membership().updateStatus(NodeStatus.NOT_READY);
            Await.until(
                    "not ready",
                    () ->
                            a.module
                                    .admin()
                                    .snapshot()
                                    .nodes()
                                    .getFirst()
                                    .status()
                                    .equals("not_ready"));
            Thread waiting = Thread.ofPlatform().daemon().start(request);
            Await.until("the request", () -> waiting.getState() == Thread.State.TIMED_WAITING);
        } finally {
            released.countDown();
        }
        assertEquals(0, request.get(10, TimeUnit.SECONDS));
    }

    /** Returns the number of ready nodes with which the Controller rejects the request. */
    private static int readyNodes(TestNode node, int expected) {
        return assertThrows(
                        NodeCountMismatchException.class,
                        () -> node.module.admin().shrink(expected))
                .actual();
    }

    /** Five time wheels, of which only the third one has no messages. */
    private TestNode startWithSurplus() {
        TestNode a = startFirst();
        cluster.storage.save("5", "tag", 6);
        cluster.etcd.put(EtcdKeys.NEXT_TW_ID, "6");
        cluster.put(
                "5",
                cluster.timeWheels()
                        .get("1")
                        .withLifecycle(TimeWheelLifecycle.ACTIVE)
                        .withoutLeader(0));
        cluster.etcd.put(
                EtcdKeys.RING, new RingRecord(2, List.of("1", "2", "3", "4", "5")).toJson());
        for (String twId : List.of("1", "2", "4", "5")) {
            cluster.storage.setStat(twId, new TimeWheelStat(1, 0, 0));
        }
        cluster.storage.setStat("3", new TimeWheelStat(0, 0, Long.MAX_VALUE));
        cluster.awaitRunning();
        Await.until("the mirror", () -> a.module.admin().snapshot().timeWheels().size() == 5);
        return a;
    }

    @Test
    void aSurplusTimeWheelIsDeletedInTheEnd() throws Exception {
        TestNode a = startWithSurplus();
        assertEquals(List.of("3"), a.module.admin().shrink(1));
        assertEquals(new RingRecord(3, List.of("1", "2", "4", "5")), ring());
        assertEquals(TimeWheelLifecycle.RETIRING, cluster.timeWheels().get("3").lifecycle());
        assertEquals(List.of(), a.module.admin().shrink(1));

        cluster.storage.setStat("3", new TimeWheelStat(0, 0, 0));
        cluster.skip(Duration.ofMinutes(1));
        await("deleting", all -> all.get("3").lifecycle() == TimeWheelLifecycle.DELETING);
        cluster.skip(Duration.ofSeconds(10));
        // The Leader notices the time only with another change.
        cluster.put("3", cluster.timeWheels().get("3"));
        Await.until("closed", () -> cluster.storage.epoch("3") == StoragePlugin.CLOSED_EPOCH);
        cluster.skip(Duration.ofMinutes(1));
        await("deleted", all -> !all.containsKey("3"));
        Await.until(
                "deleted from the storage",
                () -> cluster.storage.loadMeta().timeWheels().size() == 4);
        assertTrue(a.events.contains("-3@1"));
        assertEquals(3, ring().version());
        assertEquals(6, cluster.state().nextNumber().value());
    }

    @Test
    void aFailedReductionIsReported() throws Exception {
        TestNode a = startWithSurplus();
        cluster.storage.before =
                operation -> {
                    if (operation.equals("stat")) {
                        throw new IllegalStateException("a failure of the test");
                    }
                };
        assertThrows(IllegalStateException.class, () -> a.module.admin().shrink(1));
        assertEquals(2, ring().version());
        cluster.storage.before = operation -> {};
        a.store.after =
                keys -> {
                    if (keys.contains(EtcdKeys.RING)) {
                        throw new EtcdTimeoutException("a failure of the test", null);
                    }
                };
        assertThrows(IllegalStateException.class, () -> a.module.admin().shrink(1));
        a.store.after = keys -> {};
        // It was executed. With the old state, one more would be chosen.
        assertEquals(List.of(), a.module.admin().shrink(1));
        assertEquals(4, ring().twIds().size());
    }

    @Test
    void aReductionEndsInTime() {
        TestNode a = startWithSurplus();
        CountDownLatch end = new CountDownLatch(1);
        cluster.storage.before =
                operation -> {
                    if (operation.equals("stat")) {
                        awaitEnd(end);
                    }
                };
        long begin = System.nanoTime();
        assertThrows(IllegalStateException.class, () -> a.module.admin().shrink(1));
        long seconds = Duration.ofNanos(System.nanoTime() - begin).toSeconds();
        assertTrue(seconds >= 9 && seconds < 15, "took " + seconds + " seconds");
        end.countDown();
        a.close();
        assertThrows(IllegalStateException.class, () -> a.module.admin().shrink(1));
        // Nobody was waiting any more.
        assertEquals(2, ring().version());
    }

    private static void awaitEnd(CountDownLatch end) {
        try {
            end.await();
        } catch (InterruptedException e) {
            throw new IllegalStateException(e);
        }
    }

    /** While a first request is executed, a Leader fails and a second request arrives. */
    @Test
    void replacesLeadersBeforeItReducesTheNumber() {
        TestNode a = startWithSurplus();
        CountDownLatch reading = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        List<String> steps = new CopyOnWriteArrayList<>();
        a.store.before = steps::addAll;
        cluster.storage.before =
                operation -> {
                    if (operation.equals("stat") && reading.getCount() > 0) {
                        reading.countDown();
                        awaitEnd(release);
                        // Writes nothing, because the Controller would wait for the result first.
                        throw new IllegalStateException("a failure of the test");
                    }
                    steps.add(operation);
                };
        CompletableFuture<List<String>> failed = shrinkLater(a);
        Await.until("the Controller is reading", () -> reading.getCount() == 0);
        cluster.put("1", cluster.timeWheels().get("1").withoutLeader(1));
        Await.until(
                "the Leader is missing",
                () -> a.module.admin().snapshot().timeWheels().getFirst().leader().isEmpty());
        CompletableFuture<List<String>> chosen = shrinkLater(a);
        release.countDown();
        assertThrows(CompletionException.class, failed::join);
        assertEquals(1, chosen.join().size());
        int replaced = steps.indexOf(EtcdKeys.timeWheel("1"));
        assertTrue(replaced >= 0 && replaced < steps.indexOf("stat"), steps::toString);
    }

    /** Returns when the administrator is waiting. */
    private static CompletableFuture<List<String>> shrinkLater(TestNode node) {
        CompletableFuture<List<String>> result = new CompletableFuture<>();
        Thread caller =
                Thread.ofPlatform()
                        .daemon()
                        .start(() -> {
                            try {
                                result.complete(node.module.admin().shrink(1));
                            } catch (Exception e) {
                                result.completeExceptionally(e);
                            }
                        });
        Await.until("waiting", () -> caller.getState() == Thread.State.TIMED_WAITING);
        return result;
    }

    @Test
    void closingEndsAReductionThatIsWaiting() {
        TestNode a = startWithSurplus();
        CountDownLatch reading = new CountDownLatch(1);
        CountDownLatch end = new CountDownLatch(1);
        cluster.storage.before =
                operation -> {
                    if (operation.equals("stat")) {
                        reading.countDown();
                        awaitEnd(end);
                    }
                };
        CompletableFuture<List<String>> chosen = shrinkLater(a);
        Await.until("the Controller is reading", () -> reading.getCount() == 0);
        long begin = System.nanoTime();
        Thread closing = Thread.ofPlatform().daemon().start(a::close);
        CompletionException e = assertThrows(CompletionException.class, chosen::join);
        assertTrue(e.getCause() instanceof IllegalStateException, e::toString);
        assertTrue(System.nanoTime() - begin < Duration.ofSeconds(3).toNanos());
        end.countDown();
        Await.until("closed", () -> !closing.isAlive());
        // Nobody would answer a call that comes too late.
        begin = System.nanoTime();
        assertThrows(IllegalStateException.class, () -> a.module.admin().shrink(1));
        assertTrue(System.nanoTime() - begin < Duration.ofSeconds(3).toNanos());
        assertEquals(2, ring().version());
    }

    /** With the old state, the Controller would do the same again at each opportunity. */
    @Test
    void aHandoverWithAnUnknownResultIsNotRepeatedAtOnce() {
        TestNode a = startFirst();
        cluster.start("b");
        await("Followers", all -> all.values().stream().allMatch(t -> "b".equals(t.follower())));
        AtomicInteger attempts = new AtomicInteger();
        a.store.before =
                keys -> {
                    if (keys.contains(EtcdKeys.timeWheel("1"))
                            || keys.contains(EtcdKeys.timeWheel("2"))) {
                        attempts.incrementAndGet();
                        throw new EtcdTimeoutException("a failure of the test", null);
                    }
                };
        cluster.skip(Duration.ofSeconds(31));
        Await.until("an attempt", () -> attempts.get() > 0);
        // Each replaced Leader shows that the Controller has looked at everything again. In the
        // end, all of them are on the first node once more.
        for (long epoch = 2; epoch <= 5; epoch++) {
            long expected = epoch;
            cluster.put("4", cluster.timeWheels().get("4").withoutLeader(epoch - 1));
            await("epoch " + epoch, all -> all.get("4").epoch() == expected && cluster.isRunning());
        }
        assertEquals(1, attempts.get());
        cluster.skip(Duration.ofSeconds(10));
        Await.until("another attempt", () -> attempts.get() > 1);
    }

    /** What is due after the failure must not lead to one attempt after the other. */
    @Test
    void aFailureIsNotRepeatedWithoutAPause() {
        TestNode a = startWithSurplus();
        AtomicInteger attempts = new AtomicInteger();
        a.store.before =
                keys -> {
                    if (keys.contains(EtcdKeys.timeWheel("1"))) {
                        attempts.incrementAndGet();
                        throw new EtcdUnavailableException("a failure of the test", null);
                    }
                };
        cluster.put("3", cluster.timeWheels().get("3").withLifecycle(TimeWheelLifecycle.RETIRING));
        cluster.put("1", cluster.timeWheels().get("1").withoutLeader(1));
        Await.until("an attempt", () -> attempts.get() > 0);
        long begin = System.nanoTime();
        Await.until("a second", () -> System.nanoTime() - begin > 1_000_000_000);
        assertTrue(attempts.get() <= 3, attempts + " attempts");
        a.store.before = keys -> {};
        await("a Leader", all -> "a".equals(all.get("1").leader()));
    }

    /** The Leader has closed it and failed. Another one could not take it over. */
    @Test
    void aClosedTimeWheelGetsNoLeader() {
        startFirst();
        TimeWheelRecord deleting =
                cluster.timeWheels().get("4").withLifecycle(TimeWheelLifecycle.DELETING);
        cluster.etcd.put(EtcdKeys.RING, new RingRecord(2, List.of("1", "2", "3")).toJson());
        cluster.put("4", deleting);
        // Not before the Controller has seen it for the first time.
        cluster.skip(Duration.ofSeconds(1));
        cluster.storage.takeOver("4", StoragePlugin.CLOSED_EPOCH);
        cluster.put("4", deleting.withLeader("gone", "gone-1", 2, SwitchReason.PLANNED));
        await("deleted", all -> !all.containsKey("4"));
        Await.until(
                "deleted from the storage",
                () -> cluster.storage.loadMeta().timeWheels().size() == 3);
        assertEquals(List.of("1", "2", "3"), ring().twIds());
    }

    /** ETCD was restored from a backup in which the time wheel still existed. */
    @Test
    void aDeletedTimeWheelDoesNotComeBack() {
        TestNode first = startFirst();
        cluster.kill(first, "a");
        cluster.storage.takeOver("4", StoragePlugin.CLOSED_EPOCH);
        cluster.storage.plugin().deleteTimeWheel("4");
        TestNode b = cluster.start("b");
        await("deleted", all -> !all.containsKey("4"));
        Await.until("the others", () -> leadersOf("b") == 3 && cluster.isRunning());
        assertEquals(new RingRecord(2, List.of("1", "2", "3")), ring());
        Await.until(
                "deleted from the storage",
                () -> cluster.storage.loadMeta().timeWheels().size() == 3);
        assertFalse(b.events.stream().anyMatch(event -> event.startsWith("+4")));
        assertNotNull(cluster.timeWheels().get("1"));
        assertNull(cluster.timeWheels().get("4"));
    }
}

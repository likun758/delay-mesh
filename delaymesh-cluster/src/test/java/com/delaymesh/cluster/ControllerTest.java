// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.delaymesh.cluster.etcd.EtcdKeys;
import com.delaymesh.cluster.etcd.EtcdTimeoutException;
import com.delaymesh.cluster.etcd.NodeStatus;
import com.delaymesh.cluster.etcd.TimeWheelRecord;
import com.delaymesh.cluster.etcd.TimeWheelStatus;
import com.delaymesh.observability.DelayMeshMetrics.Gauge;
import java.time.Duration;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

class ControllerTest {
    private final TestCluster cluster = new TestCluster();

    @AfterEach
    void close() {
        cluster.close();
    }

    /** Takes the Leader away, which only a Controller can repair. */
    private void unassign(String twId) {
        TimeWheelRecord timeWheel = cluster.timeWheels().get(twId);
        cluster.put(twId, timeWheel.withoutLeader(timeWheel.epoch()));
    }

    @Test
    void severalNodesInitializeTheClusterOnce() {
        List<TestNode> nodes = List.of(cluster.node("a"), cluster.node("b"), cluster.node("c"));
        CompletableFuture.allOf(
                        nodes.stream()
                                .map(node -> CompletableFuture.runAsync(node::start))
                                .toArray(CompletableFuture[]::new))
                .join();
        cluster.awaitFirstTimeWheels();
        assertEquals(1, nodes.stream().filter(TestNode::active).count());
        assertEquals(1, nodes.stream().mapToInt(node -> node.metrics.elections.get()).sum());
        List<String> events =
                nodes.stream().flatMap(node -> node.events.stream()).sorted().toList();
        assertEquals(List.of("+1@1", "+2@1", "+3@1", "+4@1"), events);
    }

    /** The first node loses its connection for ever before or after one of its transactions. */
    @ParameterizedTest
    @CsvSource({
        "1,false",
        "2,false",
        "3,false",
        "4,false",
        "5,false",
        "6,false",
        "7,false",
        "8,false",
        "9,false",
        "10,false",
        "11,false",
        "1,true",
        "2,true",
        "3,true",
        "4,true",
        "5,true",
        "6,true",
        "7,true",
        "8,true",
        "9,true",
        "10,true",
        "11,true"
    })
    void anotherControllerContinues(int step, boolean after) {
        TestNode first = cluster.node("a");
        AtomicInteger count = new AtomicInteger();
        CountDownLatch ended = new CountDownLatch(1);
        Consumer<List<String>> end =
                keys -> {
                    if (!keys.contains(EtcdKeys.node("a")) && count.incrementAndGet() >= step) {
                        ended.countDown();
                        cluster.setConnected(first, false);
                        throw new EtcdTimeoutException("the end of the test node", null);
                    }
                };
        if (after) {
            first.store.after = end;
        } else {
            first.store.before = end;
        }
        first.start();
        Await.until("the end", () -> ended.getCount() == 0 || cluster.isRunning());
        cluster.kill(first, "a");
        cluster.start("b");
        cluster.awaitFirstTimeWheels();
    }

    @ParameterizedTest
    @ValueSource(strings = {"controller", "timewheels/", "ring"})
    void triesAgainAfterAFailure(String prefix) {
        TestNode node = cluster.node("a");
        AtomicBoolean failed = new AtomicBoolean();
        node.store.before = HookedStore.failOnce(prefix, failed);
        node.start();
        cluster.awaitFirstTimeWheels();
        assertTrue(failed.get());
    }

    @ParameterizedTest
    @ValueSource(strings = {"controller", "timewheels/", "ring"})
    void continuesAfterALostResponse(String prefix) {
        TestNode node = cluster.node("a");
        AtomicBoolean failed = new AtomicBoolean();
        node.store.after = HookedStore.failOnce(prefix, failed);
        node.start();
        cluster.awaitFirstTimeWheels();
        Await.until("failed", failed::get);
        assertEquals(1, node.metrics.elections.get());
    }

    /** A process that stood still in the middle of a write. */
    @Test
    void aFormerControllerCannotWrite() {
        TestNode former = cluster.start("a");
        cluster.awaitFirstTimeWheels();
        TestNode next = cluster.start("b");
        // Otherwise, the Controller could rightly write them after the test has begun to record.
        Await.until(
                "the Followers are chosen",
                () ->
                        cluster.timeWheels().values().stream()
                                .allMatch(timeWheel -> "b".equals(timeWheel.follower())));
        CountDownLatch writing = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        List<String> written = new CopyOnWriteArrayList<>();
        former.store.after = written::addAll;
        former.store.before =
                keys -> {
                    if (keys.contains(EtcdKeys.timeWheel("1"))) {
                        writing.countDown();
                        try {
                            release.await();
                        } catch (InterruptedException e) {
                            throw new IllegalStateException(e);
                        }
                    }
                };
        unassign("1");
        Await.until("the Controller is writing", () -> writing.getCount() == 0);
        cluster.setConnected(former, false);
        cluster.etcd.expire(EtcdKeys.node("a"));
        Await.until("elected", next::active);
        cluster.awaitRunning();
        Map<String, TimeWheelRecord> before = withoutFollowers();
        cluster.setConnected(former, true);
        Await.until("connected", former.module.membership()::connected);
        release.countDown();
        Await.until("no longer the Controller", () -> !former.active());
        Await.until("registered", () -> written.contains(EtcdKeys.node("a")));
        assertEquals(before, withoutFollowers());
        assertFalse(written.contains(EtcdKeys.timeWheel("1")));
    }

    /** The current Controller chooses them as soon as there is another node. */
    private Map<String, TimeWheelRecord> withoutFollowers() {
        Map<String, TimeWheelRecord> all = cluster.timeWheels();
        all.replaceAll((twId, timeWheel) -> timeWheel.withFollower(null));
        return all;
    }

    /** One conflict after another must not keep the other time wheels waiting. */
    @Test
    void aRecordThatCannotBeReadDoesNotHoldUpTheOthers() {
        TestNode node = cluster.start("a");
        cluster.awaitFirstTimeWheels();
        TimeWheelRecord last = cluster.timeWheels().get("4");
        CountDownLatch repairing = new CountDownLatch(1);
        CountDownLatch mayRepair = new CountDownLatch(1);
        node.store.before =
                keys -> {
                    if (keys.contains(EtcdKeys.timeWheel("1"))) {
                        repairing.countDown();
                        awaitWithoutLimit(mayRepair);
                    }
                };
        unassign("1");
        Await.until("repairing", () -> repairing.getCount() == 0);
        // The node keeps the content from before, whose revision is not the current one any more.
        cluster.etcd.put(EtcdKeys.timeWheel("1"), "not JSON");
        cluster.put("4", last.withoutLeader(1));
        mayRepair.countDown();
        Await.until("time wheel 4 works again", () -> node.events.contains("+4@2"));
        assertEquals("not JSON", cluster.value(EtcdKeys.timeWheel("1")));
    }

    @Test
    void resignsWhenItIsClosed() {
        TestNode first = cluster.start("a");
        cluster.awaitFirstTimeWheels();
        TestNode second = cluster.start("b");
        cluster.awaitUpToDate();
        assertEquals(4, first.metrics.value(Gauge.TIMEWHEELS, "active"));
        assertEquals(0, first.metrics.value(Gauge.TIMEWHEELS, "creating"));
        assertEquals(-1, second.metrics.value(Gauge.TIMEWHEELS, "active"));
        first.module.controller().close();
        assertFalse(first.active());
        assertEquals(-1, first.metrics.value(Gauge.TIMEWHEELS, "active"));
        Await.until("elected", second::active);
        assertEquals(4, second.metrics.value(Gauge.TIMEWHEELS, "active"));
        assertEquals(4, first.events.size());
        second.close();
        assertTrue(second.metrics.gauges.isEmpty());
        assertNull(cluster.state().controller());
    }

    /** It does not know its term yet, but must not leave the cluster without a Controller. */
    @Test
    void resignsAfterAnElectionWithoutAResponse() throws Exception {
        TestNode node = cluster.node("a");
        // Resigning has to ask ETCD for the term, and must not need anything else.
        cluster.etcd.put(EtcdKeys.timeWheel("9"), "{");
        node.module.membership().start();
        CountDownLatch elected = new CountDownLatch(1);
        Thread closing = Thread.currentThread();
        node.store.after =
                keys -> {
                    if (keys.contains(EtcdKeys.CONTROLLER) && elected.getCount() > 0) {
                        elected.countDown();
                        // Closing has begun, and waits for the end of the Controller.
                        Await.until(
                                "closing", () -> closing.getState() == Thread.State.TIMED_WAITING);
                        throw new EtcdTimeoutException("a failure of the test", null);
                    }
                };
        node.module.controller().start();
        // Without a limit, which would be the same state of the thread as closing.
        elected.await();
        node.module.controller().close();
        assertNull(cluster.state().controller());
        assertEquals(0, node.metrics.elections.get());
    }

    /** "Cannot be read" is not the same as "empty". */
    @Test
    void changesNothingUntilTheStorageCanBeRead() {
        cluster.storage.save("7", "tw7-0", 8);
        cluster.storage.setEpoch("7", 5);
        cluster.storage.failures.set(1);
        TestNode node = cluster.start("a");
        Await.until("the storage was asked", () -> cluster.storage.failures.get() == 0);
        assertTrue(node.active());
        assertEquals(Map.of(), cluster.timeWheels());
        cluster.awaitRunning();
        assertEquals(List.of("7"), List.copyOf(cluster.timeWheels().keySet()));
        assertEquals(6, cluster.timeWheels().get("7").epoch());
        assertEquals(8, cluster.state().nextNumber().value());
        assertEquals(List.of("+7@6"), node.events);
    }

    static Stream<Throwable> unusualFailures() {
        return Stream.of(
                new CancellationException("a failure of the test"),
                new AssertionError("a failure of the test"));
    }

    /** The first one looks like the end of the Controller, but it is not closed. */
    @ParameterizedTest
    @MethodSource("unusualFailures")
    void comparesAgainAfterAnUnusualFailure(Throwable failure) {
        AtomicBoolean failed = new AtomicBoolean();
        cluster.storage.before =
                operation -> {
                    if (failed.compareAndSet(false, true)) {
                        switch (failure) {
                            case RuntimeException e -> throw e;
                            case Error e -> throw e;
                            default -> throw new IllegalArgumentException(failure);
                        }
                    }
                };
        cluster.start("a");
        cluster.awaitFirstTimeWheels();
        assertTrue(failed.get());
    }

    @Test
    void savesNewTimeWheelsAgain() {
        TestNode node = cluster.node("a");
        node.store.after =
                keys -> {
                    if (keys.contains(EtcdKeys.NEXT_TW_ID)) {
                        cluster.storage.failures.set(1);
                    }
                };
        node.start();
        cluster.awaitFirstTimeWheels();
    }

    @Test
    void restoresTheTimeWheelsAfterEtcdHasLostEverything() {
        TestNode first = cluster.start("a");
        cluster.awaitFirstTimeWheels();
        first.close();
        Map<String, TimeWheelRecord> before = cluster.timeWheels();
        Stream.of("1", "2", "3", "4").forEach(twId -> cluster.storage.setEpoch(twId, 9));
        Stream.concat(
                        before.keySet().stream().map(EtcdKeys::timeWheel),
                        Stream.of(EtcdKeys.RING, EtcdKeys.NEXT_TW_ID))
                .forEach(cluster.etcd::delete);
        cluster.start("b");
        cluster.awaitEpochs(10);
        before.forEach((twId, timeWheel) ->
                assertEquals(timeWheel.hashTag(), cluster.timeWheels().get(twId).hashTag()));
        assertEquals(5, cluster.state().nextNumber().value());
        assertEquals(4, cluster.state().ring().value().twIds().size());
    }

    @Test
    void aRestartedNodeGetsANewEpoch() {
        TestNode first = cluster.start("a");
        cluster.awaitFirstTimeWheels();
        cluster.kill(first, "a");
        TestNode second = cluster.start("a");
        cluster.awaitEpochs(2);
        assertEquals(4, second.events.size());
    }

    @Test
    void timeWheelsWaitForAReadyNode() {
        TestNode first = cluster.start("a");
        cluster.awaitFirstTimeWheels();
        TestNode second = cluster.node("b");
        second.module.membership().start();
        second.module.controller().start();
        first.close();
        Await.until(
                "unassigned",
                () ->
                        cluster.timeWheels().values().stream()
                                .allMatch(t -> t.status() == TimeWheelStatus.UNASSIGNED));
        second.module.membership().updateStatus(NodeStatus.READY);
        cluster.awaitEpochs(2);
        assertEquals(4, second.events.size());
    }

    private Set<String> runningIn(long epoch) {
        ClusterState state = cluster.state();
        Set<String> running = new HashSet<>();
        state.timeWheels()
                .forEach((twId, known) -> {
                    TimeWheelRecord timeWheel = known.value();
                    if (timeWheel.epoch() == epoch
                            && timeWheel.status() == TimeWheelStatus.RUNNING
                            && state.hasValidLeader(timeWheel)) {
                        running.add(twId);
                    }
                });
        return running;
    }

    private String damage(String key) {
        String valid = cluster.value(key);
        cluster.etcd.put(key, "{");
        return valid;
    }

    /**
     * @param before whether the next Controller has a mirror with the valid value
     */
    @ParameterizedTest
    @CsvSource({
        "timewheels/1,false", "config/next_tw_id,false", "ring,false",
        "timewheels/1,true", "config/next_tw_id,true", "ring,true"
    })
    void unreadableContentAffectsNothingElse(String key, boolean before) {
        TestNode first = cluster.start("a");
        cluster.awaitFirstTimeWheels();
        if (before) {
            cluster.start("b");
        }
        String valid = damage(key);
        first.close();
        if (!before) {
            cluster.start("b");
        }
        Set<String> others = new HashSet<>(Set.of("1", "2", "3", "4"));
        EtcdKeys.timeWheelOf(key).ifPresent(others::remove);
        Await.until("the others are running", () -> runningIn(2).equals(others));
        assertEquals("{", cluster.value(key));
        cluster.etcd.put(key, valid);
        cluster.awaitEpochs(2);
        assertEquals(5, cluster.state().nextNumber().value());
        assertEquals(1, cluster.state().ring().value().version());
    }

    /** Its former value is still in the mirror, and all of them are published together. */
    @Test
    void aTimeWheelDamagedDuringItsCreationDoesNotHoldUpTheOthers() {
        TestNode node = cluster.node("a");
        String key = EtcdKeys.timeWheel("1");
        AtomicReference<String> valid = new AtomicReference<>();
        node.store.before =
                keys -> {
                    if (keys.contains(EtcdKeys.RING) && valid.get() == null) {
                        valid.set(damage(key));
                    }
                };
        node.start();
        Await.until("published", () -> cluster.state().ring() != null);
        assertEquals(List.of("2", "3", "4"), cluster.state().ring().value().twIds());
        assertEquals("{", cluster.value(key));
        cluster.etcd.put(key, valid.get());
        cluster.awaitRunning();
        assertEquals(List.of("1", "2", "3", "4"), cluster.state().ring().value().twIds());
        assertEquals(2, cluster.state().ring().value().version());
    }

    /** The storage has been used with a greater epoch than the repaired record has. */
    @Test
    void comparesARepairedTimeWheelWithTheStorageAgain() {
        TestNode first = cluster.start("a");
        cluster.awaitFirstTimeWheels();
        String valid = damage(EtcdKeys.timeWheel("1"));
        first.close();
        cluster.start("b");
        Await.until("the others are running", () -> runningIn(2).size() == 3);
        cluster.storage.setEpoch("1", 9);
        cluster.etcd.put(EtcdKeys.timeWheel("1"), valid);
        cluster.awaitRunning();
        assertEquals(10, cluster.timeWheels().get("1").epoch());
        assertEquals(Set.of("2", "3", "4"), runningIn(2));
    }

    /** Only the repaired time wheel has to wait for the storage. */
    @Test
    void aFailoverDoesNotNeedTheStorageAfterARepair() {
        TestNode first = cluster.start("a");
        cluster.awaitFirstTimeWheels();
        String valid = damage(EtcdKeys.timeWheel("1"));
        first.close();
        TestNode controller = cluster.start("b");
        Await.until("the others are running", () -> runningIn(2).size() == 3);
        cluster.storage.failures.set(Integer.MAX_VALUE);
        cluster.etcd.put(EtcdKeys.timeWheel("1"), valid);
        Await.until(
                "the storage was asked", () -> cluster.storage.failures.get() < Integer.MAX_VALUE);
        unassign("2");
        Await.until("time wheel 2 works again", () -> controller.events.contains("+2@3"));
        assertEquals(valid, cluster.value(EtcdKeys.timeWheel("1")));
        cluster.storage.failures.set(0);
        cluster.awaitRunning();
        assertEquals(2, cluster.timeWheels().get("1").epoch());
    }

    /** Neither restored nor replaced by new ones, until there is another Controller. */
    @Test
    void timeWheelsLostDuringATermWaitForTheNextController() {
        TestNode first = cluster.start("a");
        cluster.awaitFirstTimeWheels();
        Map<String, TimeWheelRecord> before = cluster.timeWheels();
        List<String> written = new CopyOnWriteArrayList<>();
        first.store.before = written::addAll;
        before.keySet().forEach(twId -> cluster.etcd.delete(EtcdKeys.timeWheel(twId)));
        Await.until("all are lost", () -> first.events.size() == 8);
        // Another change for the Controller, which finds a ready node and no time wheels.
        first.module.membership().updateStatus(NodeStatus.NOT_READY);
        Await.until("the status was written", () -> written.contains(EtcdKeys.node("a")));
        written.clear();
        first.module.membership().updateStatus(NodeStatus.READY);
        Await.until("the status was written", () -> written.contains(EtcdKeys.node("a")));
        assertEquals(1, first.metrics.elections.get());
        first.close();
        assertEquals(Map.of(), cluster.timeWheels());
        assertTrue(written.stream().noneMatch(key -> EtcdKeys.timeWheelOf(key).isPresent()));
        cluster.start("b");
        cluster.awaitRunning();
        assertEquals(before.keySet(), cluster.timeWheels().keySet());
        assertEquals(5, cluster.state().nextNumber().value());
    }

    @Test
    void closingEndsReadingTheStorage() {
        cluster.storage.save("1", "tw1-0", 4);
        cluster.storage.save("2", "tw2-0", 4);
        cluster.storage.save("3", "tw3-0", 4);
        CountDownLatch reading = new CountDownLatch(1);
        AtomicInteger epochs = new AtomicInteger();
        Thread closing = Thread.currentThread();
        cluster.storage.before =
                operation -> {
                    if (operation.equals("currentEpoch")) {
                        epochs.incrementAndGet();
                        reading.countDown();
                        Await.until(
                                "closing", () -> closing.getState() == Thread.State.TIMED_WAITING);
                    }
                };
        TestNode node = cluster.start("a");
        awaitWithoutLimit(reading);
        node.module.controller().close();
        assertEquals(1, epochs.get());
        assertEquals(Map.of(), cluster.timeWheels());
        assertNull(cluster.state().controller());
    }

    /** Otherwise it would go on with a storage that has been closed. */
    @Test
    void closingInterruptsAStorageThatDoesNotRespond() {
        CountDownLatch reading = new CountDownLatch(1);
        CountDownLatch interrupted = new CountDownLatch(1);
        cluster.storage.before =
                operation -> {
                    reading.countDown();
                    try {
                        new CountDownLatch(1).await();
                    } catch (InterruptedException e) {
                        interrupted.countDown();
                        throw new IllegalStateException(e);
                    }
                };
        TestNode node = cluster.start("a");
        awaitWithoutLimit(reading);
        node.module.controller().close();
        Await.until("interrupted", () -> interrupted.getCount() == 0);
    }

    /** The state of the thread is the same while closing waits, but not while this waits. */
    private static void awaitWithoutLimit(CountDownLatch latch) {
        try {
            latch.await();
        } catch (InterruptedException e) {
            throw new IllegalStateException(e);
        }
    }

    @Test
    void aSecondCloseWaitsForTheFirst() throws Exception {
        TestNode node = cluster.start("a");
        cluster.awaitFirstTimeWheels();
        CountDownLatch resigning = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        node.store.before =
                keys -> {
                    if (keys.contains(EtcdKeys.CONTROLLER)) {
                        resigning.countDown();
                        awaitWithoutLimit(release);
                    }
                };
        Thread first = Thread.ofPlatform().daemon().start(node::close);
        Await.until("resigning", () -> resigning.getCount() == 0);
        Thread second = Thread.ofPlatform().daemon().start(node::close);
        Await.until("the second one waits", () -> second.getState() == Thread.State.BLOCKED);
        release.countDown();
        assertTrue(first.join(Duration.ofSeconds(10)));
        assertTrue(second.join(Duration.ofSeconds(10)));
        assertTrue(node.metrics.gauges.isEmpty());
        assertNull(cluster.state().controller());
        assertTrue(cluster.state().nodes().isEmpty());
    }
}

// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.delaymesh.cluster.Cluster.Node;
import com.delaymesh.cluster.etcd.Condition;
import com.delaymesh.cluster.etcd.EtcdConfig;
import com.delaymesh.cluster.etcd.NodeStatus;
import com.delaymesh.cluster.etcd.TimeWheelRecord;
import com.delaymesh.common.HashRing;
import com.delaymesh.common.Leadership;
import com.delaymesh.common.TimeWheelLifecycle;
import java.time.Clock;
import java.time.Duration;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

/** Checks 1, 2, 4 and 9: the first time wheels are created exactly once. */
class InitializationTest {
    private static final Executor THREADS = task -> Thread.ofVirtual().start(task);

    private final Cluster cluster = new Cluster();

    @AfterEach
    void close() {
        cluster.close();
    }

    @Test
    void oneNode() {
        // Loading the classes does not count.
        try (Cluster first = new Cluster()) {
            first.start("a");
            first.waitUntilRunning();
        }
        long start = System.nanoTime();
        Node node = cluster.start("a");
        Waiting.until(Duration.ofSeconds(5), cluster::running, "all time wheels are running");
        assertTrue(System.nanoTime() - start < 5_000_000_000L);
        cluster.checkFirstTimeWheels();
        assertTrue(node.active());
        assertEquals(
                List.of("+1@1", "+2@1", "+3@1", "+4@1"), node.events.stream().sorted().toList());

        ClusterModule module = node.module;
        Waiting.until(Cluster.LIMIT, () -> module.view().ring().version() == 1, "ring");
        HashRing ring = module.view().ring();
        assertEquals(List.of("1", "2", "3", "4"), ring.twIds().stream().sorted().toList());
        for (String twId : ring.twIds()) {
            assertEquals(
                    new Leadership(
                            twId,
                            module.view().localNode().orElseThrow().endpoint(),
                            1,
                            TimeWheelLifecycle.ACTIVE),
                    module.view().leaderOf(twId).orElseThrow());
        }
        assertEquals(9000, module.view().localNode().orElseThrow().endpoint().grpcPort());
        assertEquals("a.test", module.view().localNode().orElseThrow().endpoint().host());
    }

    /** Nothing is created for a node that cannot work yet. */
    @Test
    void waitsForANodeThatIsReady() {
        Node node = cluster.node("a");
        node.module.membership().start();
        node.module.controller().start();
        Waiting.until(Cluster.LIMIT, node::active, "elected");
        Waiting.sleep(1_000);
        node.module.membership().updateStatus(NodeStatus.NOT_READY);
        Waiting.sleep(1_000);
        assertEquals(Set.of(), cluster.wheels().keySet());
        node.module.membership().updateStatus(NodeStatus.READY);
        cluster.checkFirstTimeWheels();
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 65})
    void rejectsAnInvalidNumberOfTimeWheels(int number) {
        assertThrows(IllegalArgumentException.class, () -> create(number, new Metrics()));
    }

    private ClusterModule create(int number, Metrics metrics) {
        return ClusterModule.create(
                new ClusterConfig(cluster.name, "a", "a.test", 9000, number),
                new EtcdConfig(List.of("http://127.0.0.1:" + Etcd.port()), null, null),
                cluster.storage,
                List.of(),
                metrics,
                Clock.systemUTC());
    }

    /** The other tests replace the connections to ETCD. */
    @Test
    void theModuleConnectsToEtcd() {
        try (ClusterModule module = create(4, new Metrics())) {
            module.membership().start();
            module.controller().start();
            module.membership().updateStatus(NodeStatus.READY);
            cluster.checkFirstTimeWheels();
        }
        assertEquals(Set.of(), Etcd.read(cluster.prefix + "nodes/").keySet());
    }

    @Test
    void createsAsManyTimeWheelsAsConfigured() {
        cluster.timeWheels = 64;
        cluster.start("a");
        cluster.checkFirstTimeWheels();
    }

    @Test
    void severalNodesAtTheSameTime() {
        Rounds.run(20, round -> startSeveralNodes());
    }

    private static void startSeveralNodes() {
        try (Cluster current = new Cluster()) {
            List<Node> nodes = List.of(current.node("a"), current.node("b"), current.node("c"));
            CompletableFuture.allOf(
                            nodes.stream()
                                    .map(node -> CompletableFuture.runAsync(node::start, THREADS))
                                    .toArray(CompletableFuture[]::new))
                    .join();
            current.checkFirstTimeWheels();
            Waiting.until(
                    Cluster.LIMIT,
                    () -> nodes.stream().filter(Node::active).count() == 1,
                    "one Controller");
            Set<Integer> workers = new HashSet<>();
            nodes.forEach(
                    node -> workers.add(node.module.view().localNode().orElseThrow().workerId()));
            assertEquals(3, workers.size());
            assertNotEquals(nodes.get(0).instance(), nodes.get(1).instance());
            long elections =
                    nodes.stream()
                            .flatMap(node -> node.store.commits.stream())
                            .filter(commit -> commit.done() && commit.changes("controller"))
                            .count();
            assertEquals(1, elections);
        }
    }

    enum Moment {
        BEFORE,
        AFTER
    }

    /**
     * The Controller ends right before or after one of its transactions. The other node completes
     * the work.
     */
    @ParameterizedTest
    @EnumSource(Moment.class)
    void anotherControllerContinues(Moment moment) {
        // The election, creating, 4 Leaders and publishing, with some of the 4 confirmations.
        Rounds.run(12, step -> endAt(moment, step));
    }

    private static void endAt(Moment moment, int step) {
        try (Cluster current = new Cluster()) {
            Node first = current.node("a");
            AtomicInteger number = new AtomicInteger();
            AtomicBoolean ended = new AtomicBoolean();
            Consumer<FaultyStore.Commit> end =
                    commit -> {
                        if (!commit.changes("nodes/") && number.incrementAndGet() == step) {
                            first.proxy.refuse(true);
                            ended.set(true);
                        }
                    };
            if (moment == Moment.BEFORE) {
                first.store.before = end;
            } else {
                first.store.after = end;
            }
            first.start();
            Waiting.until(
                    Cluster.LIMIT,
                    () -> ended.get() || current.running(),
                    "the first node ends or completes the work");
            first.crash();
            current.start("b");
            current.waitUntilRunning();
            assertEquals(4, current.wheels().size(), "step " + step);
            assertEquals(5, current.nextNumber(), "step " + step);
            assertEquals(1, current.ring().version(), "step " + step);
            assertEquals(4, current.storage.loadMeta().timeWheels().size(), "step " + step);
        }
    }

    /** The storage has to know a time wheel before it has a Leader. */
    @Test
    void savesTheMetadataFirst() {
        AtomicBoolean wrong = new AtomicBoolean();
        cluster.faulty.before =
                operation -> {
                    if (operation.equals("saveTimeWheel")) {
                        Waiting.sleep(300);
                        wrong.compareAndSet(
                                false,
                                cluster.wheels().values().stream()
                                                .filter(wheel -> wheel.leader() != null)
                                                .count()
                                        > cluster.storage.loadMeta().timeWheels().size());
                    }
                };
        cluster.start("a");
        cluster.checkFirstTimeWheels();
        assertEquals(false, wrong.get());
    }

    /** "Cannot be read" is not the same as "empty". */
    @Test
    void doesNothingWithoutTheStorage() {
        cluster.start("a");
        cluster.waitUntilRunning();
        cluster.stopNodes();
        cluster.loseHistory();
        cluster.faulty.down = true;
        Node node = cluster.start("b");
        Waiting.until(Cluster.LIMIT, node::active, "elected");
        Waiting.sleep(7_000);
        assertEquals(Set.of(), cluster.wheels().keySet());
        cluster.faulty.down = false;
        Waiting.until(Cluster.LIMIT, cluster::running, "continues");
        assertEquals(Set.of("1", "2", "3", "4"), cluster.wheels().keySet());
    }

    /** Section 6.3, rule 3. */
    @Test
    void theControllerChecksItsTermAndTheVersions() {
        Node first = cluster.start("a");
        cluster.start("b");
        cluster.waitUntilRunning();
        first.crash();
        cluster.waitUntilRunning();
        for (Node node : cluster.nodes) {
            for (FaultyStore.Commit commit : node.store.commits) {
                if (!commit.changes("timewheels/") && !commit.changes("ring")) {
                    continue;
                }
                boolean term =
                        commit.conditions().stream()
                                .anyMatch(condition ->
                                        condition instanceof Condition.SameCreation same
                                                && same.key().equals("controller"));
                assertTrue(term || confirmsOnly(commit), commit.toString());
                for (var write : commit.writes()) {
                    String key = FaultyStore.key(write);
                    assertTrue(
                            commit.conditions().stream().anyMatch(c -> checks(c, key)),
                            commit.toString());
                }
            }
        }
    }

    private static boolean checks(Condition condition, String key) {
        return switch (condition) {
            case Condition.Absent absent -> absent.key().equals(key);
            case Condition.Unchanged unchanged -> unchanged.key().equals(key);
            case Condition.SameCreation same -> false;
        };
    }

    /** The Leader itself reports that it has started. */
    private static boolean confirmsOnly(FaultyStore.Commit commit) {
        return commit.writes().size() == 1
                && commit.writes().getFirst() instanceof com.delaymesh.cluster.etcd.Write.Put put
                && put.key().startsWith("timewheels/")
                && TimeWheelRecord.parse(put.value()).status()
                        == com.delaymesh.cluster.etcd.TimeWheelStatus.RUNNING;
    }
}

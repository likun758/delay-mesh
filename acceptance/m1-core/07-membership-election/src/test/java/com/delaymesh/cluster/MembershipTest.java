// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.delaymesh.cluster.Cluster.Node;
import com.delaymesh.cluster.etcd.NodeRecord;
import com.delaymesh.cluster.etcd.NodeStatus;
import com.delaymesh.cluster.etcd.TimeWheelRecord;
import com.delaymesh.cluster.etcd.TimeWheelStatus;
import com.delaymesh.common.LocalNode;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Collectors;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/** Checks 3, 5 and 6: nodes come and go. */
class MembershipTest {
    private final Cluster cluster = new Cluster();

    @AfterEach
    void close() {
        cluster.close();
    }

    private NodeRecord registration(String id) {
        String json = Etcd.read(cluster.prefix + "nodes/").get(id);
        return json == null ? null : NodeRecord.parse(json);
    }

    private Map<String, Long> epochs() {
        return cluster.wheels().entrySet().stream()
                .collect(Collectors.toMap(Map.Entry::getKey, e -> e.getValue().epoch()));
    }

    @Test
    void reportsTheStatus() {
        Node node = cluster.node("a");
        node.module.membership().start();
        assertEquals(NodeStatus.STARTING, registration("a").status());
        assertTrue(node.module.membership().connected());
        node.module.membership().updateStatus(NodeStatus.READY);
        Waiting.until(Cluster.LIMIT, () -> registration("a").status() == NodeStatus.READY, "ready");
        node.proxy.refuse(true);
        node.module.membership().updateStatus(NodeStatus.NOT_READY);
        Waiting.until(Cluster.LIMIT, () -> !node.module.membership().connected(), "disconnected");
        node.proxy.refuse(false);
        Waiting.until(
                Cluster.LIMIT,
                () ->
                        registration("a") != null
                                && registration("a").status() == NodeStatus.NOT_READY,
                "the status is written later");
    }

    @Test
    void aNodeTakesOverWhatAFailedNodeLed() {
        Node first = cluster.start("a");
        cluster.waitUntilRunning();
        Node second = cluster.start("b");
        first.crash();
        cluster.waitUntilRunning();
        cluster.wheels()
                .forEach((id, wheel) -> {
                    assertEquals("b", wheel.leader());
                    assertEquals(2, wheel.epoch());
                });
        assertTrue(second.active());
        assertEquals(1, cluster.ring().version());
        assertEquals(
                List.of("+1@2", "+2@2", "+3@2", "+4@2"), second.events.stream().sorted().toList());
    }

    /**
     * The Leaders of a failed node are distributed among all the others that are ready. Since
     * iteration 11, a node may first get all of them because it was their Follower, and the
     * Controller balances them when no node has changed for 30 seconds. It may also have added time
     * wheels by then.
     */
    @Test
    void distributesTheLeadersOfAFailedNode() {
        Node first = cluster.start("a");
        cluster.waitUntilRunning();
        cluster.start("b");
        cluster.start("c");
        Node notReady = cluster.node("0");
        notReady.module.membership().start();
        Waiting.until(Cluster.LIMIT, () -> registration("c") != null, "registered");
        Waiting.until(Cluster.LIMIT, () -> registration("c").status() == NodeStatus.READY, "ready");
        Waiting.until(Cluster.LIMIT, () -> registration("b").status() == NodeStatus.READY, "ready");
        first.crash();
        cluster.waitUntilRunning();
        assertFalse(leaders().containsKey("0"), "a node that is not ready was chosen");
        // Nothing is balanced as long as a node is not ready.
        notReady.crash();
        Waiting.until(
                Duration.ofSeconds(60),
                () ->
                        leaders().keySet().equals(Set.of("b", "c"))
                                && leaders().get("b").equals(leaders().get("c")),
                "distributed evenly");
    }

    private Map<String, Long> leaders() {
        return cluster.wheels().values().stream()
                .filter(wheel -> wheel.leader() != null)
                .collect(Collectors.groupingBy(TimeWheelRecord::leader, Collectors.counting()));
    }

    @Test
    void aNodeThatIsNotReadyKeepsItsTimeWheels() {
        Node node = cluster.start("a");
        cluster.waitUntilRunning();
        cluster.start("b");
        node.module.membership().updateStatus(NodeStatus.NOT_READY);
        Waiting.until(
                Cluster.LIMIT, () -> registration("a").status() == NodeStatus.NOT_READY, "status");
        Waiting.sleep(6_000);
        assertEquals(Set.of(1L), Set.copyOf(epochs().values()));
        cluster.wheels().values().forEach(wheel -> assertEquals("a", wheel.leader()));
    }

    /** Without any other node, the time wheels wait until one is ready. */
    @Test
    void timeWheelsWaitForANode() {
        cluster.start("a");
        cluster.waitUntilRunning();
        Node waiting = cluster.node("b");
        waiting.module.membership().start();
        waiting.module.controller().start();
        cluster.nodes.getFirst().crash();
        Waiting.until(
                Cluster.LIMIT,
                () ->
                        cluster.wheels().values().stream()
                                .allMatch(w -> w.status() == TimeWheelStatus.UNASSIGNED),
                "unassigned");
        Waiting.until(
                Cluster.LIMIT,
                () -> waiting.module.view().leaderOf("1").isEmpty(),
                "there is no Leader");
        waiting.module.membership().updateStatus(NodeStatus.READY);
        cluster.waitUntilRunning();
        assertEquals(Set.of(2L), Set.copyOf(epochs().values()));
    }

    /** The new process has the same name, but knows nothing about the messages. */
    @Test
    void aRestartedNodeTakesOverAgain() {
        Node first = cluster.start("a");
        cluster.waitUntilRunning();
        String instance = first.instance();
        first.crash();
        Node second = cluster.start("a");
        assertNotEquals(instance, second.instance());
        cluster.waitUntilRunning();
        assertEquals(Set.of(2L), Set.copyOf(epochs().values()));
        assertEquals(4, second.events.size());
    }

    /** Nobody else could take over, so that the process goes on with the same epoch. */
    @Test
    void keepsItsTimeWheelsWhenOnlyTheLeaseExpires() {
        Node node = cluster.start("a");
        cluster.waitUntilRunning();
        LocalNode before = node.module.view().localNode().orElseThrow();
        List<String> events = List.copyOf(node.events);
        // The Controller of a single node is not active in the meantime.
        for (int i = 0; i < 3; i++) {
            Etcd.expire(cluster.prefix + "nodes/a");
            Waiting.until(Cluster.LIMIT, () -> registration("a") != null, "registered again");
            Waiting.until(Cluster.LIMIT, node::active, "elected again");
        }
        Waiting.sleep(1_000);
        assertEquals(before, node.module.view().localNode().orElseThrow());
        assertEquals(before.instanceId(), registration("a").instanceId());
        assertEquals(NodeStatus.READY, registration("a").status());
        assertEquals(Set.of(1L), Set.copyOf(epochs().values()));
        assertEquals(events, node.events);
    }

    /** Section 8.5 of the technical design: the epoch in the storage protects the messages. */
    @Test
    void keepsWorkingWithoutEtcd() {
        Node node = cluster.start("a");
        cluster.waitUntilRunning();
        List<String> events = List.copyOf(node.events);
        Waiting.until(Cluster.LIMIT, () -> node.module.view().ring().version() == 1, "ring");
        node.proxy.refuse(true);
        Waiting.until(Cluster.LIMIT, () -> !node.module.membership().connected(), "disconnected");
        Waiting.sleep(3_000);
        assertEquals(events, node.events);
        assertTrue(node.module.view().leaderOf("1").isPresent());
        assertEquals(1, node.module.view().ring().version());
        node.proxy.refuse(false);
        Waiting.until(Cluster.LIMIT, node.module.membership()::connected, "connected");
        Waiting.sleep(1_000);
        assertEquals(events, node.events);
        assertEquals(Set.of(1L), Set.copyOf(epochs().values()));
    }

    /** The registration was successful, but the node does not know it. */
    @Test
    void itsOwnRegistrationIsNotAConflict() {
        Node node = cluster.node("a");
        AtomicBoolean lost = new AtomicBoolean();
        node.store.after =
                commit -> {
                    if (commit.done()
                            && commit.changes("nodes/")
                            && lost.compareAndSet(false, true)) {
                        node.proxy.refuse(true);
                        Thread.ofVirtual()
                                .start(() -> {
                                    // Longer than the limit of one operation.
                                    Waiting.sleep(3_000);
                                    node.proxy.refuse(false);
                                });
                        node.store.readAll();
                    }
                };
        long start = System.nanoTime();
        node.start();
        assertTrue(lost.get());
        assertTrue(System.nanoTime() - start < 15_000_000_000L, "treated as a conflict");
        cluster.waitUntilRunning();
        assertEquals(1, Etcd.read(cluster.prefix + "workers/").size());
        // It must still be there when a lease that is not used any more has expired.
        Waiting.sleep(8_000);
        assertEquals(node.instance(), registration("a").instanceId());
        assertEquals(1, Etcd.read(cluster.prefix + "workers/").size());
    }

    @Test
    void waitsForANodeWithTheSameName() throws Exception {
        Node first = cluster.start("a");
        cluster.waitUntilRunning();
        Node second = cluster.node("a");
        CompletableFuture<Void> started = CompletableFuture.runAsync(second::start);
        Waiting.sleep(3_000);
        assertFalse(started.isDone());
        assertEquals(first.instance(), registration("a").instanceId());
        first.close();
        started.get(5, TimeUnit.SECONDS);
        cluster.waitUntilRunning();
        assertEquals(second.instance(), registration("a").instanceId());
    }

    @Test
    void failsWhenTheSameNameStaysInUse() {
        Node first = cluster.start("a");
        cluster.waitUntilRunning();
        Node second = cluster.node("a");
        long start = System.nanoTime();
        assertThrows(IllegalStateException.class, () -> second.module.membership().start());
        Duration duration = Duration.ofNanos(System.nanoTime() - start);
        assertTrue(duration.toSeconds() >= 28 && duration.toSeconds() < 40, duration.toString());
        assertEquals(first.instance(), registration("a").instanceId());
        assertEquals(4, first.events.size());
    }

    /** A process that stood still in the middle of a write must not change anything afterwards. */
    @Test
    void aFormerControllerCannotWrite() {
        cluster.start("a");
        cluster.waitUntilRunning();
        Node former = cluster.nodes.getFirst();
        Node second = cluster.start("b");
        Node third = cluster.start("c");
        AtomicBoolean holding = new AtomicBoolean();
        AtomicBoolean release = new AtomicBoolean();
        former.store.before =
                commit -> {
                    if (commit.changes("timewheels/")) {
                        holding.set(true);
                        Waiting.until(Duration.ofMinutes(1), release::get, "released");
                    }
                };
        // Gives the Controller something to do.
        String key = cluster.prefix + "timewheels/1";
        TimeWheelRecord wheel = cluster.wheels().get("1");
        Etcd.put(
                key,
                new TimeWheelRecord(
                                null,
                                null,
                                null,
                                wheel.hashTag(),
                                wheel.epoch(),
                                TimeWheelStatus.UNASSIGNED,
                                wheel.switchReason(),
                                wheel.lifecycle(),
                                Map.of())
                        .toJson());
        Waiting.until(Cluster.LIMIT, holding::get, "the Controller is writing");
        int before = former.store.commits.size();
        former.proxy.refuse(true);
        Etcd.expire(cluster.prefix + "nodes/a");
        Waiting.until(Cluster.LIMIT, () -> second.active() || third.active(), "another one");
        cluster.waitUntilRunning();
        Map<String, Long> epochs = epochs();
        former.proxy.refuse(false);
        // The connection has to work again, so that the condition decides and not the network.
        Waiting.until(Cluster.LIMIT, former.module.membership()::connected, "connected again");
        release.set(true);
        Waiting.sleep(3_000);
        assertFalse(former.active());
        former.store.commits.stream()
                .skip(before)
                .filter(commit -> commit.changes("timewheels/"))
                .forEach(commit -> assertFalse(commit.done(), commit.toString()));
        assertEquals(epochs, epochs());
    }

    /** Another node can continue at once. */
    @Test
    void aClosedNodeLeaves() {
        Node first = cluster.start("a");
        cluster.waitUntilRunning();
        Node second = cluster.start("b");
        first.events.clear();
        first.close();
        assertEquals(
                List.of("-1@1", "-2@1", "-3@1", "-4@1"), first.events.stream().sorted().toList());
        assertEquals(null, registration("a"));
        Waiting.until(Duration.ofSeconds(4), second::active, "elected");
        cluster.waitUntilRunning();
        first.close();
    }

    /** Only the role of the Controller ends. */
    @Test
    void aClosedControllerResigns() {
        Node first = cluster.start("a");
        cluster.waitUntilRunning();
        Node second = cluster.start("b");
        first.module.controller().close();
        assertFalse(first.active());
        Waiting.until(Duration.ofSeconds(4), second::active, "elected");
        assertEquals(first.instance(), registration("a").instanceId());
        assertEquals(4, first.events.size());
    }

    @Test
    void closingEndsAStartWithoutEtcd() {
        Node node = cluster.node("a");
        node.proxy.refuse(true);
        closingEndsTheStart(node);
    }

    @Test
    void closingEndsAStartThatWaitsForTheName() {
        cluster.start("a");
        closingEndsTheStart(cluster.node("a"));
    }

    private static void closingEndsTheStart(Node node) {
        CompletableFuture<Void> start =
                CompletableFuture.runAsync(() -> node.module.membership().start());
        Waiting.sleep(2_000);
        assertFalse(start.isDone());
        node.module.close();
        ExecutionException e =
                assertThrows(ExecutionException.class, () -> start.get(5, TimeUnit.SECONDS));
        assertInstanceOf(IllegalStateException.class, e.getCause());
    }
}

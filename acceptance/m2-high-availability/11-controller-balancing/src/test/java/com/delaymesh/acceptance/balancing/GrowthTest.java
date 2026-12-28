// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.balancing;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.delaymesh.acceptance.balancing.Cluster.Node;
import com.delaymesh.cluster.etcd.NodeStatus;
import com.delaymesh.cluster.etcd.TimeWheelRecord;
import com.delaymesh.cluster.etcd.TimeWheelStatus;
import com.delaymesh.common.SwitchReason;
import com.delaymesh.common.TimeWheelLifecycle;
import java.time.Duration;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/** Sections 4.1 to 4.4 of the spec: more nodes get their share, but only when they stay. */
class GrowthTest {
    private static final Duration AFTER_THE_WAIT = Duration.ofSeconds(60);

    private final Cluster cluster = new Cluster();

    @AfterEach
    void close() {
        cluster.close();
    }

    private Map<String, String> leaders() {
        Map<String, String> leaders = new TreeMap<>();
        cluster.wheels().forEach((id, wheel) -> leaders.put(id, wheel.leader()));
        return leaders;
    }

    @Test
    void aSecondNodeGetsItsShare() {
        cluster.start("a");
        cluster.untilActive(4, Cluster.LIMIT);
        cluster.start("b");
        Map<String, String> before = leaders();
        // A Follower is assigned at once, everything else waits.
        cluster.until(
                Duration.ofSeconds(5),
                wheels -> wheels.values().stream().allMatch(w -> "b".equals(w.follower())));
        Waiting.sleep(22_000);
        assertEquals(before, leaders());
        assertEquals(8, cluster.untilPublished(1, AFTER_THE_WAIT).twIds().size());
        cluster.untilActive(8, Cluster.LIMIT);
        assertEquals(Map.of("a", 4, "b", 4), cluster.count(TimeWheelRecord::leader));
        cluster.until(
                Cluster.LIMIT,
                wheels -> Map.of("a", 4, "b", 4).equals(cluster.count(TimeWheelRecord::follower)));
        // All of them were published together.
        assertEquals(2, cluster.ring().version());
        assertEquals(9, cluster.nextNumber());
        cluster.check();
    }

    /** Neither the time wheels nor their number change while the nodes restart one by one. */
    @Test
    void nothingIsBalancedWhileNodesComeAndGo() {
        cluster.prepare(8);
        cluster.start("a");
        cluster.untilActive(8, Cluster.LIMIT);
        Node b = cluster.start("b");
        for (int i = 0; i < 2; i++) {
            Waiting.sleep(20_000);
            assertEquals(Map.of("a", 8), cluster.count(TimeWheelRecord::leader));
            b.close();
            cluster.untilActive(8, Cluster.LIMIT);
            b = cluster.start("b");
        }
        assertEquals(Map.of("a", 8), cluster.count(TimeWheelRecord::leader));
        assertEquals(8, cluster.wheels().size());
        assertEquals(1, cluster.ring().version());
    }

    /** It might recover, or it is about to leave. */
    @ParameterizedTest
    @EnumSource(names = {"NOT_READY", "DRAINING"})
    void nothingIsBalancedWhileANodeIsNotReady(NodeStatus status) {
        cluster.start("a");
        cluster.untilActive(4, Cluster.LIMIT);
        Node b = cluster.start("b");
        Node c = cluster.start("c");
        c.module.membership().updateStatus(status);
        Waiting.sleep(40_000);
        assertEquals(Map.of("a", 4), cluster.count(TimeWheelRecord::leader));
        assertEquals(Map.of("b", 4), cluster.count(TimeWheelRecord::follower));
        assertEquals(4, cluster.wheels().size());
        assertTrue(b.events.isEmpty());
        if (status == NodeStatus.NOT_READY) {
            // It has to stay ready for as long as a new node.
            c.module.membership().updateStatus(NodeStatus.READY);
            Waiting.sleep(22_000);
            assertEquals(Map.of("a", 4), cluster.count(TimeWheelRecord::leader));
            cluster.untilActive(12, AFTER_THE_WAIT);
        }
    }

    /** They return after 10 seconds, and moving them again would not help. */
    @Test
    void nothingIsMovedToANodeThatCannotTakeOver() {
        cluster.prepare(8);
        cluster.start("a");
        cluster.untilActive(8, Cluster.LIMIT);
        Node b = cluster.start("b");
        AtomicLong first = new AtomicLong();
        Set<String> tried = ConcurrentHashMap.newKeySet();
        b.acquiring =
                twId -> {
                    first.compareAndSet(0, System.nanoTime());
                    tried.add(twId);
                    throw new IllegalStateException("cannot take over");
                };
        Waiting.until(AFTER_THE_WAIT, () -> tried.size() == 2, () -> "" + cluster.wheels());
        cluster.until(
                Duration.ofSeconds(14),
                wheels ->
                        tried.stream()
                                .map(wheels::get)
                                .allMatch(wheel ->
                                        "a".equals(wheel.leader())
                                                && wheel.status() == TimeWheelStatus.RUNNING));
        long took = (System.nanoTime() - first.get()) / 1_000_000;
        assertTrue(took >= 9_000, () -> "returned after " + took + " ms");
        cluster.until(
                Cluster.LIMIT,
                wheels -> Map.of("b", 8).equals(cluster.count(TimeWheelRecord::follower)));
        Map<String, TimeWheelRecord> before = cluster.wheels();
        tried.forEach(id -> assertEquals(SwitchReason.PLANNED, before.get(id).switchReason()));
        // Longer than a time wheel has to stay where it is.
        Waiting.sleep(70_000);
        assertEquals(before, cluster.wheels());
        assertEquals(2, tried.size());

        b.close();
        cluster.start("b");
        cluster.until(
                AFTER_THE_WAIT,
                wheels -> Map.of("a", 4, "b", 4).equals(cluster.count(TimeWheelRecord::leader)));
    }

    /** The node returns so soon that the time wheels moved before have to stay. */
    @Test
    void aTimeWheelIsNotMovedTwiceInAMinute() {
        cluster.prepare(8);
        cluster.start("a");
        cluster.untilActive(8, Cluster.LIMIT);
        Node b = cluster.start("b");
        cluster.until(AFTER_THE_WAIT, wheels -> ledBy("b").size() == 4);
        cluster.untilActive(8, Cluster.LIMIT);
        assertEquals(Set.of("1", "2", "3", "4"), ledBy("b"));
        b.crash();
        cluster.until(Cluster.LIMIT, wheels -> ledBy("b").isEmpty());
        cluster.start("b");
        cluster.until(AFTER_THE_WAIT, wheels -> ledBy("b").size() == 4);
        assertEquals(Set.of("5", "6", "7", "8"), ledBy("b"));
    }

    private Set<String> ledBy(String node) {
        Set<String> found = new TreeSet<>();
        cluster.wheels()
                .forEach((id, wheel) -> {
                    if (node.equals(wheel.leader())) {
                        found.add(id);
                    }
                });
        return found;
    }

    /** They have messages already, and creating others would leave too many. */
    @Test
    void retiringTimeWheelsAreUsedAgainFirst() throws Exception {
        cluster.prepare(8);
        cluster.start("a");
        cluster.untilActive(8, Cluster.LIMIT);
        for (int i = 1; i <= 8; i++) {
            for (int j = 1; j <= i; j++) {
                cluster.create("" + i, j, Duration.ofHours(1));
            }
        }
        cluster.controller().admin().shrink(1);
        assertEquals(4, cluster.in(TimeWheelLifecycle.RETIRING).size());
        long version = cluster.ring().version();
        cluster.start("b");
        assertEquals(version + 1, cluster.untilPublished(version, AFTER_THE_WAIT).version());
        cluster.untilActive(8, Cluster.LIMIT);
        assertEquals(9, cluster.nextNumber());
        cluster.check();
    }

    /** The first nodes that come back must not get all Followers. */
    @Test
    void anOutageDoesNotChangeTheFollowers() {
        cluster.prepare(12);
        for (String id : new String[] {"a", "b", "c"}) {
            cluster.start(id);
        }
        cluster.untilActive(12, Cluster.LIMIT);
        cluster.until(
                AFTER_THE_WAIT,
                wheels ->
                        Map.of("a", 4, "b", 4, "c", 4)
                                        .equals(cluster.count(TimeWheelRecord::leader))
                                && Map.of("a", 4, "b", 4, "c", 4)
                                        .equals(cluster.count(TimeWheelRecord::follower)));
        cluster.untilActive(12, Cluster.LIMIT);
        Map<String, TimeWheelRecord> before = cluster.wheels();
        cluster.nodes.forEach(Node::cut);
        cluster.nodes.forEach(node -> Etcd.expire(cluster.prefix + "nodes/" + node.id));
        Node first = cluster.controller();
        first.connect();
        Waiting.sleep(4_000);
        cluster.nodes.forEach(Node::connect);
        Waiting.until(
                Cluster.LIMIT,
                () -> Etcd.read(cluster.prefix + "nodes/").size() == 3,
                () -> "not all nodes are back");
        Waiting.sleep(12_000);
        assertEquals(before, cluster.wheels());
    }
}

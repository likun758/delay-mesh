// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.failover;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.delaymesh.acceptance.failover.Cluster.Node;
import com.delaymesh.cluster.etcd.NodeStatus;
import com.delaymesh.cluster.etcd.TimeWheelRecord;
import com.delaymesh.cluster.etcd.TimeWheelStatus;
import com.delaymesh.common.SwitchReason;
import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/** Sections 4.3 and 4.4: a node that is stopped hands over its time wheels. */
class HandoverTest {
    private final Cluster cluster = new Cluster();
    private final Node a = cluster.start("a");
    private final Node b = cluster.start("b");

    @AfterEach
    void close() {
        cluster.close();
    }

    private static boolean runs(TimeWheelRecord wheel) {
        return wheel.status() == TimeWheelStatus.RUNNING;
    }

    private static long millis(Runnable action) {
        long start = System.nanoTime();
        action.run();
        return (System.nanoTime() - start) / 1_000_000;
    }

    @Test
    void handsOverEverything() {
        Node c = cluster.start("c");
        cluster.followers(c, b);
        assertTrue(a.active());
        long took = millis(() -> assertTrue(a.drain(15)));
        assertTrue(took < 5_000, () -> "took " + took + " ms");
        cluster.wheels()
                .forEach((id, wheel) -> {
                    assertTrue(runs(wheel), wheel::toString);
                    assertEquals(2, wheel.epoch());
                    assertEquals(SwitchReason.PLANNED, wheel.switchReason());
                    assertEquals(Integer.parseInt(id) <= 2 ? "c" : "b", wheel.leader());
                    Node next = wheel.leader().equals("c") ? c : b;
                    assertTrue(
                            next.events.contains("+" + id + "@2 PLANNED"), next.events::toString);
                    Waiting.until(
                            Cluster.SOON,
                            () -> a.events.contains("-" + id + "@1"),
                            () -> "a was told " + a.events);
                });
        assertEquals(NodeStatus.DRAINING, a.status());
        assertTrue(a.active(), "resigns only when it is closed");
        Waiting.until(
                Cluster.SOON,
                () -> a.metrics.switches.size() == 4,
                () -> "reported " + a.metrics.switches);
        assertTrue(
                a.metrics.switches.stream().allMatch(s -> s.reason().equals("planned")),
                a.metrics.switches::toString);
    }

    @Test
    void aNodeThatIsLeavingDoesNotComeBack() {
        assertTrue(a.drain(15));
        a.membership().updateStatus(NodeStatus.READY);
        b.crash();
        cluster.until(Cluster.LIMIT, wheel -> wheel.status() == TimeWheelStatus.UNASSIGNED);
        Waiting.sleep(3_000);
        assertEquals(NodeStatus.DRAINING, a.status());
        cluster.until(Cluster.SOON, wheel -> wheel.leader() == null && wheel.epoch() == 2);
        assertFalse(a.drain(15), "nobody is left");
    }

    @Test
    void waitsUntilTheOthersAreRunning() {
        b.blocked = new CountDownLatch(1);
        CompletableFuture<Boolean> drained = a.drainInBackground(15);
        cluster.until(Cluster.SOON, wheel -> "b".equals(wheel.leader()));
        Waiting.sleep(2_000);
        assertFalse(drained.isDone());
        b.blocked.countDown();
        assertTrue(drained.join());
        cluster.until(Duration.ofMillis(1), HandoverTest::runs);
    }

    @Test
    void stopsWaitingAtTheLimit() {
        b.blocked = new CountDownLatch(1);
        long took = millis(() -> assertFalse(a.drain(3)));
        assertTrue(took >= 2_900 && took < 5_000, () -> "took " + took + " ms");
    }

    @Test
    void doesNotWaitWhenNobodyCanTakeOver() {
        b.report(NodeStatus.NOT_READY);
        long took = millis(() -> assertFalse(a.drain(15)));
        assertTrue(took < 3_000, () -> "took " + took + " ms");
        cluster.until(Duration.ofSeconds(1), wheel -> "a".equals(wheel.leader()) && runs(wheel));
    }

    @Test
    void stopsWaitingWhenNobodyIsLeft() {
        b.blocked = new CountDownLatch(1);
        CompletableFuture<Boolean> drained = a.drainInBackground(15);
        cluster.until(Cluster.SOON, wheel -> "b".equals(wheel.leader()));
        b.report(NodeStatus.NOT_READY);
        long took = millis(() -> assertFalse(drained.join()));
        assertTrue(took < 3_000, () -> "took " + took + " ms");
    }

    @Test
    void doesNotWaitWithoutEtcd() {
        a.cut();
        Waiting.until(Cluster.SOON, () -> !a.membership().connected(), () -> "still connected");
        long took = millis(() -> assertFalse(a.drain(15)));
        assertTrue(took >= 2_000 && took < 7_000, () -> "took " + took + " ms");
    }

    @Test
    void aNodeWithoutTimeWheelsLeavesAtOnce() {
        long took = millis(() -> assertTrue(b.drain(15)));
        assertTrue(took < 3_000, () -> "took " + took + " ms");
        assertEquals(NodeStatus.DRAINING, b.status());
    }

    /** Check 4, for a handover. The former Leader is leaving, so that it is not chosen again. */
    @Test
    void replacesANodeThatCannotTakeOver() {
        b.failing = true;
        CompletableFuture<Boolean> drained = a.drainInBackground(20);
        cluster.until(Cluster.SOON, wheel -> "b".equals(wheel.leader()));
        cluster.start("c", false);
        assertTrue(drained.join());
        for (int i = 1; i <= 4; i++) {
            cluster.check(i, "c", 3, SwitchReason.PLANNED);
        }
    }

    /** What the former Leader was delivering must not wait for the end of its lease. */
    @Test
    void theFormerLeaderDisappearsMeanwhile() {
        b.blocked = new CountDownLatch(1);
        // Another node has to do the work of the Controller.
        a.closeController();
        Waiting.until(Cluster.LIMIT, b::active, () -> "b is not the Controller");
        a.drainInBackground(15);
        cluster.until(Cluster.SOON, wheel -> "b".equals(wheel.leader()));
        a.crash();
        cluster.until(Cluster.SOON, wheel -> wheel.epoch() == 3);
        b.blocked.countDown();
        cluster.until(Cluster.SOON, HandoverTest::runs);
        for (int i = 1; i <= 4; i++) {
            cluster.check(i, "b", 3, SwitchReason.FAILOVER);
            assertTrue(b.events.contains("+" + i + "@3 FAILOVER"), b.events::toString);
        }
    }

    /** Neither of the two that were chosen since then has recovered its messages. */
    @Test
    void theFormerLeaderDisappearsAfterTwoAttempts() {
        a.closeController();
        Waiting.until(Cluster.LIMIT, b::active, () -> "b is not the Controller");
        b.failing = true;
        a.drainInBackground(30);
        cluster.until(Cluster.SOON, wheel -> "b".equals(wheel.leader()));
        Node c = cluster.start("c", false);
        c.blocked = new CountDownLatch(1);
        cluster.until(Cluster.LIMIT, wheel -> "c".equals(wheel.leader()) && wheel.epoch() == 3);
        a.crash();
        cluster.until(Cluster.SOON, wheel -> wheel.epoch() == 4);
        c.blocked.countDown();
        cluster.until(Cluster.SOON, HandoverTest::runs);
        for (int i = 1; i <= 4; i++) {
            cluster.check(i, "c", 4, SwitchReason.FAILOVER);
        }
    }

    /** It has not recovered the messages of the node that failed, so that this is no handover. */
    @Test
    void theNextLeaderLeavesBeforeItRuns() {
        Node c = cluster.start("c");
        cluster.followers(b, c);
        b.blocked = new CountDownLatch(1);
        a.crash();
        cluster.until(Cluster.SOON, wheel -> !"a".equals(wheel.leader()));
        CompletableFuture<Boolean> drained = b.drainInBackground(15);
        cluster.until(Cluster.SOON, wheel -> "c".equals(wheel.leader()) && runs(wheel));
        assertTrue(drained.join());
        for (int i = 1; i <= 2; i++) {
            cluster.check(i, "c", 3, SwitchReason.FAILOVER);
            assertTrue(c.events.contains("+" + i + "@3 FAILOVER"), c.events::toString);
        }
    }

    /** Check 10. The new Controller does not know the former Leader, and plays safe. */
    @Test
    void anotherControllerReplacesTheNode() {
        Node c = cluster.start("c");
        cluster.followers(b, c);
        b.failing = true;
        a.drainInBackground(30);
        cluster.until(Cluster.SOON, wheel -> !"a".equals(wheel.leader()));
        a.closeController();
        Waiting.until(Cluster.LIMIT, () -> b.active() || c.active(), () -> "no Controller");
        Waiting.sleep(5_000);
        cluster.until(Duration.ofMillis(1), wheel -> wheel.epoch() == 2);
        cluster.until(Cluster.LIMIT, wheel -> "c".equals(wheel.leader()) && runs(wheel));
        for (int i = 1; i <= 2; i++) {
            cluster.check(i, "c", 3, SwitchReason.FAILOVER);
        }
    }
}

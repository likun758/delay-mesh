// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.failover;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.delaymesh.acceptance.failover.Cluster.Node;
import com.delaymesh.cluster.etcd.TimeWheelStatus;
import com.delaymesh.common.SwitchReason;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** Section 4.2: the nodes come back one after the other when ETCD was away. */
class ReturnTest {
    private final Cluster cluster = new Cluster();
    private final Node a = cluster.start("a");
    private final Node b = cluster.start("b");
    private final Node c = cluster.start("c");

    /** The Leader and the epoch of each time wheel. */
    private Map<String, String> before;

    /** Time wheels 1 and 2 belong to a, 3 to b and 4 to c. */
    @BeforeEach
    void spread() {
        cluster.lead(3, b);
        cluster.lead(4, c);
        Waiting.until(
                Cluster.SOON,
                () -> a.events.containsAll(List.of("-3@1", "-4@1")),
                () -> "a was told " + a.events);
        a.events.clear();
        before = leaders();
    }

    @AfterEach
    void close() {
        cluster.close();
    }

    private Map<String, String> leaders() {
        Map<String, String> leaders = new TreeMap<>();
        cluster.wheels()
                .forEach((id, wheel) -> leaders.put(id, wheel.leader() + "@" + wheel.epoch()));
        return leaders;
    }

    private void disconnectAll() {
        for (Node node : List.of(a, b, c)) {
            node.cut();
        }
        for (Node node : List.of(a, b, c)) {
            node.disconnect();
        }
        assertEquals(Map.of(), cluster.registered());
    }

    private void untilController(Node node) {
        Waiting.until(Cluster.LIMIT, node::active, () -> node.id + " is not the Controller");
    }

    @Test
    void nothingChangesWhenAllComeBack() {
        disconnectAll();
        a.connect();
        untilController(a);
        Waiting.sleep(1_000);
        b.connect();
        c.connect();
        Waiting.until(
                Cluster.LIMIT,
                () -> cluster.registered().size() == 3,
                () -> "registered " + cluster.registered());
        Waiting.sleep(12_000);
        assertEquals(before, leaders());
        for (Node node : List.of(a, b, c)) {
            assertTrue(
                    node.events.stream().noneMatch(event -> event.startsWith("-")),
                    node.events::toString);
        }
    }

    /** Check 8. */
    @Test
    void replacesOnlyTheNodeThatIsMissing() {
        disconnectAll();
        a.connect();
        untilController(a);
        Waiting.sleep(1_000);
        assertEquals(before, leaders());
        b.connect();
        // Even now it waits: usually, all nodes come back at almost the same time.
        Waiting.sleep(3_000);
        assertEquals(before, leaders());
        Waiting.until(
                Duration.ofSeconds(9),
                () ->
                        !"c".equals(cluster.wheel(4).leader())
                                && cluster.wheel(4).status() == TimeWheelStatus.RUNNING,
                () -> "time wheel " + cluster.wheel(4));
        assertEquals(3, cluster.wheel(4).epoch());
        assertEquals(SwitchReason.FAILOVER, cluster.wheel(4).switchReason());
        for (int i = 1; i <= 3; i++) {
            assertEquals(before.get("" + i), leaders().get("" + i));
        }
    }

    /** Two of three are back before anybody can look, so that most of the nodes are registered. */
    @Test
    void waitsForANodeThatIsOnlyALittleLater() {
        disconnectAll();
        cluster.preventControllers();
        b.connect();
        c.connect();
        Waiting.until(
                Cluster.LIMIT,
                () -> cluster.registered().size() == 2,
                () -> "registered " + cluster.registered());
        long start = System.nanoTime();
        cluster.allowControllers();
        Waiting.until(Cluster.LIMIT, () -> b.active() || c.active(), () -> "no Controller");
        while (System.nanoTime() - start < 5_000_000_000L) {
            assertEquals(before, leaders());
            Waiting.sleep(100);
        }
        // It does not come back at all.
        Waiting.until(
                Duration.ofSeconds(9),
                () -> !"a".equals(cluster.wheel(1).leader()),
                () -> "time wheel " + cluster.wheel(1));
        cluster.until(Cluster.SOON, wheel -> wheel.status() == TimeWheelStatus.RUNNING);
        cluster.check(1, cluster.wheel(1).leader(), 2, SwitchReason.FAILOVER);
        assertEquals(before.get("3"), leaders().get("3"));
        assertEquals(before.get("4"), leaders().get("4"));
    }

    /** All of them were paused, for example, so that only the leases have ended. */
    @Test
    void waitsAfterTheRegistrationsHaveExpired() {
        cluster.preventControllers();
        a.disconnect();
        b.expire();
        c.expire();
        // They come back by themselves.
        Waiting.until(
                Cluster.LIMIT,
                () -> cluster.registered().keySet().equals(Set.of("b", "c")),
                () -> "registered " + cluster.registered());
        cluster.allowControllers();
        Waiting.until(Cluster.LIMIT, () -> b.active() || c.active(), () -> "no Controller");
        Waiting.sleep(3_000);
        assertEquals(before, leaders());
        Waiting.until(
                Duration.ofSeconds(12),
                () -> !"a".equals(cluster.wheel(1).leader()),
                () -> "time wheel " + cluster.wheel(1));
    }

    /** The registration of the Controller has survived, but another one has not. */
    @Test
    void waitsAfterTheControllerWasDisconnected() {
        assertTrue(a.active());
        a.cut();
        Waiting.until(
                Cluster.SOON, () -> !a.membership().connected(), () -> "a is still connected");
        b.disconnect();
        a.connect();
        Waiting.until(Cluster.LIMIT, () -> a.membership().connected(), () -> "a is disconnected");
        Waiting.sleep(3_000);
        assertEquals(before, leaders());
        b.connect();
        Waiting.until(
                Cluster.LIMIT,
                () -> cluster.registered().size() == 3,
                () -> "registered " + cluster.registered());
        Waiting.sleep(10_000);
        assertEquals(before, leaders());
    }

    /** At first, everybody seems to be there. */
    @Test
    void waitsForARegistrationThatEndsAfterTheInterruption() {
        assertTrue(a.active());
        a.cut();
        Waiting.until(
                Cluster.SOON, () -> !a.membership().connected(), () -> "a is still connected");
        a.connect();
        Waiting.until(Cluster.LIMIT, () -> a.membership().connected(), () -> "a is disconnected");
        Waiting.sleep(1_000);
        b.disconnect();
        Waiting.sleep(3_000);
        assertEquals(before, leaders());
        b.connect();
        Waiting.until(
                Cluster.LIMIT,
                () -> cluster.registered().size() == 3,
                () -> "registered " + cluster.registered());
        Waiting.sleep(6_000);
        assertEquals(before, leaders());
    }

    /** An interruption is a reason to wait, but not again and again for the same node. */
    @Test
    void repeatedInterruptionsDoNotPreventAFailover() {
        // It would take over the work of the Controller, and has no reason to wait.
        c.closeController();
        interruptTheController();
        b.crash();
        long start = System.nanoTime();
        Waiting.sleep(7_500);
        assertEquals(before, leaders());
        long interrupted = System.nanoTime();
        interruptTheController();
        // The time without a connection does not count.
        long limit = 10_000 + millisSince(interrupted) - millisSince(start) + 4_000;
        Waiting.until(
                Duration.ofMillis(limit),
                () -> !"b".equals(cluster.wheel(3).leader()),
                () -> "time wheel " + cluster.wheel(3));
    }

    private void interruptTheController() {
        a.cut();
        Waiting.until(
                Cluster.SOON, () -> !a.membership().connected(), () -> "a is still connected");
        a.connect();
        Waiting.until(Cluster.LIMIT, () -> a.membership().connected(), () -> "a is disconnected");
    }

    private static long millisSince(long start) {
        return (System.nanoTime() - start) / 1_000_000;
    }

    /** Another process has the name of the former one, which therefore does not exist any more. */
    @Test
    void doesNotWaitForANodeThatHasRestarted() {
        disconnectAll();
        a.crash();
        Node restarted = cluster.start("a", false);
        cluster.until(
                Cluster.LIMIT,
                wheel ->
                        !"a".equals(wheel.leader())
                                || wheel.status() == TimeWheelStatus.RUNNING
                                        && restarted.instance().equals(wheel.leaderInstance()));
        assertEquals(before.get("3"), leaders().get("3"));
        assertEquals(before.get("4"), leaders().get("4"));
        cluster.check(1, "a", 2, SwitchReason.FAILOVER);
        cluster.check(2, "a", 2, SwitchReason.FAILOVER);
    }

    /** It leads nothing, but it is one of the nodes that are missing. */
    @Test
    void countsANodeThatOnlyFollows() {
        cluster.lead(3, a);
        for (int i = 1; i <= 4; i++) {
            cluster.lead(i, a);
            cluster.follower(i, "b");
        }
        before = leaders();
        a.cut();
        b.cut();
        // In the other order, only the Leader would be missing for a moment, which is no reason to
        // wait.
        b.disconnect();
        a.disconnect();
        untilController(c);
        Waiting.sleep(6_000);
        assertEquals(before, leaders());
        cluster.until(
                Duration.ofSeconds(9),
                wheel -> "c".equals(wheel.leader()) && wheel.status() == TimeWheelStatus.RUNNING);
    }

    @Test
    void doesNotWaitForever() {
        disconnectAll();
        a.connect();
        untilController(a);
        Waiting.sleep(6_000);
        assertEquals(before, leaders());
        cluster.until(
                Duration.ofSeconds(9),
                wheel -> "a".equals(wheel.leader()) && wheel.status() == TimeWheelStatus.RUNNING);
        assertEquals(before.get("1"), leaders().get("1"));
    }

    /** The one that was away for longer than the others finds its time wheels gone. */
    @Test
    void aNodeThatComesBackLaterStopsItsTimeWheels() {
        b.disconnect();
        Waiting.until(
                Cluster.SOON,
                () -> !"b".equals(cluster.wheel(3).leader()),
                () -> "time wheel " + cluster.wheel(3));
        Waiting.sleep(1_000);
        String lost = "-3@2";
        assertTrue(!b.events.contains(lost), "cannot know it yet");
        b.connect();
        Waiting.until(Cluster.LIMIT, () -> b.events.contains(lost), () -> "told " + b.events);
        assertEquals(3, cluster.wheel(3).epoch());
    }
}

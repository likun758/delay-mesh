// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.failover;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.delaymesh.acceptance.failover.Cluster.Node;
import com.delaymesh.cluster.etcd.NodeStatus;
import com.delaymesh.cluster.etcd.TimeWheelStatus;
import com.delaymesh.common.SwitchReason;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/** Section 4.1: who takes over from a node that has failed. */
class FailoverTest {
    private final Cluster cluster = new Cluster();
    private final Node a = cluster.start("a");
    private final Node b = cluster.start("b");
    private final Node c = cluster.start("c");

    @AfterEach
    void close() {
        cluster.close();
    }

    @Test
    void theFollowerTakesOver() {
        cluster.followers(c, b);
        a.crash();
        cluster.untilTakenFrom(a, Cluster.SOON);
        for (int i = 1; i <= 4; i++) {
            Node expected = i <= 2 ? c : b;
            cluster.check(i, expected.id, 2, SwitchReason.FAILOVER);
            assertNotEquals(expected.id, cluster.wheel(i).follower());
            assertTrue(
                    expected.events.contains("+" + i + "@2 FAILOVER"), expected.events::toString);
        }
    }

    @Test
    void aFollowerThatIsNotReadyIsNotChosen() {
        cluster.follower(1, "c");
        cluster.follower(2, "gone");
        c.report(NodeStatus.NOT_READY);
        a.crash();
        cluster.untilTakenFrom(a, Cluster.SOON);
        cluster.check(1, "b", 2, SwitchReason.FAILOVER);
        cluster.check(2, "b", 2, SwitchReason.FAILOVER);
    }

    @Test
    void theTimeWheelsAreSpread() {
        // Since iteration 11 they get Followers, which are spread as well, in much less than two
        // seconds. After a failure in between, one node could rightly lead more than the other.
        Waiting.sleep(2_000);
        cluster.until(
                Cluster.LIMIT,
                wheel ->
                        wheel.follower() == null
                                ? followedBy("b") + followedBy("c") == 0
                                : followedBy("b") == 2 && followedBy("c") == 2);
        a.crash();
        cluster.untilTakenFrom(a, Cluster.SOON);
        long first = cluster.wheels().values().stream().filter(w -> w.leader().equals("b")).count();
        assertEquals(2, first);
        assertEquals(List.of(), a.events.stream().filter(e -> e.contains("@2")).toList());
    }

    /** Check 4, for a failure. */
    @Test
    void replacesANodeThatCannotTakeOver() {
        cluster.followers(b, c);
        b.failing = true;
        a.crash();
        Waiting.until(
                Cluster.SOON,
                () ->
                        "b".equals(cluster.wheel(1).leader())
                                && "b".equals(cluster.wheel(2).leader()),
                () -> "led by " + cluster.wheels());
        Duration waited =
                Waiting.until(
                        Cluster.LIMIT,
                        () ->
                                cluster.wheels().values().stream()
                                        .allMatch(w -> w.leader().equals("c")),
                        () -> "led by " + cluster.wheels());
        assertTrue(waited.toMillis() > 8_000 && waited.toMillis() < 13_000, waited::toString);
        cluster.until(Cluster.SOON, wheel -> wheel.status() == TimeWheelStatus.RUNNING);
        for (int i = 1; i <= 4; i++) {
            cluster.check(i, "c", i <= 2 ? 3 : 2, SwitchReason.FAILOVER);
        }
        // Since the failure, and not since the last attempt.
        Waiting.until(
                Cluster.SOON,
                () -> longSwitches() == 2,
                () -> "reported " + b.metrics.switches + c.metrics.switches);
    }

    private long followedBy(String id) {
        return cluster.wheels().values().stream().filter(w -> id.equals(w.follower())).count();
    }

    private long longSwitches() {
        return Stream.of(b, c)
                .flatMap(node -> node.metrics.switches.stream())
                .filter(s -> s.duration().toMillis() > 9_000)
                .count();
    }

    /** Check 4: it is not only repeated once, and not with the same node. */
    @Test
    void triesOneNodeAfterTheOther() {
        cluster.lead(1, b);
        cluster.lead(2, b);
        cluster.lead(3, b);
        cluster.follower(4, "b");
        b.failing = true;
        c.failing = true;
        a.crash();
        Waiting.until(
                Duration.ofSeconds(30),
                () -> cluster.wheel(4).epoch() >= 4,
                () -> "time wheel " + cluster.wheel(4));
        b.failing = false;
        cluster.until(Cluster.SOON, wheel -> wheel.status() == TimeWheelStatus.RUNNING);
        cluster.check(4, "b", 4, SwitchReason.FAILOVER);
        assertTrue(c.events.contains("+4@3 FAILOVER"), c.events::toString);
    }

    /**
     * Check 4: the nodes that fail have the fewest Leaders, and still the other one gets its turn.
     */
    @Test
    void everyNodeGetsItsTurn() {
        Node d = cluster.start("d");
        for (int i = 2; i <= 4; i++) {
            cluster.lead(i, d);
        }
        b.failing = true;
        c.failing = true;
        cluster.follower(1, "b");
        a.crash();
        cluster.until(Duration.ofSeconds(35), wheel -> "d".equals(wheel.leader()));
        cluster.until(Cluster.SOON, wheel -> wheel.status() == TimeWheelStatus.RUNNING);
        cluster.check(1, "d", 4, SwitchReason.FAILOVER);
        assertTrue(b.events.contains("+1@2 FAILOVER"), b.events::toString);
        assertTrue(c.events.contains("+1@3 FAILOVER"), c.events::toString);
    }

    @Test
    void waitsForTheOnlyNodeThatIsLeft() {
        c.crash();
        b.failing = true;
        a.crash();
        cluster.until(Duration.ofSeconds(20), wheel -> "b".equals(wheel.leader()));
        Waiting.sleep(12_000);
        cluster.until(Cluster.SOON, wheel -> wheel.epoch() == 2);
        b.failing = false;
        cluster.until(Cluster.SOON, wheel -> wheel.status() == TimeWheelStatus.RUNNING);
    }

    /** Check 10. */
    @Test
    void anotherControllerContinues() {
        cluster.lead(1, b);
        cluster.follower(1, "c");
        c.blocked = new CountDownLatch(1);
        assertTrue(a.active());
        b.crash();
        Waiting.until(
                Cluster.SOON,
                () -> "c".equals(cluster.wheel(1).leader()),
                () -> "time wheel " + cluster.wheel(1));
        a.crash();
        Waiting.until(Cluster.LIMIT, c::active, () -> "c is not the Controller");
        c.blocked.countDown();
        cluster.until(
                Duration.ofSeconds(25),
                wheel -> "c".equals(wheel.leader()) && wheel.status() == TimeWheelStatus.RUNNING);
        cluster.check(1, "c", 3, SwitchReason.FAILOVER);
    }

    @Test
    void reportsHowLongASwitchTakes() {
        cluster.lead(1, c);
        assertTrue(a.active());
        assertEquals(List.of(), a.metrics.switches);
        b.blocked = new CountDownLatch(1);
        cluster.follower(1, "b");
        c.crash();
        Waiting.until(
                Cluster.SOON,
                () -> "b".equals(cluster.wheel(1).leader()),
                () -> "time wheel " + cluster.wheel(1));
        Waiting.sleep(1_000);
        b.blocked.countDown();
        Waiting.until(Cluster.SOON, () -> !a.metrics.switches.isEmpty(), () -> "not reported");
        // The controller checks everything again after 5 seconds.
        Waiting.sleep(6_000);
        assertEquals(1, a.metrics.switches.size());
        Metrics.Switch reported = a.metrics.switches.getFirst();
        assertEquals("failover", reported.reason());
        long millis = reported.duration().toMillis();
        assertTrue(millis >= 900 && millis < 5_000, reported::toString);
        assertEquals(List.of(), b.metrics.switches);
    }
}

// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster;

import static org.junit.jupiter.api.Assertions.assertEquals;

import com.delaymesh.cluster.etcd.NodeStatus;
import com.delaymesh.common.SwitchReason;
import com.delaymesh.common.TimeWheelLifecycle;
import java.util.OptionalLong;
import java.util.Set;
import org.junit.jupiter.api.Test;

class AbsencesTest {
    private static final long SECOND = Absences.LIMIT / 10;

    private final PlannerFixture etcd = new PlannerFixture();
    private final Absences absences = new Absences();

    /** Each node leads a time wheel. */
    private void led(String... nodeIds) {
        for (int i = 0; i < nodeIds.length; i++) {
            etcd.timeWheel(
                    Integer.toString(i + 1),
                    PlannerFixture.timeWheel("follower", "none", 1, TimeWheelLifecycle.ACTIVE)
                            // The Follower of the fixture would count as another node.
                            .withLeader("follower", "none", 1, SwitchReason.FAILOVER)
                            .withLeader(nodeIds[i], nodeIds[i] + "-1", 1, SwitchReason.FAILOVER));
        }
    }

    private Set<String> awaitedAt(long second) {
        absences.observe(etcd.state(), Set.of(), second * SECOND);
        return absences.awaited(second * SECOND);
    }

    private void registered(String... nodeIds) {
        for (String nodeId : nodeIds) {
            etcd.node(nodeId, NodeStatus.READY);
        }
    }

    @Test
    void doesNotWaitForAMinority() {
        led("a", "b", "c");
        registered("b", "c");
        assertEquals(Set.of(), awaitedAt(0));
    }

    @Test
    void doesNotWaitForHalfOfTheNodes() {
        led("a", "a");
        registered("b");
        assertEquals(Set.of(), awaitedAt(0));
        assertEquals(OptionalLong.empty(), absences.nextDeadline(0));
    }

    @Test
    void waitsForTheMajorityUntilTheTimeIsOver() {
        led("a", "b", "c");
        registered("a");
        assertEquals(Set.of("b", "c"), awaitedAt(1));
        assertEquals(OptionalLong.of(11 * SECOND), absences.nextDeadline(SECOND));
        registered("b");
        // Now most of them are back, but usually the others follow.
        assertEquals(Set.of("c"), awaitedAt(5));
        assertEquals(Set.of("c"), awaitedAt(10));
        assertEquals(Set.of(), awaitedAt(11));
    }

    @Test
    void waitsAgainOnlyAfterEnoughNodesWereBack() {
        led("a", "b", "c", "d");
        registered("a");
        assertEquals(Set.of("b", "c", "d"), awaitedAt(0));
        assertEquals(Set.of(), awaitedAt(10));
        led("a", "b", "c", "e");
        assertEquals(Set.of(), awaitedAt(12), "e is missing as well, but there is no new reason");
        registered("b", "c", "e");
        assertEquals(Set.of(), awaitedAt(13));
        led("a", "x", "y", "z", "u", "v");
        assertEquals(Set.of("x", "y", "z", "u", "v"), awaitedAt(14));
    }

    @Test
    void stopsWaitingWhenAllAreBack() {
        led("a", "b", "c");
        registered("a");
        assertEquals(Set.of("b", "c"), awaitedAt(0));
        registered("b", "c");
        assertEquals(Set.of(), awaitedAt(1));
        led("d");
        assertEquals(Set.of(), awaitedAt(2));
    }

    @Test
    void waitsAfterAnInterruptionEvenIfAllSeemToBeThere() {
        led("a", "b", "c");
        registered("a", "b", "c");
        absences.interrupted(0);
        assertEquals(Set.of(), awaitedAt(0));
        led("a", "b", "c", "d");
        assertEquals(Set.of("d"), awaitedAt(3));
        assertEquals(OptionalLong.of(10 * SECOND), absences.nextDeadline(3 * SECOND));
        assertEquals(Set.of(), awaitedAt(10));
    }

    @Test
    void repeatedInterruptionsDoNotProlongTheTimeForANode() {
        led("a", "b", "c");
        registered("a", "b");
        absences.interrupted(0);
        assertEquals(Set.of("c"), awaitedAt(0));
        absences.interrupted(8 * SECOND);
        assertEquals(Set.of("c"), awaitedAt(9));
        assertEquals(OptionalLong.of(10 * SECOND), absences.nextDeadline(9 * SECOND));
        assertEquals(Set.of(), awaitedAt(10));
        // It was back for a moment, so it begins again.
        registered("c");
        assertEquals(Set.of(), awaitedAt(11));
        led("a", "b", "c", "d");
        assertEquals(Set.of("d"), awaitedAt(12));
    }

    @Test
    void aNodeThatOnlyFollowsCounts() {
        etcd.timeWheel("1", PlannerFixture.timeWheel("a", "a-1", 1, TimeWheelLifecycle.ACTIVE));
        registered("b");
        assertEquals(Set.of("a", "follower"), awaitedAt(0));
    }

    @Test
    void waitsForFormerLeadersToo() {
        led("a");
        registered("a");
        absences.interrupted(0);
        absences.observe(etcd.state(), Set.of("former"), 0);
        assertEquals(Set.of("former"), absences.awaited(SECOND));
    }
}

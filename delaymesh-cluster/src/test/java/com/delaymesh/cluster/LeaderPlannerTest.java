// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

import com.delaymesh.cluster.etcd.NodeStatus;
import com.delaymesh.cluster.etcd.TimeWheelRecord;
import com.delaymesh.cluster.etcd.TimeWheelStatus;
import com.delaymesh.common.SwitchReason;
import com.delaymesh.common.TimeWheelLifecycle;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;
import java.util.Set;
import org.junit.jupiter.api.Test;

/** The instance ID of each node is its ID and "-1". */
class LeaderPlannerTest {
    private static final long NOW = 77;
    private static final OptionalLong STARTED = OptionalLong.of(5);

    private final PlannerFixture etcd = new PlannerFixture();
    private final Map<String, Switchover> switchovers = new HashMap<>();
    private final Set<String> overdue = new HashSet<>();
    private final Set<String> unseen = new HashSet<>();
    private final Set<String> awaited = new HashSet<>();

    private void ready(String... nodeIds) {
        for (String nodeId : nodeIds) {
            etcd.node(nodeId, NodeStatus.READY);
        }
    }

    private void wheel(
            String twId, String leader, String follower, TimeWheelStatus status, SwitchReason why) {
        etcd.timeWheel(
                twId,
                new TimeWheelRecord(
                        leader,
                        leader == null ? null : leader + "-1",
                        follower,
                        "tag",
                        3,
                        status,
                        why,
                        TimeWheelLifecycle.ACTIVE,
                        Map.of()));
    }

    private void running(String twId, String leader, String follower) {
        wheel(twId, leader, follower, TimeWheelStatus.RUNNING, SwitchReason.FAILOVER);
    }

    private void switching(String twId, String leader, String former, SwitchReason reason) {
        wheel(twId, leader, null, TimeWheelStatus.SWITCHING, reason);
        Leader known = former == null ? null : new Leader(former, former + "-1");
        switchovers.put(twId, new Switchover(3, leader, known, Set.of(), STARTED));
    }

    private void failed(String twId, String... nodeIds) {
        Set<String> failed = new HashSet<>();
        for (String nodeId : nodeIds) {
            failed.add(nodeId + "-1");
        }
        Switchover known = switchovers.get(twId);
        switchovers.put(
                twId,
                new Switchover(
                        known.epoch(), known.leader(), known.former(), failed, known.startedAt()));
    }

    private List<Change> plan() {
        ClusterState state = etcd.state();
        Map<String, String> tags = new HashMap<>();
        state.timeWheels().keySet().forEach(twId -> tags.put(twId, "tag"));
        TermMetadata metadata =
                TermMetadata.EMPTY.withStored(new StoredTimeWheels(tags, Map.of(), 1));
        Progress progress = new Progress(switchovers, overdue, unseen, awaited, NOW);
        return new LeaderPlanner(state, metadata, progress).plan();
    }

    /** Executes the only change, and returns what is remembered about it. */
    private Switchover execute() {
        List<Change> changes = plan();
        assertEquals(1, changes.size(), changes::toString);
        etcd.execute(changes);
        return changes.getFirst().switchovers().get("1");
    }

    private void check(String leader, SwitchReason reason) {
        TimeWheelRecord timeWheel = etcd.timeWheel("1");
        assertEquals(leader, timeWheel.leader());
        assertEquals(leader + "-1", timeWheel.leaderInstance());
        assertEquals(reason, timeWheel.switchReason());
        assertEquals(4, timeWheel.epoch());
        assertEquals(TimeWheelStatus.SWITCHING, timeWheel.status());
    }

    @Test
    void theFollowerReplacesALeaderThatIsGone() {
        ready("b", "c");
        running("1", "a", "c");
        Switchover switchover = execute();
        check("c", SwitchReason.FAILOVER);
        assertNull(etcd.timeWheel("1").follower());
        Leader former = new Leader("a", "a-1");
        assertEquals(new Switchover(4, "c", former, Set.of(), OptionalLong.of(NOW)), switchover);
    }

    @Test
    void keepsAFollowerThatDoesNotTakeOver() {
        ready("b");
        etcd.node("c", NodeStatus.NOT_READY);
        running("1", "a", "c");
        execute();
        check("b", SwitchReason.FAILOVER);
        assertEquals("c", etcd.timeWheel("1").follower());
    }

    @Test
    void countsWhatItHasChosenBefore() {
        ready("b", "c");
        running("1", "a", "b");
        running("2", "a", null);
        running("3", "a", null);
        etcd.execute(plan());
        assertEquals("b", etcd.timeWheel("1").leader());
        assertEquals("c", etcd.timeWheel("2").leader());
        assertEquals("b", etcd.timeWheel("3").leader());
    }

    @Test
    void waitsForANodeThatMayComeBack() {
        ready("b");
        running("1", "a", "b");
        awaited.add("a");
        assertEquals(List.of(), plan());
        // Another process has its name, so there is nothing to wait for.
        etcd.node("a", NodeStatus.READY);
        etcd.timeWheel("1", etcd.timeWheel("1").withLeader("a", "a-0", 3, SwitchReason.FAILOVER));
        execute();
        check("b", SwitchReason.FAILOVER);
    }

    @Test
    void aLeavingNodeHandsOverEverythingAtOnce() {
        ready("b", "c");
        etcd.node("a", NodeStatus.DRAINING);
        running("1", "a", "c");
        running("2", "a", null);
        assertEquals(2, plan().size());
        etcd.execute(plan());
        check("c", SwitchReason.PLANNED);
        assertEquals("b", etcd.timeWheel("2").leader());
        assertEquals(SwitchReason.PLANNED, etcd.timeWheel("2").switchReason());
    }

    @Test
    void aLeavingNodeStaysIfThereIsNoOther() {
        etcd.node("a", NodeStatus.DRAINING);
        etcd.node("b", NodeStatus.NOT_READY);
        running("1", "a", "b");
        assertEquals(List.of(), plan());
    }

    @Test
    void theNextLeaderIsReplacedAtOnceWhenItLeavesToo() {
        ready("c");
        etcd.node("b", NodeStatus.DRAINING);
        switching("1", "b", "a", SwitchReason.FAILOVER);
        Switchover next = execute();
        check("c", SwitchReason.FAILOVER);
        assertEquals(STARTED, next.startedAt());

        etcd.node("a", NodeStatus.DRAINING);
        switching("1", "b", "a", SwitchReason.PLANNED);
        execute();
        check("c", SwitchReason.PLANNED);
    }

    @Test
    void aHandoverThatIsOverdueGoesBackToTheFormerLeader() {
        ready("a", "b", "c");
        running("2", "a", null);
        switching("1", "b", "a", SwitchReason.PLANNED);
        assertEquals(List.of(), plan());
        overdue.add("1");
        Switchover next = execute();
        check("a", SwitchReason.PLANNED);
        assertEquals(Set.of("b-1"), next.failed());
    }

    @Test
    void theFormerLeaderIsNotChosenAgainWhenItHasFailedOrLeaves() {
        ready("a", "b", "c");
        overdue.add("1");
        switching("1", "b", "a", SwitchReason.PLANNED);
        failed("1", "a");
        assertEquals(Set.of("a-1", "b-1"), execute().failed());
        check("c", SwitchReason.PLANNED);

        etcd.node("a", NodeStatus.DRAINING);
        switching("1", "b", "a", SwitchReason.PLANNED);
        execute();
        check("c", SwitchReason.PLANNED);
    }

    /** Another Controller has begun, so that nobody knows whether the former Leader is gone. */
    @Test
    void recoversEverythingIfTheFormerLeaderIsNotKnown() {
        ready("b", "c");
        switching("1", "b", null, SwitchReason.PLANNED);
        assertEquals(List.of(), plan());
        overdue.add("1");
        execute();
        check("c", SwitchReason.FAILOVER);
    }

    /** The former Leader may still finish its deliveries, so this alone is no failure. */
    @Test
    void staysPlannedIfTheChosenNodeLeavesAndTheFormerLeaderIsNotKnown() {
        ready("a", "c");
        etcd.node("b", NodeStatus.DRAINING);
        switching("1", "b", null, SwitchReason.PLANNED);
        execute();
        check("a", SwitchReason.PLANNED);
    }

    @Test
    void afterAFailureTheFormerLeaderIsNotPreferred() {
        ready("a", "b", "c");
        running("2", "a", null);
        switching("1", "b", "a", SwitchReason.FAILOVER);
        overdue.add("1");
        execute();
        check("c", SwitchReason.FAILOVER);
    }

    @Test
    void thoseThatHaveFailedComeLast() {
        ready("b", "c", "d");
        running("2", "d", null);
        switching("1", "c", "a", SwitchReason.FAILOVER);
        failed("1", "b");
        overdue.add("1");
        execute();
        check("d", SwitchReason.FAILOVER);

        switching("1", "c", "a", SwitchReason.FAILOVER);
        failed("1", "b", "d");
        // All of them have failed, so it begins again.
        assertEquals(Set.of(), execute().failed());
        check("b", SwitchReason.FAILOVER);
    }

    @Test
    void anOverdueLeaderStaysIfThereIsNoOther() {
        ready("b");
        etcd.node("c", NodeStatus.NOT_READY);
        switching("1", "b", "a", SwitchReason.FAILOVER);
        overdue.add("1");
        assertEquals(List.of(), plan());
    }

    @Test
    void theChosenNodeRecoversWhenTheFormerLeaderDisappears() {
        ready("b", "c");
        switching("1", "b", "a", SwitchReason.PLANNED);
        awaited.add("a");
        assertEquals(List.of(), plan());
        awaited.clear();
        assertEquals(STARTED, execute().startedAt());
        check("b", SwitchReason.FAILOVER);
    }

    @Test
    void anotherNodeRecoversWhenTheChosenOneHasAlsoFailed() {
        ready("b", "c");
        switching("1", "b", "a", SwitchReason.PLANNED);
        overdue.add("1");
        execute();
        check("c", SwitchReason.FAILOVER);
        // Nobody else is there: the same one again.
        etcd.node("c", NodeStatus.NOT_READY);
        switching("1", "b", "a", SwitchReason.PLANNED);
        execute();
        check("b", SwitchReason.FAILOVER);
    }

    /** The mirror still shows the state before the last write. */
    @Test
    void leavesOutWhatHasJustBeenWritten() {
        ready("b", "c");
        running("1", "a", null);
        running("2", "a", null);
        switchovers.put("2", new Switchover(4, "b", null, Set.of(), STARTED));
        unseen.add("2");
        execute();
        // The other one counts already.
        check("c", SwitchReason.FAILOVER);
    }

    @Test
    void theFirstLeaderIsNoSwitchThatIsMeasured() {
        ready("b");
        etcd.timeWheel("1", PlannerFixture.timeWheel(null, null, 0, TimeWheelLifecycle.CREATING));
        assertEquals(OptionalLong.empty(), execute().startedAt());
    }

    /** Those that are retiring get no new messages, and those that are created soon do. */
    @Test
    void prefersFewerActiveTimeWheelsAmongEqualNumbers() {
        ready("a", "b", "c");
        running("1", "a", null);
        running("2", "b", null);
        running("3", "c", null);
        etcd.timeWheel("1", etcd.timeWheel("1").withLifecycle(TimeWheelLifecycle.CREATING));
        etcd.timeWheel("3", etcd.timeWheel("3").withLifecycle(TimeWheelLifecycle.RETIRING));
        wheel("4", null, null, TimeWheelStatus.UNASSIGNED, null);
        execute();
        assertEquals("c", etcd.timeWheel("4").leader());
        // Now c has the most in all, which counts first.
        wheel("5", null, null, TimeWheelStatus.UNASSIGNED, null);
        execute();
        assertEquals("a", etcd.timeWheel("5").leader());
    }
}

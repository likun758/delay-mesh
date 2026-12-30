// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster.controller;

import static com.delaymesh.common.TimeWheelLifecycle.ACTIVE;
import static com.delaymesh.common.TimeWheelLifecycle.CREATING;
import static com.delaymesh.common.TimeWheelLifecycle.DELETING;
import static com.delaymesh.common.TimeWheelLifecycle.RETIRING;
import static org.junit.jupiter.api.Assertions.assertEquals;

import com.delaymesh.cluster.controller.AssignmentPlanner.Change;
import com.delaymesh.cluster.controller.AssignmentPlanner.Change.AddTimeWheels;
import com.delaymesh.cluster.controller.AssignmentPlanner.Change.MoveLeader;
import com.delaymesh.cluster.controller.AssignmentPlanner.Change.Reactivate;
import com.delaymesh.cluster.controller.AssignmentPlanner.Change.SetFollower;
import com.delaymesh.cluster.controller.AssignmentPlanner.PlanInput;
import com.delaymesh.cluster.controller.AssignmentPlanner.PlanNode;
import com.delaymesh.cluster.controller.AssignmentPlanner.PlanWheel;
import com.delaymesh.common.TimeWheelLifecycle;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;

/** The rules one by one. See {@link RandomClusterTest} for how they work together. */
class AssignmentPlannerTest {
    private static final long NOW = 1_000_000;
    private static final long STABLE = NOW - 30_000;

    private final AssignmentPlanner planner = AssignmentPlanner.create();
    private final List<PlanNode> nodes = new ArrayList<>();
    private final List<PlanWheel> wheels = new ArrayList<>();
    private int nextNumber = 1;

    private void ready(String... nodeIds) {
        for (String nodeId : nodeIds) {
            nodes.add(new PlanNode(nodeId, true));
        }
    }

    private void notReady(String nodeId) {
        nodes.add(new PlanNode(nodeId, false));
    }

    /** Adds the time wheel with the next number, which is running. */
    private void wheel(String leader, String follower, TimeWheelLifecycle lifecycle) {
        wheel(leader, follower, false, false, lifecycle, null);
    }

    private void wheel(
            String leader,
            String follower,
            boolean switching,
            boolean planned,
            TimeWheelLifecycle lifecycle,
            Long lastMovedAt) {
        String twId = Integer.toString(nextNumber++);
        wheels.add(
                new PlanWheel(twId, leader, follower, switching, planned, lifecycle, lastMovedAt));
    }

    private void wheels(int count, String leader, String follower) {
        for (int i = 0; i < count; i++) {
            wheel(leader, follower, ACTIVE);
        }
    }

    private List<Change> plan(int perNode) {
        return plan(perNode, STABLE);
    }

    private List<Change> plan(int perNode, long stableSince) {
        return planner.plan(new PlanInput(NOW, stableSince, nodes, wheels, perNode));
    }

    private static List<Change> changes(Change... changes) {
        return List.of(changes);
    }

    @Test
    void repairsFollowersThatCouldNotTakeOver() {
        ready("a", "b", "c");
        notReady("d");
        wheel("a", null, ACTIVE);
        wheel("a", "a", ACTIVE);
        wheel("a", "gone", RETIRING);
        wheel("a", "d", DELETING);
        wheel("a", "b", ACTIVE);
        wheel(null, null, ACTIVE);
        assertEquals(
                changes(
                        new SetFollower("1", "c"),
                        new SetFollower("2", "b"),
                        new SetFollower("3", "c"),
                        new SetFollower("4", "b")),
                plan(2, NOW));
    }

    /** Although b has fewer Followers in all. */
    @Test
    void firstCountsTheFollowersOfTheSameLeader() {
        ready("a", "b", "c", "d");
        wheels(1, "a", "b");
        wheels(3, "d", "c");
        wheel("a", null, ACTIVE);
        assertEquals(changes(new SetFollower("5", "d")), plan(2, NOW));
        nodes.remove(3);
        ready("d");
        wheels.set(0, new PlanWheel("1", "a", "d", false, false, ACTIVE, null));
        assertEquals(changes(new SetFollower("5", "b")), plan(2, NOW));
        wheels.add(new PlanWheel("6", "a", "b", false, false, ACTIVE, null));
        assertEquals(changes(new SetFollower("5", "c")), plan(2, NOW));
    }

    @Test
    void aFollowerIsKeptWhenThereIsNobodyElse() {
        ready("a");
        notReady("b");
        wheel("a", "b", ACTIVE);
        wheel("a", "gone", ACTIVE);
        wheel("a", "a", ACTIVE);
        wheel("a", null, ACTIVE);
        assertEquals(changes(new SetFollower("2", null), new SetFollower("3", null)), plan(4, NOW));
    }

    @Test
    void nothingElseHappensDuringAFailover() {
        ready("a", "b");
        wheels(6, "a", "b");
        wheel("b", "b", true, false, ACTIVE, null);
        assertEquals(changes(new SetFollower("7", "a")), plan(8));
        wheels.set(6, new PlanWheel("7", "b", "a", true, false, ACTIVE, null));
        assertEquals(List.of(), plan(8));
        wheels.set(6, new PlanWheel("7", null, null, false, false, ACTIVE, null));
        assertEquals(List.of(), plan(8));
    }

    /** The first Leader of a new time wheel is part of its creation. */
    @Test
    void aNewTimeWheelIsNoFailover() {
        ready("a", "b");
        wheels(6, "a", "b");
        wheel(null, null, CREATING);
        wheel("b", "a", true, false, CREATING, null);
        // Three each. The Leader that is still missing does not count.
        assertEquals(changes(new MoveLeader("1", "b"), new MoveLeader("2", "b")), plan(4));
    }

    @ParameterizedTest
    @CsvSource({"30000, true, 2", "29999, true, 0", "30000, false, 0"})
    void onlyBalancesReadyNodesThatStayTheSame(long stable, boolean ready, int moves) {
        ready("a");
        nodes.add(new PlanNode("b", ready));
        wheels(4, "a", "b");
        assertEquals(moves, plan(2, NOW - stable).size());
    }

    @ParameterizedTest
    @CsvSource({"30000, true, 1", "29999, true, 0", "30000, false, 0"})
    void onlyAddsForReadyNodesThatStayTheSame(long stable, boolean ready, int additions) {
        ready("a");
        nodes.add(new PlanNode("b", ready));
        wheel("a", "b", ACTIVE);
        wheel("b", "a", ACTIVE);
        assertEquals(additions, plan(2, NOW - stable).size());
    }

    @Test
    void prefersToMoveToTheFollower() {
        ready("a", "b", "c");
        wheels(3, "a", "b");
        wheels(3, "a", "c");
        wheels(2, "b", "a");
        wheels(1, "c", "a");
        // Targets are 3 / 3 / 3.
        assertEquals(changes(new MoveLeader("1", "b"), new MoveLeader("4", "c")), plan(3));
        for (int i = 0; i < 6; i++) {
            wheels.set(
                    i,
                    new PlanWheel(
                            Integer.toString(i + 1),
                            "a",
                            i < 4 ? "b" : "c",
                            false,
                            false,
                            ACTIVE,
                            null));
        }
        assertEquals(changes(new MoveLeader("1", "b"), new MoveLeader("5", "c")), plan(3));
    }

    @Test
    void otherwiseTheSmallestNumberGoesToTheFirstNode() {
        ready("a", "b", "c", "d");
        wheels(4, "a", "d");
        wheels(1, "d", "a");
        // Targets are 2 / 1 / 1 / 1.
        assertEquals(changes(new MoveLeader("1", "b"), new MoveLeader("2", "c")), plan(1));
    }

    /** Otherwise 10 would come before 2. */
    @Test
    void comparesNumbersByTheirValue() {
        ready("a", "b");
        nextNumber = 9;
        wheels(4, "a", null);
        wheels.replaceAll(
                wheel -> new PlanWheel(wheel.twId(), "a", "b", false, false, ACTIVE, null));
        assertEquals(changes(new MoveLeader("9", "b"), new MoveLeader("10", "b")), plan(2));
    }

    @Test
    void balancesTheActiveOnesSeparately() {
        ready("a", "b");
        wheels(2, "a", "b");
        wheel("b", "a", RETIRING);
        wheel("b", "a", DELETING);
        // Both have two, but only a gets new messages.
        assertEquals(changes(new MoveLeader("1", "b"), new MoveLeader("3", "a")), plan(1));
    }

    @Test
    void theFirstNodesKeepMore() {
        ready("c", "b", "a");
        wheels(2, "a", "b");
        wheels(2, "b", "c");
        wheels(0, "c", "a");
        assertEquals(changes(new MoveLeader("3", "c")), plan(1));
    }

    @Test
    void atMostTwoHandoversAtTheSameTime() {
        ready("a", "b");
        wheels(6, "a", "b");
        wheel("b", "a", true, true, ACTIVE, null);
        assertEquals(changes(new MoveLeader("1", "b")), plan(4));
        wheel("b", "a", true, true, RETIRING, null);
        assertEquals(List.of(), plan(4));
    }

    /** A time wheel that is already being handed over must not be chosen, even if it is first. */
    @Test
    void doesNotMoveATimeWheelThatIsSwitching() {
        ready("a", "b");
        wheel("a", "b", true, true, ACTIVE, null);
        wheels(3, "a", "b");
        assertEquals(changes(new MoveLeader("2", "b")), plan(2));
        wheels.subList(1, 4).clear();
        wheel("a", "b", true, true, ACTIVE, null);
        assertEquals(List.of(), plan(1));
        // Also the first Leader of a new time wheel, which does not count as a handover.
        wheels.clear();
        wheel("a", "b", true, false, CREATING, null);
        wheels(3, "a", "b");
        assertEquals(changes(new MoveLeader("7", "b"), new MoveLeader("8", "b")), plan(2));
    }

    @Test
    void doesNotMoveATimeWheelAgainWithinAMinute() {
        ready("a", "b");
        wheel("a", "b", false, false, ACTIVE, NOW - 59_999);
        wheel("a", "b", false, false, ACTIVE, NOW - 60_000);
        wheel("a", "b", false, false, ACTIVE, null);
        wheel("a", "b", false, false, ACTIVE, NOW - 1);
        assertEquals(changes(new MoveLeader("2", "b"), new MoveLeader("3", "b")), plan(2));
        wheels.subList(1, 3).clear();
        // Waits, and does not go on with the next rule either.
        assertEquals(List.of(), plan(2));
    }

    @Test
    void spreadsTheFollowersOfEachLeader() {
        ready("a", "b", "c", "d");
        wheels(4, "a", "b");
        wheels(1, "a", "c");
        wheel(null, "b", CREATING);
        // Leaders are not balanced, but the nodes have only just changed.
        assertEquals(changes(new SetFollower("1", "d"), new SetFollower("2", "c")), plan(4, NOW));
        wheels.set(0, new PlanWheel("1", "a", "d", false, false, ACTIVE, null));
        wheels.set(1, new PlanWheel("2", "a", "c", false, false, ACTIVE, null));
        assertEquals(List.of(), plan(4, NOW));
    }

    @Test
    void balancesLeadersBeforeFollowers() {
        ready("a", "b", "c");
        wheels(4, "a", "b");
        // Targets are 2 / 1 / 1.
        assertEquals(changes(new MoveLeader("1", "b"), new MoveLeader("2", "c")), plan(1));
        assertEquals(changes(new SetFollower("1", "c"), new SetFollower("2", "c")), plan(1, NOW));
    }

    @Test
    void addsAllMissingTimeWheelsAtOnce() {
        ready("a", "b");
        wheel("a", "b", ACTIVE);
        wheel("b", "a", ACTIVE);
        assertEquals(changes(new AddTimeWheels(6)), plan(4));
        assertEquals(changes(new AddTimeWheels(64)), plan(100));
        assertEquals(List.of(), plan(1));
        wheels.clear();
        assertEquals(changes(new AddTimeWheels(8)), plan(4));
    }

    /** Some of the previous ones may still be without a Leader, or not published yet. */
    @ParameterizedTest
    @CsvSource({"false, false", "true, false", "false, true"})
    void completesTheNewOnesFirst(boolean switching, boolean withoutLeader) {
        ready("a", "b");
        wheel("a", "b", ACTIVE);
        String leader = withoutLeader ? null : "b";
        wheel(leader, withoutLeader ? null : "a", switching, false, CREATING, null);
        assertEquals(List.of(), plan(4));
    }

    @Test
    void waitsForHandoversBeforeItAdds() {
        ready("a", "b");
        wheel("a", "b", ACTIVE);
        wheel("b", "a", true, true, ACTIVE, null);
        assertEquals(List.of(), plan(4));
    }

    @Test
    void reactivatesBeforeItCreates() {
        ready("a", "b");
        wheels(1, "a", "b");
        wheels(1, "b", "a");
        nextNumber = 9;
        for (int i = 0; i < 4; i++) {
            wheel(i % 2 == 0 ? "a" : "b", i % 2 == 0 ? "b" : "a", RETIRING);
        }
        assertEquals(changes(new Reactivate(List.of("9", "10"))), plan(2));
        assertEquals(changes(new Reactivate(List.of("9", "10", "11", "12"))), plan(8));
    }

    /** It may have been closed already. */
    @Test
    void neverReactivatesWhatIsBeingDeleted() {
        ready("a", "b");
        wheels(1, "a", "b");
        wheels(1, "b", "a");
        wheel("a", "b", DELETING);
        assertEquals(changes(new AddTimeWheels(2)), plan(2));
    }

    @ParameterizedTest
    @EnumSource(TimeWheelLifecycle.class)
    void withoutNodesThereIsNothingToDo(TimeWheelLifecycle lifecycle) {
        wheel(null, null, lifecycle);
        assertEquals(List.of(), plan(4));
    }

    @Test
    void repairsWithoutLookingAtAnythingElse() {
        ready("a", "b", "c");
        wheels(4, "a", "b");
        wheel("a", null, ACTIVE);
        PlanInput input = new PlanInput(NOW, STABLE, nodes, wheels, 4);
        assertEquals(changes(new SetFollower("5", "c")), planner.repairFollowers(input));
        wheels.removeLast();
        input = new PlanInput(NOW, STABLE, nodes, wheels, 4);
        assertEquals(List.of(), planner.repairFollowers(input));
    }
}

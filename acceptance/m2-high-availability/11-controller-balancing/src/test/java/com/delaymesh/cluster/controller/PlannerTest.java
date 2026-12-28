// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster.controller;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.delaymesh.cluster.controller.AssignmentPlanner.Change;
import com.delaymesh.cluster.controller.AssignmentPlanner.Change.AddTimeWheels;
import com.delaymesh.cluster.controller.AssignmentPlanner.Change.MoveLeader;
import com.delaymesh.cluster.controller.AssignmentPlanner.Change.Reactivate;
import com.delaymesh.cluster.controller.AssignmentPlanner.Change.SetFollower;
import com.delaymesh.common.TimeWheelLifecycle;
import java.util.List;
import java.util.Random;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Isolated;

/** Checks 1 to 3: the planner alone, section 4.1 to 4.4. */
@Isolated("It uses every core, and the other tests depend on the time.")
class PlannerTest {
    private static final long MINUTE = 60_000;

    private final AssignmentPlanner planner = AssignmentPlanner.create();

    /** Each seed is a different state, so that a failure can be repeated. */
    @Test
    void reachesABalancedStateFromAnyOther() {
        IntStream.range(0, 10_000)
                .parallel()
                .forEach(seed -> {
                    Simulation simulation = Simulation.random(planner, new Random(seed));
                    String start = "seed " + seed + ": " + simulation;
                    try {
                        simulation.runUntilNothingChanges();
                    } catch (AssertionError e) {
                        throw new AssertionError(start + "\n" + e.getMessage(), e);
                    }
                });
    }

    @Test
    void aFourthNodeFirstSharesTheLoad() {
        Simulation s = new Simulation(planner, 4, 3);
        for (int i = 0; i < 12; i++) {
            s.wheel(i % 3, (i + 1) % 3, TimeWheelLifecycle.ACTIVE);
        }
        s.nodes(4);
        List<Change> first = s.plan();
        assertEquals(2, first.size(), first::toString);
        assertTrue(
                first.stream().allMatch(c -> c instanceof MoveLeader m && m.target().equals("n03")),
                first::toString);
        s.runUntilNothingChanges();
        assertEquals(3, s.moves);
        assertEquals(List.of(4L, 4L, 4L, 4L), s.leaders());
        assertEquals(16, s.wheels.size());
    }

    @Test
    void prefersATimeWheelThatFollowsOnTheTarget() {
        Simulation s = new Simulation(planner, 2, 3);
        s.wheel(0, 1, TimeWheelLifecycle.ACTIVE);
        s.wheel(0, 2, TimeWheelLifecycle.ACTIVE);
        s.wheel(0, 2, TimeWheelLifecycle.ACTIVE);
        s.wheel(1, 2, TimeWheelLifecycle.ACTIVE);
        s.wheel(1, 0, TimeWheelLifecycle.ACTIVE);
        s.wheel(2, 0, TimeWheelLifecycle.ACTIVE);
        assertEquals(List.of(new MoveLeader("2", "n02")), s.plan());
    }

    /** A new Controller does not know when the switch began. */
    @Test
    void doesNotMoveWhatIsStillMoving() {
        Simulation s = new Simulation(planner, 2, 2);
        for (int i = 0; i < 3; i++) {
            s.wheel(0, 1, TimeWheelLifecycle.ACTIVE);
        }
        s.wheel(1, 0, TimeWheelLifecycle.ACTIVE);
        Simulation.Wheel moving = s.wheels.get(0);
        moving.switching = true;
        moving.planned = true;
        assertEquals(List.of(new MoveLeader("2", "n01")), s.plan());
    }

    /** Counting all time wheels is not enough, or one node would get no new messages. */
    @Test
    void spreadsTheActiveTimeWheels() {
        Simulation s = new Simulation(planner, 2, 2);
        for (int i = 0; i < 4; i++) {
            s.wheel(0, 1, TimeWheelLifecycle.ACTIVE);
            s.wheel(1, 0, TimeWheelLifecycle.RETIRING);
        }
        s.perNode = 1;
        s.runUntilNothingChanges();
        assertEquals(4, s.moves);
    }

    @Test
    void waitsUntilTheNodesHaveSettled() {
        Simulation s = new Simulation(planner, 4, 2);
        for (int i = 0; i < 4; i++) {
            s.wheel(0, 1, TimeWheelLifecycle.ACTIVE);
        }
        s.stableSince = s.now - 29_999;
        assertEquals(List.of(), s.plan());
        s.stableSince = s.now - 30_000;
        assertEquals(List.of(new MoveLeader("1", "n01"), new MoveLeader("2", "n01")), s.plan());
    }

    @Test
    void waitsForANodeThatIsNotReady() {
        Simulation s = new Simulation(planner, 4, 3);
        for (int i = 0; i < 4; i++) {
            s.wheel(0, 1, TimeWheelLifecycle.ACTIVE);
        }
        s.ready.set(2, false);
        s.runWithoutCondition();
        assertEquals(0, s.moves);
        assertEquals(4, s.wheels.size());
    }

    /** All nodes lose the storage for a moment. */
    @Test
    void keepsFollowersWhenNoOtherNodeIsReady() {
        Simulation s = new Simulation(planner, 1, 2);
        s.wheel(0, 1, TimeWheelLifecycle.ACTIVE);
        s.wheel(1, 0, TimeWheelLifecycle.ACTIVE);
        s.ready.set(0, false);
        s.ready.set(1, false);
        assertEquals(List.of(), s.plan());
    }

    @Test
    void clearsAFollowerThatIsTheLeaderOrGone() {
        Simulation s = new Simulation(planner, 2, 1);
        s.wheel(0, 0, TimeWheelLifecycle.ACTIVE);
        s.wheel(0, 5, TimeWheelLifecycle.ACTIVE);
        assertEquals(List.of(new SetFollower("1", null), new SetFollower("2", null)), s.plan());
    }

    @Test
    void replacesTheFollowersOfANodeThatIsLeavingAtOnce() {
        Simulation s = new Simulation(planner, 1, 3);
        s.wheel(0, 1, TimeWheelLifecycle.ACTIVE);
        s.wheel(1, 2, TimeWheelLifecycle.ACTIVE);
        s.wheel(2, 0, TimeWheelLifecycle.ACTIVE);
        s.ready.set(1, false);
        s.stableSince = s.now;
        assertEquals(List.of(new SetFollower("1", "n02")), s.plan());
    }

    @Test
    void doesNotBalanceDuringAFailover() {
        Simulation s = new Simulation(planner, 4, 2);
        for (int i = 0; i < 4; i++) {
            s.wheel(0, 1, TimeWheelLifecycle.ACTIVE);
        }
        Simulation.Wheel failing = s.wheels.get(3);
        failing.switching = true;
        failing.follower = null;
        // The missing Follower is chosen nevertheless.
        assertEquals(List.of(new SetFollower("4", "n01")), s.plan());
        failing.follower = "n01";
        assertEquals(List.of(), s.plan());
        failing.switching = false;
        failing.leader = null;
        assertEquals(List.of(), s.plan());
        failing.leader = "n00";
        assertEquals(2, s.plan().size());
    }

    @Test
    void movesAtMostTwoAtTheSameTime() {
        Simulation s = new Simulation(planner, 4, 2);
        for (int i = 0; i < 8; i++) {
            s.wheel(0, 1, TimeWheelLifecycle.ACTIVE);
        }
        Simulation.Wheel moving = s.wheels.get(0);
        moving.leader = "n01";
        moving.follower = "n00";
        moving.switching = true;
        moving.planned = true;
        moving.lastMovedAt = s.now;
        assertEquals(List.of(new MoveLeader("2", "n01")), s.plan());
        Simulation.Wheel second = s.wheels.get(1);
        second.leader = "n01";
        second.follower = "n00";
        second.switching = true;
        second.planned = true;
        second.lastMovedAt = s.now;
        assertEquals(List.of(), s.plan());
    }

    @Test
    void doesNotMoveTheSameTimeWheelAgainWithinAMinute() {
        Simulation s = new Simulation(planner, 1, 2);
        s.wheel(0, 1, TimeWheelLifecycle.ACTIVE).lastMovedAt = s.now - MINUTE + 1;
        s.wheel(0, 1, TimeWheelLifecycle.ACTIVE);
        assertEquals(List.of(new MoveLeader("2", "n01")), s.plan());
        s.wheels.get(1).lastMovedAt = s.now - MINUTE + 1;
        assertEquals(List.of(), s.plan());
        s.now++;
        assertEquals(List.of(new MoveLeader("1", "n01")), s.plan());
    }

    @Test
    void bringsBackRetiringTimeWheelsFirst() {
        Simulation s = new Simulation(planner, 2, 2);
        s.wheel(0, 1, TimeWheelLifecycle.ACTIVE);
        s.wheel(1, 0, TimeWheelLifecycle.ACTIVE);
        s.wheel(0, 1, TimeWheelLifecycle.DELETING);
        s.wheel(1, 0, TimeWheelLifecycle.RETIRING);
        assertEquals(List.of(new Reactivate(List.of("4"))), s.plan());
        s.runUntilNothingChanges();
        // One is not enough, and the one that is being deleted never comes back.
        assertEquals(5, s.wheels.size());
        assertEquals(TimeWheelLifecycle.DELETING, s.wheels.get(2).lifecycle);
    }

    @Test
    void bringsBackSeveralAtOnce() {
        Simulation s = new Simulation(planner, 2, 2);
        s.wheel(0, 1, TimeWheelLifecycle.ACTIVE);
        for (int i = 0; i < 4; i++) {
            s.wheel((i + 1) % 2, i % 2, TimeWheelLifecycle.RETIRING);
        }
        assertEquals(List.of(new Reactivate(List.of("2", "3", "4"))), s.plan());
    }

    /** They will be active soon. */
    @Test
    void countsWhatIsBeingCreatedAsActive() {
        Simulation s = new Simulation(planner, 1, 2);
        s.wheel(0, 1, TimeWheelLifecycle.ACTIVE);
        s.wheel(0, 1, TimeWheelLifecycle.CREATING);
        s.wheel(1, 0, TimeWheelLifecycle.RETIRING);
        s.wheel(1, 0, TimeWheelLifecycle.RETIRING);
        assertEquals(List.of(new MoveLeader("1", "n01"), new MoveLeader("3", "n00")), s.plan());
    }

    /** After a failure, the time wheels of a node should not all go to the same one. */
    @Test
    void choosesFollowersThatSpreadTheTimeWheelsOfTheLeader() {
        Simulation s = new Simulation(planner, 2, 3);
        s.wheel(0, 1, TimeWheelLifecycle.ACTIVE);
        s.wheel(0, 1, TimeWheelLifecycle.ACTIVE).follower = null;
        s.wheel(1, 2, TimeWheelLifecycle.ACTIVE);
        s.wheel(1, 2, TimeWheelLifecycle.ACTIVE);
        assertEquals(List.of(new SetFollower("2", "n02")), s.plan());
    }

    @Test
    void finishesWhatIsBeingCreatedFirst() {
        Simulation s = new Simulation(planner, 2, 2);
        s.wheel(0, 1, TimeWheelLifecycle.ACTIVE);
        s.wheel(1, 0, TimeWheelLifecycle.CREATING);
        assertEquals(List.of(), s.plan());
        s.wheels.get(1).lifecycle = TimeWheelLifecycle.ACTIVE;
        assertEquals(List.of(new AddTimeWheels(2)), s.plan());
    }

    /** It will get a Leader as part of its creation. */
    @Test
    void ignoresATimeWheelWithoutALeader() {
        Simulation s = new Simulation(planner, 2, 2);
        s.wheel(0, 1, TimeWheelLifecycle.ACTIVE);
        s.wheel(1, 0, TimeWheelLifecycle.ACTIVE);
        Simulation.Wheel created = s.wheel(0, 1, TimeWheelLifecycle.CREATING);
        created.leader = null;
        created.follower = null;
        assertEquals(List.of(), s.plan());
    }

    @Test
    void addsAtMostSixtyFourAtOnce() {
        Simulation s = new Simulation(planner, 50, 3);
        for (int i = 0; i < 3; i++) {
            s.wheel(i, (i + 1) % 3, TimeWheelLifecycle.ACTIVE);
        }
        assertEquals(List.of(new AddTimeWheels(64)), s.plan());
        s.runUntilNothingChanges();
        assertEquals(150, s.wheels.size());
    }

    /** Only an administrator can reduce the number. */
    @Test
    void neverReducesTheNumber() {
        Simulation s = new Simulation(planner, 1, 2);
        for (int i = 0; i < 6; i++) {
            s.wheel(i % 2, (i + 1) % 2, TimeWheelLifecycle.ACTIVE);
        }
        assertEquals(List.of(), s.plan());
    }
}

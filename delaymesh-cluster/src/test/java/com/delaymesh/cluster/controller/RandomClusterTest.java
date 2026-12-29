// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster.controller;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.delaymesh.cluster.controller.AssignmentPlanner.Change;
import com.delaymesh.cluster.controller.AssignmentPlanner.PlanInput;
import com.delaymesh.cluster.controller.AssignmentPlanner.PlanNode;
import com.delaymesh.cluster.controller.AssignmentPlanner.PlanWheel;
import com.delaymesh.common.TimeWheelLifecycle;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.function.UnaryOperator;
import org.junit.jupiter.api.Test;

/** Executes the changes for random clusters until nothing is left to do. */
class RandomClusterTest {
    private static final int CLUSTERS = 1_000;
    private static final int MAX_STEPS = 500;

    private final AssignmentPlanner planner = AssignmentPlanner.create();
    private Random random;
    private long now;
    private int timeWheelsPerNode;
    private int nextNumber;
    private List<PlanNode> nodes;
    private List<PlanWheel> wheels;

    private void createCluster(long seed) {
        random = new Random(seed);
        now = 1_000_000;
        timeWheelsPerNode = 1 + random.nextInt(6);
        nodes = new ArrayList<>();
        int count = 1 + random.nextInt(12);
        boolean allReady = random.nextInt(4) > 0;
        for (int i = 0; i < count; i++) {
            nodes.add(new PlanNode("node-" + i, allReady || random.nextInt(3) > 0));
        }
        wheels = new ArrayList<>();
        nextNumber = 1;
        int wheelCount = random.nextInt(60);
        for (int i = 0; i < wheelCount; i++) {
            wheels.add(randomWheel());
        }
        Collections.shuffle(wheels, random);
    }

    private PlanWheel randomWheel() {
        TimeWheelLifecycle lifecycle =
                random.nextInt(3) > 0
                        ? TimeWheelLifecycle.ACTIVE
                        : TimeWheelLifecycle.values()[random.nextInt(4)];
        // Uneven, so that there is something to do.
        String leader = nodes.get((int) (Math.pow(random.nextDouble(), 2) * nodes.size())).nodeId();
        String follower =
                random.nextInt(5) == 0 ? null : "node-" + random.nextInt(nodes.size() + 1);
        Long movedAt = random.nextBoolean() ? null : Long.valueOf(now - random.nextInt(100_000));
        return new PlanWheel(
                Integer.toString(nextNumber++),
                leader,
                follower,
                random.nextInt(20) == 0,
                true,
                lifecycle,
                movedAt);
    }

    private List<Change> plan() {
        return planner.plan(new PlanInput(now, 0, nodes, wheels, timeWheelsPerNode));
    }

    private PlanWheel find(String twId) {
        return wheels.stream().filter(wheel -> wheel.twId().equals(twId)).findFirst().orElseThrow();
    }

    private void replace(String twId, UnaryOperator<PlanWheel> change) {
        wheels.replaceAll(wheel -> wheel.twId().equals(twId) ? change.apply(wheel) : wheel);
    }

    private static PlanWheel with(PlanWheel wheel, String leader, String follower, boolean moves) {
        return new PlanWheel(
                wheel.twId(),
                leader,
                follower,
                moves,
                true,
                wheel.lifecycle(),
                wheel.lastMovedAt());
    }

    private static PlanWheel running(PlanWheel wheel, TimeWheelLifecycle lifecycle, Long movedAt) {
        return new PlanWheel(
                wheel.twId(), wheel.leader(), wheel.follower(), false, true, lifecycle, movedAt);
    }

    private void execute(Change change) {
        switch (change) {
            case Change.SetFollower(String twId, String follower) -> {
                assertNotEquals(find(twId).follower(), follower);
                assertNotEquals(find(twId).leader(), follower);
                replace(twId, wheel -> with(wheel, wheel.leader(), follower, wheel.switching()));
            }
            case Change.MoveLeader(String twId, String target) -> {
                PlanWheel moved = find(twId);
                assertFalse(moved.switching());
                assertNotEquals(moved.leader(), target);
                assertTrue(moved.lastMovedAt() == null || now - moved.lastMovedAt() >= 60_000);
                replace(
                        twId,
                        wheel ->
                                new PlanWheel(
                                        twId,
                                        target,
                                        wheel.follower(),
                                        true,
                                        true,
                                        wheel.lifecycle(),
                                        now));
            }
            case Change.AddTimeWheels(int count) -> {
                assertTrue(count > 0 && count <= 64);
                for (int i = 0; i < count; i++) {
                    String leader = nodes.get(i % nodes.size()).nodeId();
                    wheels.add(
                            new PlanWheel(
                                    Integer.toString(nextNumber++),
                                    leader,
                                    null,
                                    false,
                                    false,
                                    TimeWheelLifecycle.CREATING,
                                    null));
                }
            }
            case Change.Reactivate(List<String> twIds) ->
                    twIds.forEach(twId -> {
                        assertEquals(TimeWheelLifecycle.RETIRING, find(twId).lifecycle());
                        replace(
                                twId,
                                wheel ->
                                        running(
                                                wheel,
                                                TimeWheelLifecycle.ACTIVE,
                                                wheel.lastMovedAt()));
                    });
        }
    }

    /** All handovers end, and all new time wheels are published. */
    private void goOn() {
        wheels.replaceAll(wheel ->
                running(
                        wheel,
                        wheel.lifecycle() == TimeWheelLifecycle.CREATING
                                ? TimeWheelLifecycle.ACTIVE
                                : wheel.lifecycle(),
                        wheel.lastMovedAt()));
        now += 10_000;
    }

    private Map<String, Integer> count(
            List<String> all, Predicate<PlanWheel> filter, Function<PlanWheel, String> node) {
        Map<String, Integer> counts = new HashMap<>();
        all.forEach(nodeId -> counts.put(nodeId, 0));
        wheels.stream()
                .filter(filter)
                .map(node)
                .forEach(nodeId -> counts.computeIfPresent(nodeId, (id, former) -> former + 1));
        return counts;
    }

    private static void assertEven(Map<String, Integer> counts) {
        if (!counts.isEmpty()) {
            int spread = Collections.max(counts.values()) - Collections.min(counts.values());
            assertTrue(spread <= 1, counts::toString);
        }
    }

    private void assertComplete() {
        List<String> all = nodes.stream().map(PlanNode::nodeId).toList();
        List<String> ready = nodes.stream().filter(PlanNode::ready).map(PlanNode::nodeId).toList();
        for (String leader : all) {
            List<String> others = ready.stream().filter(nodeId -> !nodeId.equals(leader)).toList();
            assertEven(count(others, wheel -> wheel.leader().equals(leader), PlanWheel::follower));
            assertTrue(
                    others.isEmpty()
                            || wheels.stream()
                                    .filter(wheel -> wheel.leader().equals(leader))
                                    .allMatch(wheel -> others.contains(wheel.follower())));
        }
        if (ready.size() == all.size()) {
            assertEven(count(all, wheel -> true, PlanWheel::leader));
            assertEven(count(all, PlanWheels::isActive, PlanWheel::leader));
            assertTrue(
                    wheels.stream().filter(PlanWheels::isActive).count()
                            >= (long) all.size() * timeWheelsPerNode);
        }
    }

    @Test
    void everyClusterIsCompleteInTheEnd() {
        for (int seed = 0; seed < CLUSTERS; seed++) {
            createCluster(seed);
            // Longer than any pause.
            int idle = 0;
            int step = 0;
            while (idle < 8) {
                assertTrue(step++ < MAX_STEPS, "no end, seed " + seed);
                List<Change> changes = plan();
                assertTrue(
                        changes.stream().map(Object::getClass).distinct().count() <= 1,
                        "one kind at a time");
                changes.forEach(this::execute);
                assertTrue(
                        changes.isEmpty()
                                || !(changes.getFirst() instanceof Change.MoveLeader)
                                || wheels.stream().filter(PlanWheel::switching).count() <= 2);
                idle = changes.isEmpty() ? idle + 1 : 0;
                goOn();
            }
            assertComplete();
        }
    }

    @Test
    void theOrderOfTheInputDoesNotMatter() {
        for (int seed = 0; seed < CLUSTERS; seed++) {
            createCluster(seed);
            List<Change> expected = plan();
            Collections.shuffle(wheels, random);
            Collections.shuffle(nodes, random);
            assertEquals(expected, plan(), "seed " + seed);
        }
    }
}

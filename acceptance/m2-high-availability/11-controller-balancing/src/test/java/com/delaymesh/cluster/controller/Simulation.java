// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster.controller;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.delaymesh.cluster.controller.AssignmentPlanner.Change;
import com.delaymesh.cluster.controller.AssignmentPlanner.PlanInput;
import com.delaymesh.cluster.controller.AssignmentPlanner.PlanNode;
import com.delaymesh.cluster.controller.AssignmentPlanner.PlanWheel;
import com.delaymesh.common.TimeWheelLifecycle;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Random;
import java.util.Set;
import java.util.stream.IntStream;

/** Executes what the planner says, as the Controller does, and checks each step. */
final class Simulation {
    static final class Wheel {
        final String id;
        String leader;
        String follower;
        boolean switching;
        boolean planned;
        TimeWheelLifecycle lifecycle;
        Long lastMovedAt;

        Wheel(String id, String leader, String follower, TimeWheelLifecycle lifecycle) {
            this.id = id;
            this.leader = leader;
            this.follower = follower;
            this.lifecycle = lifecycle;
        }

        /** Those that are being created will be active soon. */
        boolean active() {
            return lifecycle == TimeWheelLifecycle.ACTIVE
                    || lifecycle == TimeWheelLifecycle.CREATING;
        }

        @Override
        public String toString() {
            return id + ":" + leader + ">" + follower + ":" + lifecycle + (switching ? "*" : "");
        }
    }

    private final AssignmentPlanner planner;
    final List<Boolean> ready = new ArrayList<>();
    final List<Wheel> wheels = new ArrayList<>();
    int perNode;
    long now = 10_000_000;
    long stableSince;
    int moves;
    private int plans;

    Simulation(AssignmentPlanner planner, int perNode, int nodes) {
        this.planner = planner;
        this.perNode = perNode;
        nodes(nodes);
    }

    void nodes(int count) {
        while (ready.size() < count) {
            ready.add(true);
        }
    }

    static String name(int node) {
        return String.format("n%02d", node);
    }

    Wheel wheel(int leader, int follower, TimeWheelLifecycle lifecycle) {
        String id = Integer.toString(wheels.size() + 1);
        Wheel wheel = new Wheel(id, name(leader), name(follower), lifecycle);
        wheels.add(wheel);
        return wheel;
    }

    static Simulation random(AssignmentPlanner planner, Random random) {
        // Small states are more likely, because they are faster and cover the same cases.
        int size = Math.min(random.nextInt(20), random.nextInt(20));
        Simulation s = new Simulation(planner, 1 + random.nextInt(6), 1 + size);
        int nodes = s.ready.size();
        // Some states are far from balanced, others are close to it.
        int busy = 1 + random.nextInt(nodes);
        int retired = random.nextInt(100);
        int count = 1 + Math.min(random.nextInt(100), random.nextInt(100));
        for (int i = 0; i < count; i++) {
            TimeWheelLifecycle lifecycle = TimeWheelLifecycle.ACTIVE;
            if (random.nextInt(100) < retired) {
                lifecycle =
                        random.nextInt(4) == 0
                                ? TimeWheelLifecycle.DELETING
                                : TimeWheelLifecycle.RETIRING;
            }
            Wheel wheel = s.wheel(random.nextInt(busy), random.nextInt(nodes + 1), lifecycle);
            if (random.nextInt(10) == 0) {
                wheel.follower = null;
            }
            if (random.nextInt(5) == 0) {
                wheel.lastMovedAt = s.now - random.nextInt(90_000);
            }
        }
        if (random.nextBoolean()) {
            s.ready.set(random.nextInt(nodes), false);
        }
        s.stableSince = s.now - random.nextInt(40_000);
        return s;
    }

    List<Change> plan() {
        List<PlanNode> nodes =
                IntStream.range(0, ready.size())
                        .mapToObj(i -> new PlanNode(name(i), ready.get(i)))
                        .toList();
        List<PlanWheel> input =
                wheels.stream()
                        .map(
                                w ->
                                        new PlanWheel(
                                                w.id,
                                                w.leader,
                                                w.follower,
                                                w.switching,
                                                w.planned,
                                                w.lifecycle,
                                                w.lastMovedAt))
                        .toList();
        PlanInput all = new PlanInput(now, stableSince, nodes, input, perNode);
        List<Change> changes = planner.plan(all);
        if (++plans % 10 == 0) {
            assertEquals(changes, planner.plan(all), "the same input has different results");
        }
        return changes;
    }

    /** Runs until nothing changes any more, first with the nodes as they are, then with all ready. */
    void runUntilNothingChanges() {
        if (ready.contains(false)) {
            runWithoutCondition();
            assertEquals(0, moves, "moved a Leader although a node was not ready");
            ready.replaceAll(r -> true);
            stableSince = now;
        }
        int before = moves;
        int least = leastMoves();
        int added = 0;
        while (true) {
            List<Change> changes = nextChanges();
            if (changes.isEmpty()) {
                break;
            }
            boolean moving = changes.getFirst() instanceof Change.MoveLeader;
            boolean adding =
                    changes.getFirst() instanceof Change.AddTimeWheels
                            || changes.getFirst() instanceof Change.Reactivate;
            if (adding) {
                assertEquals(least, moves - before, "the number of moves until it was balanced");
                assertBalanced();
            }
            if (moving || adding) {
                assertTrue(now - stableSince >= 30_000, "the nodes have not settled yet");
            }
            apply(changes);
            if (adding) {
                before = moves;
                least = leastMoves();
                assertTrue(++added < 100, "adds time wheels forever");
            }
        }
        assertEquals(least, moves - before, "the number of moves until it was balanced");
        assertBalanced();
        long active = wheels.stream().filter(Wheel::active).count();
        assertTrue(active >= (long) ready.size() * perNode, "too few time wheels: " + active);
    }

    /** Runs until nothing changes any more, whatever the result is. */
    void runWithoutCondition() {
        int steps = 0;
        for (List<Change> c = nextChanges(); !c.isEmpty(); c = nextChanges()) {
            assertTrue(++steps < 1_000, "does not come to an end");
            apply(c);
        }
    }

    /** Lets the time pass until there is something to do, or nothing is left that could wait. */
    private List<Change> nextChanges() {
        for (int i = 0; i < 20; i++) {
            List<Change> changes = plan();
            check(changes);
            if (!changes.isEmpty()) {
                return changes;
            }
            now += 5_000;
            finishOneSwitch();
        }
        return List.of();
    }

    private void finishOneSwitch() {
        wheels.stream()
                .filter(w -> w.switching)
                .findFirst()
                .ifPresent(
                        w -> {
                            w.switching = false;
                            w.planned = false;
                        });
        wheels.stream()
                .filter(w -> w.lifecycle == TimeWheelLifecycle.CREATING)
                .forEach(w -> w.lifecycle = TimeWheelLifecycle.ACTIVE);
    }

    private Wheel find(String id) {
        return wheels.get(Integer.parseInt(id) - 1);
    }

    private boolean isReady(String node) {
        return node != null && ready.get(Integer.parseInt(node.substring(1)));
    }

    private void check(List<Change> changes) {
        assertTrue(
                changes.stream().map(Object::getClass).distinct().count() <= 1,
                () -> "different kinds of changes at once: " + changes);
        assertTrue(
                !ready.contains(false)
                        || changes.stream().allMatch(c -> c instanceof Change.SetFollower),
                () -> "a node is not ready: " + changes);
        List<String> ids = new ArrayList<>();
        for (Change change : changes) {
            switch (change) {
                case Change.SetFollower(String id, String follower) -> {
                    ids.add(id);
                    Wheel wheel = find(id);
                    assertNotEquals(wheel.leader, follower, change::toString);
                    assertNotEquals(wheel.follower, follower, change::toString);
                    assertTrue(follower == null || isReady(follower), change::toString);
                }
                case Change.MoveLeader(String id, String target) -> {
                    ids.add(id);
                    Wheel wheel = find(id);
                    assertNotEquals(wheel.leader, target, change::toString);
                    assertTrue(isReady(target), change::toString);
                    assertTrue(!wheel.switching, () -> change + " is moving already");
                    assertTrue(
                            wheel.lastMovedAt == null || now - wheel.lastMovedAt >= 60_000,
                            () -> change + " has just been moved");
                    long moving = wheels.stream().filter(w -> w.switching).count();
                    assertTrue(moving + changes.size() <= 2, () -> "too many at once: " + changes);
                }
                case Change.AddTimeWheels(int count) -> {
                    assertEquals(1, changes.size());
                    assertTrue(count > 0 && count <= 64, change::toString);
                    assertTrue(
                            wheels.stream()
                                    .noneMatch(w -> w.lifecycle == TimeWheelLifecycle.RETIRING),
                            "adds a time wheel although one could come back");
                    long active = wheels.stream().filter(Wheel::active).count();
                    assertTrue(active + count <= (long) ready.size() * perNode, change::toString);
                }
                case Change.Reactivate(List<String> twIds) -> {
                    assertEquals(1, changes.size());
                    assertTrue(!twIds.isEmpty() && twIds.size() <= 64, change::toString);
                    assertTrue(
                            twIds.stream()
                                    .allMatch(
                                            id ->
                                                    find(id).lifecycle
                                                            == TimeWheelLifecycle.RETIRING),
                            change::toString);
                    long active = wheels.stream().filter(Wheel::active).count();
                    assertTrue(
                            active + twIds.size() <= (long) ready.size() * perNode,
                            change::toString);
                }
            }
        }
        assertEquals(ids.size(), Set.copyOf(ids).size(), () -> "changed twice: " + changes);
    }

    private void apply(List<Change> changes) {
        for (Change change : changes) {
            switch (change) {
                case Change.SetFollower(String id, String follower) -> find(id).follower = follower;
                case Change.MoveLeader(String id, String target) -> {
                    Wheel wheel = find(id);
                    wheel.leader = target;
                    if (target.equals(wheel.follower)) {
                        wheel.follower = null;
                    }
                    wheel.switching = true;
                    wheel.planned = true;
                    wheel.lastMovedAt = now;
                    moves++;
                }
                case Change.AddTimeWheels(int count) -> {
                    for (int i = 0; i < count; i++) {
                        create();
                    }
                }
                case Change.Reactivate(List<String> twIds) ->
                        twIds.forEach(id -> find(id).lifecycle = TimeWheelLifecycle.ACTIVE);
            }
        }
    }

    private void create() {
        int leader =
                IntStream.range(0, ready.size())
                        .boxed()
                        .min(
                                Comparator.<Integer>comparingLong(n -> count(n, false))
                                        .thenComparingLong(n -> count(n, true)))
                        .orElseThrow();
        wheel(leader, leader, TimeWheelLifecycle.CREATING).follower = null;
    }

    private long count(int node, boolean onlyActive) {
        return wheels.stream()
                .filter(w -> name(node).equals(w.leader) && (w.active() || !onlyActive))
                .count();
    }

    List<Long> leaders() {
        return IntStream.range(0, ready.size()).mapToObj(n -> count(n, false)).toList();
    }

    private void assertBalanced() {
        List<Long> active =
                IntStream.range(0, ready.size()).mapToObj(n -> count(n, true)).toList();
        assertClose(leaders(), "Leaders");
        assertClose(active, "active Leaders");
        for (int n = 0; n < ready.size(); n++) {
            String leader = name(n);
            Map<String, Long> followers = new HashMap<>();
            for (int other = 0; other < ready.size(); other++) {
                if (other != n) {
                    followers.put(name(other), 0L);
                }
            }
            for (Wheel wheel : wheels) {
                if (leader.equals(wheel.leader) && ready.size() > 1) {
                    assertTrue(followers.containsKey(wheel.follower), wheel::toString);
                    followers.merge(wheel.follower, 1L, Long::sum);
                } else if (leader.equals(wheel.leader)) {
                    assertEquals(null, wheel.follower, wheel::toString);
                }
            }
            assertClose(List.copyOf(followers.values()), "Followers of the Leaders on " + leader);
        }
    }

    private void assertClose(List<Long> counts, String what) {
        long most = counts.stream().mapToLong(Long::longValue).max().orElse(0);
        long fewest = counts.stream().mapToLong(Long::longValue).min().orElse(0);
        assertTrue(most - fewest <= 1, () -> what + " are not balanced: " + counts + " " + this);
    }

    /**
     * Returns how many time wheels have to move at least. It tries all ways to round the average up
     * or down, node by node.
     */
    private int leastMoves() {
        int n = ready.size();
        int all = wheels.size();
        int active = (int) wheels.stream().filter(Wheel::active).count();
        int[][] least = new int[all % n + 1][active % n + 1];
        fill(least);
        least[0][0] = 0;
        for (int node = 0; node < n; node++) {
            int nodeActive = (int) count(node, true);
            int nodeOther = (int) count(node, false) - nodeActive;
            int[][] next = new int[all % n + 1][active % n + 1];
            fill(next);
            for (int t = 0; t <= all % n; t++) {
                for (int a = 0; a <= active % n; a++) {
                    for (int choice = 0; choice < 4 && least[t][a] < 1_000; choice++) {
                        int moreAll = choice / 2;
                        int moreActive = choice % 2;
                        int targetActive = active / n + moreActive;
                        int targetOther = all / n + moreAll - targetActive;
                        if (t + moreAll > all % n || a + moreActive > active % n || targetOther < 0) {
                            continue;
                        }
                        int cost =
                                least[t][a]
                                        + Math.max(0, nodeActive - targetActive)
                                        + Math.max(0, nodeOther - targetOther);
                        next[t + moreAll][a + moreActive] =
                                Math.min(next[t + moreAll][a + moreActive], cost);
                    }
                }
            }
            least = next;
        }
        return least[all % n][active % n];
    }

    private static void fill(int[][] values) {
        Arrays.stream(values).forEach(row -> Arrays.fill(row, 1_000));
    }

    @Override
    public String toString() {
        return "per node " + perNode + ", ready " + ready + ", " + Objects.toString(wheels);
    }
}

// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster.controller;

import com.delaymesh.cluster.controller.AssignmentPlanner.Change;
import com.delaymesh.cluster.controller.AssignmentPlanner.Change.SetFollower;
import com.delaymesh.cluster.controller.AssignmentPlanner.PlanInput;
import com.delaymesh.cluster.controller.AssignmentPlanner.PlanNode;
import com.delaymesh.cluster.controller.AssignmentPlanner.PlanWheel;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.stream.Collectors;

/**
 * Chooses the Followers. If a node fails, its work should be shared by all others, so what counts
 * is how the Followers of the same Leader are spread.
 *
 * <p>Used for a single calculation, because it counts what it has already chosen. Time wheels
 * without a Leader are left alone.
 */
final class Followers {
    private final Set<String> registered;

    /** Sorted, so that the first one of several equal ones has the smallest ID. */
    private final List<String> ready;

    private final List<PlanWheel> wheels;

    /** The current Follower of each time wheel that has one, including the chosen ones. */
    private final Map<String, String> followers = new HashMap<>();

    /** How many time wheels follow on each node, in all and by the node of their Leader. */
    private final Map<String, Integer> total = new HashMap<>();

    private final Map<String, Map<String, Integer>> byLeader = new HashMap<>();

    Followers(PlanInput input) {
        registered = input.nodes().stream().map(PlanNode::nodeId).collect(Collectors.toSet());
        ready =
                input.nodes().stream()
                        .filter(PlanNode::ready)
                        .map(PlanNode::nodeId)
                        .sorted()
                        .toList();
        wheels = input.wheels().stream().sorted(PlanWheels.BY_NUMBER).toList();
        for (PlanWheel wheel : wheels) {
            if (wheel.follower() != null) {
                followers.put(wheel.twId(), wheel.follower());
                count(wheel, wheel.follower(), 1);
            }
        }
    }

    private void count(PlanWheel wheel, String follower, int change) {
        total.merge(follower, change, Integer::sum);
        if (wheel.leader() != null) {
            byLeader.computeIfAbsent(wheel.leader(), leader -> new HashMap<>())
                    .merge(follower, change, Integer::sum);
        }
    }

    private int shared(String leader, String follower) {
        return byLeader.getOrDefault(leader, Map.of()).getOrDefault(follower, 0);
    }

    private Change set(PlanWheel wheel, String follower) {
        String former =
                follower == null
                        ? followers.remove(wheel.twId())
                        : followers.put(wheel.twId(), follower);
        if (former != null) {
            count(wheel, former, -1);
        }
        if (follower != null) {
            count(wheel, follower, 1);
        }
        return new SetFollower(wheel.twId(), follower);
    }

    /** Replaces those that are missing or could not take over. */
    List<Change> repair() {
        List<Change> changes = new ArrayList<>();
        for (PlanWheel wheel : wheels) {
            if (wheel.leader() == null || isValid(wheel)) {
                continue;
            }
            String next = choose(wheel.leader()).orElseGet(() -> keepIfRegistered(wheel));
            if (!Objects.equals(next, wheel.follower())) {
                changes.add(set(wheel, next));
            }
        }
        return changes;
    }

    private static boolean isOther(PlanWheel wheel, String nodeId) {
        return !nodeId.equals(wheel.leader());
    }

    private boolean isValid(PlanWheel wheel) {
        return wheel.follower() != null
                && isOther(wheel, wheel.follower())
                && ready.contains(wheel.follower());
    }

    private Optional<String> choose(String leader) {
        return ready.stream().filter(nodeId -> !nodeId.equals(leader)).min(fewest(leader));
    }

    /** The one with the fewest Followers of this Leader, then with the fewest in all. */
    private Comparator<String> fewest(String leader) {
        return Comparator.<String>comparingInt(nodeId -> shared(leader, nodeId))
                .thenComparingInt(nodeId -> total.getOrDefault(nodeId, 0));
    }

    /** Otherwise a short failure of the storage, which concerns all nodes, would clear them all. */
    private String keepIfRegistered(PlanWheel wheel) {
        String follower = wheel.follower();
        return follower != null && isOther(wheel, follower) && registered.contains(follower)
                ? follower
                : null;
    }

    /** Moves Followers of the same Leader until their numbers differ by at most one. */
    List<Change> spread() {
        Map<String, List<PlanWheel>> groups =
                wheels.stream()
                        .filter(wheel -> wheel.leader() != null)
                        .collect(
                                Collectors.groupingBy(
                                        PlanWheel::leader, TreeMap::new, Collectors.toList()));
        List<Change> changes = new ArrayList<>();
        groups.forEach((leader, group) -> spread(leader, group, changes));
        return changes;
    }

    private void spread(String leader, List<PlanWheel> group, List<Change> changes) {
        Optional<String> fewest = choose(leader);
        while (fewest.isPresent()) {
            String target = fewest.get();
            int most =
                    ready.stream()
                            .filter(nodeId -> !nodeId.equals(leader))
                            .mapToInt(nodeId -> shared(leader, nodeId))
                            .max()
                            .orElseThrow();
            if (most - shared(leader, target) <= 1) {
                return;
            }
            PlanWheel next =
                    group.stream()
                            .filter(wheel -> followsOnOneOf(wheel, leader, most))
                            .findFirst()
                            .orElseThrow();
            changes.add(set(next, target));
            fewest = choose(leader);
        }
    }

    private boolean followsOnOneOf(PlanWheel wheel, String leader, int count) {
        String follower = followers.get(wheel.twId());
        return follower != null && ready.contains(follower) && shared(leader, follower) == count;
    }
}

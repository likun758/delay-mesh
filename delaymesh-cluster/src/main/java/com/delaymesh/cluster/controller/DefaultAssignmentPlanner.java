// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster.controller;

import com.delaymesh.cluster.controller.AssignmentPlanner.Change.AddTimeWheels;
import com.delaymesh.cluster.controller.AssignmentPlanner.Change.Reactivate;
import com.delaymesh.common.TimeWheelLifecycle;
import java.time.Duration;
import java.util.List;

/**
 * Applies the rules one after the other. A rule is only considered when the ones before it have
 * nothing left to do.
 */
final class DefaultAssignmentPlanner implements AssignmentPlanner {
    private static final long STABLE_MILLIS = Duration.ofSeconds(30).toMillis();

    /** As many as fit into one transaction. */
    private static final int MAX_NEW_TIME_WHEELS = 64;

    @Override
    public List<Change> plan(PlanInput input) {
        Followers followers = new Followers(input);
        List<Change> repairs = followers.repair();
        if (!repairs.isEmpty() || input.wheels().stream().anyMatch(PlanWheel::isFailing)) {
            return repairs;
        }
        boolean settled = isSettled(input);
        if (settled) {
            LeaderBalance balance = new LeaderBalance(input);
            if (!balance.isReached()) {
                return balance.moves();
            }
        }
        List<Change> spread = followers.spread();
        if (!spread.isEmpty() || !settled) {
            return spread;
        }
        return grow(input);
    }

    @Override
    public List<Change> repairFollowers(PlanInput input) {
        return new Followers(input).repair();
    }

    /** One that is not ready may recover soon, or is about to leave. */
    private static boolean isSettled(PlanInput input) {
        return !input.nodes().isEmpty()
                && input.nodes().stream().allMatch(PlanNode::ready)
                && input.now() - input.stableSince() >= STABLE_MILLIS;
    }

    private static List<Change> grow(PlanInput input) {
        List<PlanWheel> wheels = input.wheels();
        if (wheels.stream().anyMatch(wheel -> wheel.switching() || PlanWheels.isCreating(wheel))) {
            return List.of();
        }
        long active = wheels.stream().filter(PlanWheels::isActive).count();
        long missing = (long) input.nodes().size() * input.timeWheelsPerNode() - active;
        long count = Math.min(missing, MAX_NEW_TIME_WHEELS);
        if (count <= 0) {
            return List.of();
        }
        List<String> retiring =
                wheels.stream()
                        .filter(wheel -> wheel.lifecycle() == TimeWheelLifecycle.RETIRING)
                        .sorted(PlanWheels.BY_NUMBER)
                        .limit(count)
                        .map(PlanWheel::twId)
                        .toList();
        return retiring.isEmpty()
                ? List.of(new AddTimeWheels((int) count))
                : List.of(new Reactivate(retiring));
    }
}

// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster.controller;

import com.delaymesh.common.TimeWheelLifecycle;
import java.util.List;

/**
 * Decides which node should have which time wheel, and how many there should be. Without side
 * effects: the same input always has the same result.
 *
 * <p>Only the next step is returned, never a complete plan, which would be outdated as soon as
 * something else changes.
 */
public interface AssignmentPlanner {
    static AssignmentPlanner create() {
        return new DefaultAssignmentPlanner();
    }

    /**
     * Returns the changes that can be executed now, all of the same kind. Empty if there is nothing
     * to do, or if something has to end first.
     */
    List<Change> plan(PlanInput input);

    /**
     * Returns only the Followers that are missing or cannot take over, which is the first step of
     * {@link #plan}. For a state that does not contain all recent changes yet: it is no basis for
     * anything else, but these must not wait.
     */
    List<Change> repairFollowers(PlanInput input);

    /**
     * The state of the cluster. All times are milliseconds of the same monotonic clock.
     *
     * @param stableSince when the set of nodes changed most recently
     * @param nodes all registered nodes
     */
    record PlanInput(
            long now,
            long stableSince,
            List<PlanNode> nodes,
            List<PlanWheel> wheels,
            int timeWheelsPerNode) {
        public PlanInput {
            nodes = List.copyOf(nodes);
            wheels = List.copyOf(wheels);
        }
    }

    record PlanNode(String nodeId, boolean ready) {}

    /**
     * A time wheel.
     *
     * @param leader null if there is none
     * @param follower null if there is none
     * @param switching whether the Leader has been chosen, but has not taken over yet
     * @param planned whether it is a planned handover, only relevant while {@code switching}
     * @param lastMovedAt when the last planned handover began, null if this is not known
     */
    record PlanWheel(
            String twId,
            String leader,
            String follower,
            boolean switching,
            boolean planned,
            TimeWheelLifecycle lifecycle,
            Long lastMovedAt) {
        /**
         * Returns whether nobody works on it because of a failure. The first Leader of a new time
         * wheel is part of its creation instead.
         */
        public boolean isFailing() {
            return lifecycle != TimeWheelLifecycle.CREATING
                    && (leader == null || (switching && !planned));
        }
    }

    /** One change, which is executed in a transaction of its own. */
    sealed interface Change {
        /**
         * @param follower null for none
         */
        record SetFollower(String twId, String follower) implements Change {}

        /** Hands a time wheel over to another node. */
        record MoveLeader(String twId, String target) implements Change {}

        record AddTimeWheels(int count) implements Change {}

        /** Makes retiring time wheels active again. */
        record Reactivate(List<String> twIds) implements Change {
            public Reactivate {
                twIds = List.copyOf(twIds);
            }
        }
    }
}

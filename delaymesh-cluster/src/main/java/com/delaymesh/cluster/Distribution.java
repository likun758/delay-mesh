// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster;

import com.delaymesh.cluster.controller.AssignmentPlanner;
import com.delaymesh.cluster.controller.AssignmentPlanner.PlanInput;
import com.delaymesh.cluster.controller.AssignmentPlanner.PlanNode;
import com.delaymesh.cluster.controller.AssignmentPlanner.PlanWheel;
import com.delaymesh.cluster.etcd.NodeStatus;
import com.delaymesh.cluster.etcd.TimeWheelRecord;
import com.delaymesh.cluster.etcd.TimeWheelStatus;
import com.delaymesh.common.SwitchReason;
import com.delaymesh.common.TimeWheelLifecycle;
import java.util.List;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.stream.Stream;

/**
 * Asks the {@link AssignmentPlanner} how the time wheels should be distributed, and converts its
 * answer to transactions. Also completes the creation of time wheels. Without side effects.
 */
final class Distribution {
    private final int timeWheelsPerNode;
    private final ControllerPlanner creation;
    private final AssignmentPlanner planner = AssignmentPlanner.create();

    Distribution(int timeWheelsPerNode, ControllerPlanner creation) {
        this.timeWheelsPerNode = timeWheelsPerNode;
        this.creation = creation;
    }

    /**
     * Returns the next changes, which are independent of each other.
     *
     * @param nanoTime the current time of {@link Switchover#startedAt}
     */
    List<Change> plan(ClusterState state, TermMetadata metadata, Pace pace, long nanoTime) {
        if (pace.waiting()) {
            // The first nodes that come back would get everything.
            return List.of();
        }
        PlanInput input = input(state, metadata, pace);
        Set<String> unseen = pace.unseen();
        List<AssignmentPlanner.Change> planned =
                unseen.isEmpty() ? planner.plan(input) : planner.repairFollowers(input);
        List<Change> changes =
                planned.stream()
                        .flatMap(change -> convert(change, state, metadata, nanoTime))
                        .filter(change ->
                                change.writes().stream()
                                        .noneMatch(write -> unseen.contains(write.key())))
                        .toList();
        if (!planned.isEmpty()
                || !unseen.isEmpty()
                || input.wheels().stream().anyMatch(PlanWheel::isFailing)) {
            return changes;
        }
        return creation.complete(state, metadata).stream().toList();
    }

    private PlanInput input(ClusterState state, TermMetadata metadata, Pace pace) {
        List<PlanNode> nodes =
                state.nodes().entrySet().stream()
                        .map(node ->
                                new PlanNode(
                                        node.getKey(),
                                        node.getValue().value().status() == NodeStatus.READY))
                        .toList();
        List<PlanWheel> wheels =
                state.timeWheels().entrySet().stream()
                        .filter(entry -> isKnown(entry.getKey(), metadata))
                        .map(entry -> wheel(entry.getKey(), entry.getValue().value(), state, pace))
                        .toList();
        // It would be wrong to balance or to replace time wheels that are only not visible.
        long stableSince = metadata.isCompleteIn(state) ? pace.stableSince() : pace.now();
        return new PlanInput(pace.now(), stableSince, nodes, wheels, timeWheelsPerNode);
    }

    /** One that is closed is about to be deleted. */
    private static boolean isKnown(String twId, TermMetadata metadata) {
        return !metadata.skipsTimeWheel(twId) && !metadata.stored().isClosed(twId);
    }

    private static PlanWheel wheel(
            String twId, TimeWheelRecord timeWheel, ClusterState state, Pace pace) {
        return new PlanWheel(
                twId,
                state.hasValidLeader(timeWheel) ? timeWheel.leader() : null,
                timeWheel.follower(),
                timeWheel.status() == TimeWheelStatus.SWITCHING,
                timeWheel.switchReason() == SwitchReason.PLANNED,
                timeWheel.lifecycle(),
                pace.lastMovedAt().get(twId));
    }

    /** Empty if it is not possible yet. */
    private Stream<Change> convert(
            AssignmentPlanner.Change change,
            ClusterState state,
            TermMetadata metadata,
            long nanoTime) {
        return switch (change) {
            case AssignmentPlanner.Change.SetFollower(String twId, String follower) ->
                    Stream.of(
                            new ChangeBuilder(state, metadata)
                                    .put(
                                            twId,
                                            record(state, twId).withFollower(follower),
                                            "its Follower is now " + follower)
                                    .build());
            case AssignmentPlanner.Change.MoveLeader(String twId, String target) ->
                    move(twId, target, state, metadata, nanoTime).stream();
            case AssignmentPlanner.Change.AddTimeWheels(int count) ->
                    Stream.of(
                            creation.create(
                                    count, "there are too few time wheels", state, metadata));
            case AssignmentPlanner.Change.Reactivate(List<String> twIds) ->
                    Stream.of(reactivate(twIds, state, metadata));
        };
    }

    private static TimeWheelRecord record(ClusterState state, String twId) {
        return state.timeWheels().get(twId).value();
    }

    private static Optional<Change> move(
            String twId, String target, ClusterState state, TermMetadata metadata, long nanoTime) {
        TimeWheelRecord timeWheel = record(state, twId);
        if (!metadata.allowsLeader(twId, timeWheel)) {
            return Optional.empty();
        }
        long epoch = timeWheel.epoch() + 1;
        String instance = state.nodes().get(target).value().instanceId();
        Switchover switchover =
                new Switchover(
                        epoch,
                        target,
                        Leader.of(timeWheel),
                        Set.of(),
                        OptionalLong.of(nanoTime),
                        true);
        return Optional.of(
                new ChangeBuilder(state, metadata)
                        .switchLeader(
                                twId,
                                timeWheel.withLeader(target, instance, epoch, SwitchReason.PLANNED),
                                switchover,
                                "planned, to balance the nodes, from " + timeWheel.leader())
                        .build());
    }

    private static Change reactivate(
            List<String> twIds, ClusterState state, TermMetadata metadata) {
        ChangeBuilder change = new ChangeBuilder(state, metadata);
        for (String twId : twIds) {
            change.put(
                    twId,
                    record(state, twId).withLifecycle(TimeWheelLifecycle.ACTIVE),
                    "active again, because there are too few time wheels");
        }
        return change.build();
    }
}

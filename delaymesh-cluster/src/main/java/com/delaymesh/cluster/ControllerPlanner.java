// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster;

import com.delaymesh.cluster.etcd.TimeWheelRecord;
import com.delaymesh.cluster.etcd.TimeWheelStatus;
import com.delaymesh.common.TimeWheelLifecycle;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * Decides which time wheels are created and which ones need another Leader, from the state and from
 * what the Controller knows about the time before. All returned changes are independent of each
 * other. Without side effects.
 */
final class ControllerPlanner {
    private final int timeWheelsPerNode;

    ControllerPlanner(int timeWheelsPerNode) {
        this.timeWheelsPerNode = timeWheelsPerNode;
    }

    /**
     * Returns what has to be written to ETCD.
     *
     * @param metadata the result of the comparison with the storage, see {@link MetadataPlanner}
     * @param progress what the state does not show about the changes of Leaders
     */
    List<Change> plan(ClusterState state, TermMetadata metadata, Progress progress) {
        if (isNewCluster(state, metadata)) {
            boolean possible =
                    !state.readyNodes().isEmpty()
                            && !metadata.skipsNextNumber()
                            && !metadata.skipsRing();
            return possible
                    ? List.of(
                            create(
                                    timeWheelsPerNode,
                                    "the cluster has no time wheels",
                                    state,
                                    metadata))
                    : List.of();
        }
        return new LeaderPlanner(state, metadata, progress).plan();
    }

    /** What is unreadable, lost, or only known to the storage is still there. */
    private static boolean isNewCluster(ClusterState state, TermMetadata metadata) {
        return state.timeWheels().keySet().stream().allMatch(metadata.stored()::isClosed)
                && metadata.stored().isEmpty()
                && !metadata.skipsAnyTimeWheel()
                && metadata.lost(state).isEmpty();
    }

    /**
     * Creates time wheels, which get their Leaders and are published by later changes.
     *
     * @param count at most {@link ChangeBuilder#MAX_TIME_WHEELS}
     */
    Change create(int count, String reason, ClusterState state, TermMetadata metadata) {
        List<String> hashTags = new ArrayList<>();
        state.timeWheels().values().forEach(known -> hashTags.add(known.value().hashTag()));
        ChangeBuilder change = new ChangeBuilder(state, metadata);
        long number = state.nextNumberOrFirst();
        for (int i = 0; i < count; i++) {
            String hashTag = HashTags.choose(number, hashTags);
            hashTags.add(hashTag);
            change.put(Long.toString(number), created(hashTag), reason);
            number++;
        }
        return change.putNextNumber(number).build();
    }

    private static TimeWheelRecord created(String hashTag) {
        return new TimeWheelRecord(
                null,
                null,
                null,
                hashTag,
                0,
                TimeWheelStatus.UNASSIGNED,
                null,
                TimeWheelLifecycle.CREATING,
                Map.of());
    }

    /** Publishes the new time wheels as soon as all of them are running. */
    Optional<Change> complete(ClusterState state, TermMetadata metadata) {
        if (metadata.skipsRing()) {
            return Optional.empty();
        }
        ChangeBuilder change = new ChangeBuilder(state, metadata);
        for (Map.Entry<String, Versioned<TimeWheelRecord>> entry : state.timeWheels().entrySet()) {
            TimeWheelRecord timeWheel = entry.getValue().value();
            if (timeWheel.lifecycle() != TimeWheelLifecycle.CREATING
                    || metadata.skipsTimeWheel(entry.getKey())
                    || metadata.stored().isClosed(entry.getKey())) {
                continue;
            }
            if (timeWheel.status() != TimeWheelStatus.RUNNING || !state.hasValidLeader(timeWheel)) {
                return Optional.empty();
            }
            change.put(
                    entry.getKey(),
                    timeWheel.withLifecycle(TimeWheelLifecycle.ACTIVE),
                    "all new time wheels are running");
        }
        return change.isEmpty() ? Optional.empty() : Optional.of(change.build());
    }
}

// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster;

import com.delaymesh.cluster.etcd.NodeRecord;
import com.delaymesh.cluster.etcd.NodeStatus;
import com.delaymesh.cluster.etcd.TimeWheelRecord;
import com.delaymesh.cluster.etcd.TimeWheelStatus;
import com.delaymesh.common.SwitchReason;
import com.delaymesh.common.TimeWheelLifecycle;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.TreeMap;

/**
 * Decides what the Controller has to do now. Only the state counts, and not how it came about. All
 * returned changes are independent of each other. Without side effects.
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
     */
    List<Change> plan(ClusterState state, TermMetadata metadata) {
        if (isNewCluster(state, metadata)) {
            boolean possible =
                    hasReadyNode(state) && !metadata.skipsNextNumber() && !metadata.skipsRing();
            return possible ? List.of(createFirst(state, metadata)) : List.of();
        }
        List<Change> changes = new ArrayList<>(chooseLeaders(state, metadata));
        if (!metadata.skipsRing()) {
            completeCreation(state, metadata).ifPresent(changes::add);
        }
        return changes;
    }

    /** What is unreadable, lost, or only known to the storage is still there. */
    private static boolean isNewCluster(ClusterState state, TermMetadata metadata) {
        return state.timeWheels().keySet().stream().allMatch(metadata.stored()::isClosed)
                && metadata.stored().isEmpty()
                && !metadata.skipsAnyTimeWheel()
                && metadata.lost(state).isEmpty();
    }

    private static boolean hasReadyNode(ClusterState state) {
        return state.nodes().values().stream().anyMatch(ControllerPlanner::isReady);
    }

    private static boolean isReady(Versioned<NodeRecord> node) {
        return node.value().status() == NodeStatus.READY;
    }

    private Change createFirst(ClusterState state, TermMetadata metadata) {
        List<String> hashTags = new ArrayList<>();
        state.timeWheels().values().forEach(known -> hashTags.add(known.value().hashTag()));
        ChangeBuilder change = new ChangeBuilder(state, metadata);
        long number = state.nextNumberOrFirst();
        for (int i = 0; i < timeWheelsPerNode; i++) {
            String hashTag = HashTags.choose(number, hashTags);
            hashTags.add(hashTag);
            change.put(Long.toString(number), created(hashTag), "the cluster has no time wheels");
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

    /**
     * Each time wheel has a transaction of its own, so that a conflict does not hold up the others.
     */
    private static List<Change> chooseLeaders(ClusterState state, TermMetadata metadata) {
        Map<String, Integer> leaders = countLeadersOfReadyNodes(state, metadata);
        List<Change> changes = new ArrayList<>();
        state.timeWheels()
                .forEach((twId, known) -> {
                    if (mayHaveLeader(twId, known.value(), metadata)
                            && !state.hasValidLeader(known.value())) {
                        chooseLeader(state, metadata, twId, known.value(), leaders)
                                .ifPresent(changes::add);
                    }
                });
        return changes;
    }

    private static boolean mayHaveLeader(
            String twId, TimeWheelRecord timeWheel, TermMetadata metadata) {
        StoredTimeWheels stored = metadata.stored();
        // The Leader reads the hash tag from the storage. An old epoch has to be raised first,
        // because the next one may have been used already.
        return !metadata.skipsTimeWheel(twId)
                && stored.contains(twId)
                && !stored.isClosed(twId)
                && timeWheel.epoch() >= metadata.epoch(twId);
    }

    private static Map<String, Integer> countLeadersOfReadyNodes(
            ClusterState state, TermMetadata metadata) {
        Map<String, Integer> leaders = new TreeMap<>();
        state.nodes()
                .forEach((nodeId, node) -> {
                    if (isReady(node)) {
                        leaders.put(nodeId, 0);
                    }
                });
        state.timeWheels()
                .forEach((twId, known) -> {
                    if (!metadata.skipsTimeWheel(twId) && state.hasValidLeader(known.value())) {
                        leaders.computeIfPresent(
                                known.value().leader(), (nodeId, count) -> count + 1);
                    }
                });
        return leaders;
    }

    /**
     * @param leaders how many Leaders each ready node has, sorted by the node ID. The chosen node
     *     gets one more
     */
    private static Optional<Change> chooseLeader(
            ClusterState state,
            TermMetadata metadata,
            String twId,
            TimeWheelRecord timeWheel,
            Map<String, Integer> leaders) {
        Optional<String> node =
                leaders.entrySet().stream()
                        .min(Comparator.comparingInt(Map.Entry::getValue))
                        .map(Map.Entry::getKey);
        if (node.isPresent()) {
            leaders.merge(node.get(), 1, Integer::sum);
            String instance = state.nodes().get(node.get()).value().instanceId();
            TimeWheelRecord next =
                    timeWheel.withLeader(
                            node.get(), instance, timeWheel.epoch() + 1, SwitchReason.FAILOVER);
            return Optional.of(
                    new ChangeBuilder(state, metadata)
                            .put(twId, next, "failover, no valid Leader")
                            .build());
        }
        TimeWheelRecord next = timeWheel.withoutLeader(timeWheel.epoch());
        return next.equals(timeWheel)
                ? Optional.empty()
                : Optional.of(
                        new ChangeBuilder(state, metadata)
                                .put(twId, next, "no node is ready")
                                .build());
    }

    /** Publishes the new time wheels as soon as all of them are running. */
    private static Optional<Change> completeCreation(ClusterState state, TermMetadata metadata) {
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

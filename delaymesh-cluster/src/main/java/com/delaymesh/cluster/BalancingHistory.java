// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster;

import com.delaymesh.cluster.etcd.NodeStatus;
import com.delaymesh.cluster.etcd.TimeWheelRecord;
import java.time.Duration;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Remembers what must not be repeated too soon: changes of the nodes, handovers, and nodes that
 * could not take over.
 *
 * <p>The times are those of {@link ConnectedTime}. Not thread-safe.
 */
final class BalancingHistory {
    private static final Logger LOG = LoggerFactory.getLogger(BalancingHistory.class);

    /** How long nothing is balanced after a node could not take over. */
    static final long PAUSE = Duration.ofMinutes(10).toNanos();

    private record Member(String instanceId, NodeStatus status) {}

    /** The beginning of a planned handover, which may not have been executed. */
    private record Move(long epoch, long startedAt) {
        boolean isKnownIn(ClusterState state, String twId) {
            Versioned<TimeWheelRecord> timeWheel = state.timeWheels().get(twId);
            return timeWheel != null && timeWheel.value().epoch() >= epoch;
        }
    }

    private record Failure(String instanceId, long failedAt) {}

    private Map<String, Member> nodes = Map.of();
    private long stableSince;
    private final Map<String, Move> moves = new HashMap<>();

    /** By node ID. */
    private final Map<String, Failure> failures = new HashMap<>();

    /** Forgets everything except for the nodes, because another term begins. */
    void beginTerm(long now) {
        stableSince = now;
        moves.clear();
        failures.clear();
    }

    void observe(ClusterState state, long now) {
        Map<String, Member> current = new HashMap<>();
        state.nodes()
                .forEach((nodeId, known) ->
                        current.put(
                                nodeId,
                                new Member(known.value().instanceId(), known.value().status())));
        if (!current.equals(nodes)) {
            nodes = current;
            stableSince = now;
        }
        failures.entrySet()
                .removeIf(entry -> {
                    Failure failure = entry.getValue();
                    return !state.isRegistered(entry.getKey(), failure.instanceId())
                            || now - failure.failedAt() >= PAUSE;
                });
        moves.keySet().retainAll(state.timeWheels().keySet());
    }

    /**
     * A change has been written, or possibly.
     *
     * @param before the changes of Leaders that were not complete until now, by time wheel
     */
    void add(Change change, ClusterState state, Map<String, Switchover> before, long now) {
        change.handovers()
                .forEach(twId ->
                        moves.put(twId, new Move(change.switchovers().get(twId).epoch(), now)));
        change.switchovers()
                .forEach((twId, next) -> {
                    Switchover former = before.get(twId);
                    if (former != null && former.balancing()) {
                        Set<String> failed = new HashSet<>(next.failed());
                        failed.removeAll(former.failed());
                        failed.forEach(instanceId -> pause(instanceId, twId, state, now));
                    }
                });
    }

    /** Otherwise the same time wheels would go there and back again and again. */
    private void pause(String instanceId, String twId, ClusterState state, long now) {
        state.nodes()
                .forEach((nodeId, known) -> {
                    if (known.value().instanceId().equals(instanceId)) {
                        failures.put(nodeId, new Failure(instanceId, now));
                        LOG.warn(
                                "Node {} has not taken over time wheel {}. Nothing is balanced and"
                                        + " no time wheel is added for {} minutes, or until this"
                                        + " node restarts",
                                nodeId,
                                twId,
                                Duration.ofNanos(PAUSE).toMinutes());
                    }
                });
    }

    /** Returns since when it is possible to balance, or {@code now} during a pause. */
    long stableSince(long now) {
        return failures.isEmpty() ? stableSince : now;
    }

    /** Returns when each time wheel was last handed over. Leaves out what was not executed. */
    Map<String, Long> lastMoves(ClusterState state) {
        Map<String, Long> known = new HashMap<>();
        moves.forEach((twId, move) -> {
            if (move.isKnownIn(state, twId)) {
                known.put(twId, move.startedAt());
            }
        });
        return known;
    }
}

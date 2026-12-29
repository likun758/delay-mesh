// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster;

import com.delaymesh.cluster.etcd.TimeWheelRecord;
import java.time.Duration;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.OptionalLong;
import java.util.Set;
import java.util.stream.LongStream;
import java.util.stream.Stream;

/**
 * Decides which nodes may come back in a moment, so that they must not be replaced yet. After an
 * interruption of ETCD or of the network, all nodes register again at almost the same time.
 *
 * <p>There are two reasons to wait: more than half of the nodes are missing, or this node itself
 * was interrupted. No node is waited for once it has been missing for 10 seconds in all, no matter
 * how often there is a new reason.
 *
 * <p>All times are those of {@link ConnectedTime}. Not thread-safe.
 */
final class Absences {
    static final long LIMIT = Duration.ofSeconds(10).toNanos();

    /** When each node that is missing was found to be missing. */
    private final Map<String, Long> missingSince = new HashMap<>();

    /** Empty if there was no interruption. */
    private OptionalLong interruptedAt = OptionalLong.empty();

    /**
     * When more than half of the nodes were missing for the first time. Remains until all of them
     * are back or, after the time to wait, no more than half of them are missing.
     */
    private OptionalLong majorityMissingAt = OptionalLong.empty();

    /** The connection or the registration of this node was interrupted, and is back now. */
    void interrupted(long now) {
        interruptedAt = OptionalLong.of(now);
    }

    /**
     * Compares the registered nodes with those that the time wheels mention.
     *
     * @param formerLeaders nodes that also matter, although no time wheel mentions them any more
     */
    void observe(ClusterState state, Set<String> formerLeaders, long now) {
        Set<String> mentioned = new HashSet<>();
        state.timeWheels().values().forEach(known -> addNodes(known.value(), mentioned));
        Set<String> all = new HashSet<>(mentioned);
        all.addAll(state.nodes().keySet());
        observeMajority(all.size() - state.nodes().size(), all.size(), now);

        mentioned.addAll(formerLeaders);
        mentioned.removeAll(state.nodes().keySet());
        missingSince.keySet().retainAll(mentioned);
        mentioned.forEach(nodeId -> missingSince.putIfAbsent(nodeId, now));
    }

    private static void addNodes(TimeWheelRecord timeWheel, Set<String> nodes) {
        Stream.of(timeWheel.leader(), timeWheel.follower())
                .filter(nodeId -> nodeId != null)
                .forEach(nodes::add);
    }

    private void observeMajority(int missing, int all, long now) {
        boolean majority = missing * 2 > all;
        if (majorityMissingAt.isEmpty()) {
            if (majority) {
                majorityMissingAt = OptionalLong.of(now);
            }
        } else if (missing == 0 || (!majority && !isRecent(majorityMissingAt, now))) {
            majorityMissingAt = OptionalLong.empty();
        }
    }

    private static boolean isRecent(OptionalLong time, long now) {
        return time.isPresent() && now - time.getAsLong() < LIMIT;
    }

    /** Returns the missing nodes that must not be replaced yet. */
    Set<String> awaited(long now) {
        if (!isRecent(interruptedAt, now) && !isRecent(majorityMissingAt, now)) {
            return Set.of();
        }
        Set<String> awaited = new HashSet<>(missingSince.keySet());
        awaited.removeIf(nodeId -> now - missingSince.get(nodeId) >= LIMIT);
        return awaited;
    }

    /** Returns when the result of {@link #awaited} may change by itself. */
    OptionalLong nextDeadline(long now) {
        if (awaited(now).isEmpty()) {
            return OptionalLong.empty();
        }
        LongStream reasons =
                Stream.of(interruptedAt, majorityMissingAt).flatMapToLong(OptionalLong::stream);
        LongStream nodes = missingSince.values().stream().mapToLong(Long::longValue);
        return LongStream.concat(reasons, nodes)
                .map(time -> time + LIMIT)
                .filter(deadline -> deadline > now)
                .min();
    }
}

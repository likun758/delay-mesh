// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster;

import com.delaymesh.cluster.etcd.TimeWheelRecord;
import com.delaymesh.common.TimeWheelLifecycle;
import com.delaymesh.spi.storage.TimeWheelStat;
import java.util.Comparator;
import java.util.List;
import java.util.Map;

/** Chooses the time wheels that leave the hash ring. Without side effects. */
final class Shrinking {
    private Shrinking() {}

    /**
     * Returns how many time wheels leave the hash ring now. At least one always stays.
     *
     * @param target how many there should be in the end
     */
    static int count(ClusterState state, TermMetadata metadata, long target) {
        long creating =
                state.timeWheels().values().stream()
                        .filter(known -> known.value().lifecycle() == TimeWheelLifecycle.CREATING)
                        .count();
        long active = candidates(state, metadata).size();
        long surplus = active + creating - target;
        long limit = Math.min(ChangeBuilder.MAX_TIME_WHEELS, active - 1);
        return (int) Math.max(0, Math.min(surplus, limit));
    }

    /** Returns the time wheels that can leave the hash ring. */
    static List<String> candidates(ClusterState state, TermMetadata metadata) {
        return state.timeWheels().entrySet().stream()
                .filter(entry ->
                        entry.getValue().value().lifecycle() == TimeWheelLifecycle.ACTIVE
                                && !metadata.skipsTimeWheel(entry.getKey())
                                && !metadata.stored().isClosed(entry.getKey()))
                .map(Map.Entry::getKey)
                .toList();
    }

    /**
     * Returns those with the fewest pending messages, sorted by their number. Among equal ones, the
     * most recent ones are chosen.
     */
    static List<String> choose(Map<String, TimeWheelStat> candidates, int count) {
        return candidates.keySet().stream()
                .sorted(
                        Comparator.<String>comparingLong(twId -> candidates.get(twId).pending())
                                .thenComparing(ClusterState.BY_NUMBER.reversed()))
                .limit(count)
                .sorted(ClusterState.BY_NUMBER)
                .toList();
    }

    static Change retire(List<String> twIds, ClusterState state, TermMetadata metadata) {
        ChangeBuilder change = new ChangeBuilder(state, metadata);
        for (String twId : twIds) {
            TimeWheelRecord timeWheel = state.timeWheels().get(twId).value();
            change.put(
                    twId,
                    timeWheel.withLifecycle(TimeWheelLifecycle.RETIRING),
                    "retiring, because an administrator reduces the number of time wheels");
        }
        return change.build();
    }
}

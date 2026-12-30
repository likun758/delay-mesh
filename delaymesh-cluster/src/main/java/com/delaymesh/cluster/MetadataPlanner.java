// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster;

import com.delaymesh.cluster.etcd.TimeWheelRecord;
import com.delaymesh.cluster.etcd.TimeWheelStatus;
import com.delaymesh.common.TimeWheelLifecycle;
import com.delaymesh.spi.storage.TimeWheelMeta;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * Compares the time wheels in ETCD with those in the storage, and decides what each side lacks.
 * Without side effects.
 */
final class MetadataPlanner {
    private MetadataPlanner() {}

    /**
     * Returns the next change that ETCD needs, or empty if it lacks nothing. After the change,
     * there may be another one. What must not be written, and what depends on it, is left out.
     */
    static Optional<Change> repair(ClusterState state, TermMetadata metadata) {
        StoredTimeWheels stored = metadata.stored();
        ChangeBuilder change = new ChangeBuilder(state, metadata);
        if (!metadata.skipsNextNumber() && stored.nextNumber() > state.nextNumberOrFirst()) {
            change.putNextNumber(stored.nextNumber());
        }
        raiseEpochs(state, metadata, change);
        removeClosed(state, metadata, change);
        if (!metadata.skipsRing()) {
            restoreMissing(state, metadata, change);
        }
        return change.isEmpty() ? Optional.empty() : Optional.of(change.build());
    }

    private static void raiseEpochs(
            ClusterState state, TermMetadata metadata, ChangeBuilder change) {
        state.timeWheels()
                .forEach((twId, known) -> {
                    long epoch = metadata.epoch(twId);
                    if (!change.isFull()
                            && !metadata.skipsTimeWheel(twId)
                            && !metadata.stored().isClosed(twId)
                            && known.value().epoch() < epoch) {
                        change.put(
                                twId,
                                known.value().withoutLeader(epoch),
                                "there was a greater epoch than " + known.value().epoch());
                    }
                });
    }

    /**
     * Nobody can take them over any more. Usually they are being deleted, but after ETCD has been
     * restored from an old backup, they may be in any stage.
     */
    private static void removeClosed(
            ClusterState state, TermMetadata metadata, ChangeBuilder change) {
        state.timeWheels()
                .forEach((twId, known) -> {
                    boolean leavesRing = known.value().lifecycle() == TimeWheelLifecycle.ACTIVE;
                    if (!change.isFull()
                            && !metadata.skipsTimeWheel(twId)
                            && metadata.stored().isClosed(twId)
                            && !(leavesRing && metadata.skipsRing())) {
                        change.remove(twId, "it is closed forever");
                    }
                });
    }

    /** Leaves out what was lost during this term: only the next Controller restores it. */
    private static void restoreMissing(
            ClusterState state, TermMetadata metadata, ChangeBuilder change) {
        StoredTimeWheels stored = metadata.stored();
        stored.hashTags().keySet().stream()
                .filter(twId -> !stored.isClosed(twId))
                .filter(twId -> !state.timeWheels().containsKey(twId))
                .filter(twId -> !metadata.seenEpochs().containsKey(twId))
                .sorted(ClusterState.BY_NUMBER)
                .limit(change.remaining())
                .forEach(twId ->
                        change.put(
                                twId,
                                restored(stored.hashTags().get(twId), stored.epoch(twId)),
                                "missing in ETCD, but not in the storage"));
    }

    /** There are messages already, so it is active at once. */
    private static TimeWheelRecord restored(String hashTag, long epoch) {
        return new TimeWheelRecord(
                null,
                null,
                null,
                hashTag,
                epoch,
                TimeWheelStatus.UNASSIGNED,
                null,
                TimeWheelLifecycle.ACTIVE,
                Map.of());
    }

    /** Returns the next number to save together with a time wheel. */
    static long numberToSave(ClusterState state, TermMetadata metadata) {
        return metadata.skipsNextNumber()
                ? metadata.stored().nextNumber()
                : state.nextNumberOrFirst();
    }

    /**
     * Returns the time wheels that have to be saved in the storage. If it only has a smaller next
     * number, any time wheel is good enough to save the number with it.
     */
    static List<TimeWheelMeta> unsaved(ClusterState state, TermMetadata metadata) {
        StoredTimeWheels stored = metadata.stored();
        List<TimeWheelMeta> all = new ArrayList<>();
        state.timeWheels()
                .forEach((twId, known) -> {
                    if (!metadata.skipsTimeWheel(twId)) {
                        all.add(new TimeWheelMeta(twId, known.value().hashTag()));
                    }
                });
        List<TimeWheelMeta> missing =
                all.stream().filter(timeWheel -> !stored.contains(timeWheel.twId())).toList();
        if (missing.isEmpty()
                && !metadata.skipsNextNumber()
                && stored.nextNumber() < state.nextNumberOrFirst()) {
            return all.stream().limit(1).toList();
        }
        return missing;
    }
}

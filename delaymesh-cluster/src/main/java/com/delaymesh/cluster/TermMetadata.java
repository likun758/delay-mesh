// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster;

import com.delaymesh.cluster.etcd.EtcdKeys;
import com.delaymesh.cluster.etcd.TimeWheelRecord;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;

/**
 * What the Controller has found out in its term, and what the mirror does not show. Immutable.
 *
 * @param stored what the storage contains
 * @param seenEpochs the greatest epoch of each time wheel that was seen in ETCD during this term
 * @param skipped the keys that must not be written: they cannot be read, or have only just been
 *     repaired. The mirror may show an earlier value of them, or nothing
 */
record TermMetadata(StoredTimeWheels stored, Map<String, Long> seenEpochs, Set<String> skipped) {
    static final TermMetadata EMPTY = new TermMetadata(StoredTimeWheels.EMPTY, Map.of(), Set.of());

    TermMetadata {
        seenEpochs = Map.copyOf(seenEpochs);
        skipped = Set.copyOf(skipped);
    }

    /** Remembers the time wheels in the mirror. */
    TermMetadata seeing(ClusterState state) {
        Map<String, Long> seen = new HashMap<>(seenEpochs);
        state.timeWheels()
                .forEach((twId, known) -> seen.merge(twId, known.value().epoch(), Math::max));
        return new TermMetadata(stored, seen, skipped);
    }

    /**
     * Returns what cannot be read and is not skipped yet.
     *
     * @param direct has been read from ETCD itself
     */
    Set<String> newlyUnreadable(ClusterState direct) {
        Set<String> found = new HashSet<>(direct.unreadable());
        found.removeIf(key -> !isOfController(key) || skipped.contains(key));
        return found;
    }

    /** Skips what cannot be read, in addition to what is skipped already. */
    TermMetadata skippingUnreadable(ClusterState direct) {
        Map<String, Long> seen = new HashMap<>(seenEpochs);
        Set<String> all = new HashSet<>(skipped);
        for (String key : newlyUnreadable(direct)) {
            all.add(key);
            // It exists, although its epoch is not known.
            EtcdKeys.timeWheelOf(key).ifPresent(twId -> seen.putIfAbsent(twId, 0L));
        }
        return new TermMetadata(stored, seen, all);
    }

    private static boolean isOfController(String key) {
        return key.equals(EtcdKeys.RING)
                || key.equals(EtcdKeys.NEXT_TW_ID)
                || EtcdKeys.timeWheelOf(key).isPresent();
    }

    /**
     * Returns the skipped keys that can be read again, or have been deleted, and that the mirror
     * shows as they are.
     *
     * @param direct has been read from ETCD itself
     */
    Set<String> repaired(ClusterState direct, ClusterState mirrored) {
        Set<String> repaired = new HashSet<>(skipped);
        repaired.removeAll(direct.unreadable());
        repaired.removeIf(key -> direct.revisionOf(key) != mirrored.revisionOf(key));
        return repaired;
    }

    /**
     * Returns the time wheels that have to be compared with the storage again because of repaired
     * keys. With the hash ring, those can be restored that had to wait for it.
     */
    Set<String> outdated(Set<String> repaired, ClusterState mirrored) {
        Set<String> outdated = new HashSet<>();
        if (repaired.contains(EtcdKeys.RING)) {
            outdated.addAll(stored.hashTags().keySet());
            outdated.removeAll(mirrored.timeWheels().keySet());
        }
        repaired.forEach(key -> EtcdKeys.timeWheelOf(key).ifPresent(outdated::add));
        return outdated;
    }

    /** Uses what the storage contains now, and no longer skips the repaired keys. */
    TermMetadata comparedWith(StoredTimeWheels content, Set<String> repaired) {
        Set<String> remaining = new HashSet<>(skipped);
        remaining.removeAll(repaired);
        return new TermMetadata(content, seenEpochs, remaining);
    }

    TermMetadata withStored(StoredTimeWheels content) {
        return new TermMetadata(content, seenEpochs, skipped);
    }

    boolean skipsTimeWheel(String twId) {
        return skipped.contains(EtcdKeys.timeWheel(twId));
    }

    boolean skipsAnyTimeWheel() {
        return skipped.stream().anyMatch(key -> EtcdKeys.timeWheelOf(key).isPresent());
    }

    boolean skipsRing() {
        return skipped.contains(EtcdKeys.RING);
    }

    boolean skipsNextNumber() {
        return skipped.contains(EtcdKeys.NEXT_TW_ID);
    }

    /**
     * Returns whether a time wheel can get another Leader. The Leader reads the hash tag from the
     * storage. An old epoch has to be raised first, because the next one may have been used
     * already.
     */
    boolean allowsLeader(String twId, TimeWheelRecord timeWheel) {
        return !skipsTimeWheel(twId)
                && stored.contains(twId)
                && !stored.isClosed(twId)
                && timeWheel.epoch() >= epoch(twId);
    }

    /** Returns the smallest epoch that a time wheel can have now. */
    long epoch(String twId) {
        return Math.max(stored.epoch(twId), seenEpochs.getOrDefault(twId, 0L));
    }

    /**
     * Returns whether the state shows all time wheels. If not, their number and their distribution
     * are not known.
     */
    boolean isCompleteIn(ClusterState state) {
        return skipped.isEmpty()
                && lost(state).isEmpty()
                && stored.hashTags().keySet().stream()
                        .allMatch(twId ->
                                stored.isClosed(twId) || state.timeWheels().containsKey(twId));
    }

    /** Returns the closed time wheels that are only left in the storage. */
    Set<String> leftovers(ClusterState state) {
        Set<String> leftovers = new HashSet<>(stored.hashTags().keySet());
        leftovers.removeIf(twId ->
                !stored.isClosed(twId)
                        || state.timeWheels().containsKey(twId)
                        || skipsTimeWheel(twId));
        return leftovers;
    }

    /** Returns the open time wheels that were in ETCD during this term, but are not any more. */
    Set<String> lost(ClusterState state) {
        Set<String> lost = new HashSet<>(seenEpochs.keySet());
        lost.removeIf(twId ->
                state.timeWheels().containsKey(twId)
                        || skipsTimeWheel(twId)
                        || stored.isClosed(twId));
        return lost;
    }
}

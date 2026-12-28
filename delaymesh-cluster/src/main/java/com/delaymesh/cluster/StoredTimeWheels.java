// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster;

import com.delaymesh.spi.storage.ClusterMeta;
import com.delaymesh.spi.storage.StoragePlugin;
import com.delaymesh.spi.storage.TimeWheelMeta;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CancellationException;
import java.util.function.BooleanSupplier;

/**
 * What the storage knows about the time wheels. After reading it, the Controller only adds what it
 * saves itself.
 *
 * @param hashTags by the ID of the time wheel
 * @param epochs by the ID of the time wheel, when they were read
 * @param nextNumber the number of the next time wheel
 */
record StoredTimeWheels(Map<String, String> hashTags, Map<String, Long> epochs, long nextNumber) {
    static final StoredTimeWheels EMPTY = new StoredTimeWheels(Map.of(), Map.of(), 1);

    StoredTimeWheels {
        hashTags = Map.copyOf(hashTags);
        epochs = Map.copyOf(epochs);
    }

    /**
     * Reads the storage again. Each epoch is a request, so only those are read that are not known
     * yet, or are asked for.
     *
     * @param outdated the time wheels whose epochs may have changed
     * @throws CancellationException if it is cancelled between two requests
     */
    StoredTimeWheels refresh(
            StoragePlugin storage, Set<String> outdated, BooleanSupplier cancelled) {
        ClusterMeta meta = storage.loadMeta();
        Map<String, String> newTags = new HashMap<>();
        Map<String, Long> newEpochs = new HashMap<>();
        for (TimeWheelMeta timeWheel : meta.timeWheels()) {
            if (cancelled.getAsBoolean()) {
                throw new CancellationException("the Controller is closed");
            }
            String twId = timeWheel.twId();
            newTags.put(twId, timeWheel.hashTag());
            boolean known = epochs.containsKey(twId) && !outdated.contains(twId);
            newEpochs.put(twId, known ? epochs.get(twId) : storage.currentEpoch(twId));
        }
        return new StoredTimeWheels(newTags, newEpochs, meta.nextTwId());
    }

    boolean contains(String twId) {
        return hashTags.containsKey(twId);
    }

    /** Returns the epoch of a time wheel, 0 if there is none. */
    long epoch(String twId) {
        return epochs.getOrDefault(twId, 0L);
    }

    /** Returns whether a time wheel is closed forever, so that it cannot have a Leader. */
    boolean isClosed(String twId) {
        return epoch(twId) == StoragePlugin.CLOSED_EPOCH;
    }

    /** Returns whether there is no time wheel, apart from closed ones. */
    boolean isEmpty() {
        return hashTags.keySet().stream().allMatch(this::isClosed);
    }

    /** Returns the content after a time wheel has been saved. */
    StoredTimeWheels with(TimeWheelMeta saved, long number) {
        Map<String, String> all = new HashMap<>(hashTags);
        all.putIfAbsent(saved.twId(), saved.hashTag());
        Map<String, Long> allEpochs = new HashMap<>(epochs);
        allEpochs.putIfAbsent(saved.twId(), 0L);
        return new StoredTimeWheels(all, allEpochs, Math.max(nextNumber, number));
    }
}

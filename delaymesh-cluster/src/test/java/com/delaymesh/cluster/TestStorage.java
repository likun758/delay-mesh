// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster;

import com.delaymesh.spi.storage.ClusterMeta;
import com.delaymesh.spi.storage.StoragePlugin;
import com.delaymesh.spi.storage.StorageUnavailableException;
import com.delaymesh.spi.storage.TimeWheelMeta;
import java.lang.reflect.Proxy;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;

/** The metadata of the time wheels in memory. The cluster uses nothing else of the storage. */
final class TestStorage {
    /** How many calls fail from now on. */
    final AtomicInteger failures = new AtomicInteger();

    /** Gets the name of each operation before it is executed. */
    volatile Consumer<String> before = operation -> {};

    // Guarded by this.
    private final Map<String, String> hashTags = new TreeMap<>();
    private final Map<String, Long> epochs = new TreeMap<>();
    private long nextNumber = 1;

    /** Returns what the cluster uses. */
    StoragePlugin plugin() {
        return (StoragePlugin)
                Proxy.newProxyInstance(
                        getClass().getClassLoader(),
                        new Class<?>[] {StoragePlugin.class},
                        (proxy, method, arguments) -> call(method.getName(), arguments));
    }

    private Object call(String operation, Object[] arguments) {
        before.accept(operation);
        if (failures.getAndUpdate(left -> Math.max(0, left - 1)) > 0) {
            throw new StorageUnavailableException("a failure of the test", null);
        }
        return switch (operation) {
            case "loadMeta" -> loadMeta();
            case "currentEpoch" -> currentEpoch((String) arguments[0]);
            case "saveTimeWheel" -> {
                TimeWheelMeta meta = (TimeWheelMeta) arguments[0];
                save(meta.twId(), meta.hashTag(), (long) arguments[1]);
                yield null;
            }
            default -> throw new UnsupportedOperationException(operation);
        };
    }

    synchronized ClusterMeta loadMeta() {
        List<TimeWheelMeta> all =
                hashTags.entrySet().stream()
                        .map(entry -> new TimeWheelMeta(entry.getKey(), entry.getValue()))
                        .toList();
        return new ClusterMeta(all, nextNumber);
    }

    private synchronized long currentEpoch(String twId) {
        return epochs.getOrDefault(twId, 0L);
    }

    synchronized void save(String twId, String hashTag, long number) {
        hashTags.putIfAbsent(twId, hashTag);
        nextNumber = Math.max(nextNumber, number);
    }

    synchronized void setEpoch(String twId, long epoch) {
        epochs.put(twId, epoch);
    }
}

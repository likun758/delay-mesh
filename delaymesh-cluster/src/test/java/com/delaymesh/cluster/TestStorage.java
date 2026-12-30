// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster;

import com.delaymesh.spi.storage.ClusterMeta;
import com.delaymesh.spi.storage.StaleEpochException;
import com.delaymesh.spi.storage.StoragePlugin;
import com.delaymesh.spi.storage.StorageUnavailableException;
import com.delaymesh.spi.storage.TimeWheelMeta;
import com.delaymesh.spi.storage.TimeWheelStat;
import java.lang.reflect.Proxy;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;

/** What the cluster uses of the storage, in memory. There are no messages, only their numbers. */
final class TestStorage {
    /** How many calls fail from now on. */
    final AtomicInteger failures = new AtomicInteger();

    /** Gets the name of each operation before it is executed. */
    volatile Consumer<String> before = operation -> {};

    // Guarded by this.
    private final Map<String, String> hashTags = new TreeMap<>();
    private final Map<String, Long> epochs = new TreeMap<>();
    private final Map<String, TimeWheelStat> stats = new TreeMap<>();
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
            case "stat" -> stat((String) arguments[0]);
            case "recount" -> {
                checkEpoch((String) arguments[0], (long) arguments[1]);
                yield stat((String) arguments[0]).pending();
            }
            case "takeOver" -> {
                takeOver((String) arguments[0], (long) arguments[1]);
                yield null;
            }
            case "deleteTimeWheel" -> {
                delete((String) arguments[0]);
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
        return hashTags.containsKey(twId) ? epochs.getOrDefault(twId, 0L) : 0;
    }

    private synchronized void checkEpoch(String twId, long epoch) {
        long current = epochs.getOrDefault(twId, 0L);
        if (epoch < current || !hashTags.containsKey(twId)) {
            throw new StaleEpochException(twId, epoch, current);
        }
    }

    synchronized void takeOver(String twId, long epoch) {
        checkEpoch(twId, epoch);
        epochs.put(twId, epoch);
    }

    /** Returns the epoch, also if the time wheel has been deleted. */
    synchronized long epoch(String twId) {
        return epochs.getOrDefault(twId, 0L);
    }

    /** The epoch remains, so that nobody can use the time wheel again. */
    private synchronized void delete(String twId) {
        hashTags.remove(twId);
    }

    private synchronized TimeWheelStat stat(String twId) {
        return stats.getOrDefault(twId, new TimeWheelStat(0, 0, 0));
    }

    synchronized void setStat(String twId, TimeWheelStat stat) {
        stats.put(twId, stat);
    }

    synchronized void save(String twId, String hashTag, long number) {
        hashTags.putIfAbsent(twId, hashTag);
        nextNumber = Math.max(nextNumber, number);
    }

    synchronized void setEpoch(String twId, long epoch) {
        epochs.put(twId, epoch);
    }
}

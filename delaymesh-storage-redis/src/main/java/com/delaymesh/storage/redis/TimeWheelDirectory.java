// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.storage.redis;

import com.delaymesh.spi.storage.StaleEpochException;
import com.delaymesh.spi.storage.StorageException;
import com.delaymesh.spi.storage.StoragePlugin;
import java.time.Clock;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;

/**
 * Finds the keys of a time wheel. Its hash tag never changes, so it is cached forever.
 *
 * <p>A time wheel that is not in the cache may have been created by another node, so the metadata
 * is read again, but at most once per second: otherwise, queries with random message IDs would read
 * all of it each time.
 */
final class TimeWheelDirectory {
    private static final long MIN_INTERVAL_MILLIS = 1_000;

    private final RedisKeys keys;
    private final Clock clock;
    private final Supplier<Map<String, String>> loader;
    private final Map<String, RedisKeys.Wheel> wheels = new ConcurrentHashMap<>();
    private final AtomicReference<Reload> lastReload = new AtomicReference<>();

    /**
     * @param loader reads the hash tags of all time wheels, or throws a {@link StorageException}
     */
    TimeWheelDirectory(RedisKeys keys, Clock clock, Supplier<Map<String, String>> loader) {
        this.keys = keys;
        this.clock = clock;
        this.loader = loader;
    }

    private record Reload(long startedAt, CompletableFuture<Void> end) {
        /** After the clock was set back, a time in the future must not block all reloads. */
        boolean isRecent(long now) {
            return now >= startedAt && now - startedAt < MIN_INTERVAL_MILLIS;
        }
    }

    /**
     * Returns the keys of a time wheel, or empty if there is none.
     *
     * @throws StorageException if that cannot be found out
     */
    Optional<RedisKeys.Wheel> find(String twId) {
        RedisKeys.Wheel wheel = wheels.get(twId);
        if (wheel == null) {
            reloadUnlessRecent();
            wheel = wheels.get(twId);
        }
        return Optional.ofNullable(wheel);
    }

    /**
     * Returns the keys of a time wheel for a write.
     *
     * @throws StaleEpochException if there is none, as if it were closed
     */
    RedisKeys.Wheel require(String twId, long epoch) {
        return find(twId).orElseThrow(() -> unknown(twId, epoch));
    }

    /**
     * Like {@link #require}, but always reads the metadata if the time wheel is not in the cache.
     * An election may follow the creation by another node immediately, and is rare.
     */
    RedisKeys.Wheel requireLatest(String twId, long epoch) {
        if (!wheels.containsKey(twId)) {
            addAll(loader.get());
        }
        RedisKeys.Wheel wheel = wheels.get(twId);
        if (wheel == null) {
            throw unknown(twId, epoch);
        }
        return wheel;
    }

    private static StaleEpochException unknown(String twId, long epoch) {
        return new StaleEpochException(twId, epoch, StoragePlugin.CLOSED_EPOCH);
    }

    void addAll(Map<String, String> hashTags) {
        hashTags.forEach(this::add);
    }

    void add(String twId, String hashTag) {
        wheels.put(twId, keys.wheel(hashTag));
    }

    void remove(String twId) {
        wheels.remove(twId);
    }

    /** Reads the metadata, or waits for another thread that is doing so. */
    private void reloadUnlessRecent() {
        Reload own = new Reload(clock.millis(), new CompletableFuture<>());
        Reload current =
                lastReload.updateAndGet(
                        last -> last != null && last.isRecent(own.startedAt()) ? last : own);
        if (current == own) {
            run(own);
        } else {
            await(current);
        }
    }

    private void run(Reload reload) {
        try {
            addAll(loader.get());
            reload.end().complete(null);
        } catch (RuntimeException | Error e) {
            // Does not count, so that the next one tries again.
            lastReload.compareAndSet(reload, null);
            reload.end().completeExceptionally(e);
            throw e;
        }
    }

    /** Ends in time, because the loader does. */
    private static void await(Reload reload) {
        try {
            reload.end().join();
        } catch (CompletionException e) {
            if (e.getCause() instanceof StorageException failure) {
                throw failure;
            }
            throw e;
        }
    }
}

// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.storage.redis;

import com.delaymesh.spi.storage.StoragePlugin;
import com.delaymesh.testsupport.MutableClock;
import com.delaymesh.testsupport.StoragePluginContract;
import io.lettuce.core.api.sync.RedisCommands;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;

/** The storage contract with a real Redis, which deletes data in real time. */
abstract class RedisContract extends StoragePluginContract {
    /** Enough for the steps of a test before the data expires. */
    private static final Duration TIME_BEFORE_EXPIRY = Duration.ofSeconds(2);

    abstract RedisServers servers();

    @Override
    protected StoragePlugin createPlugin() {
        return new RedisStoragePlugin();
    }

    @Override
    protected Map<String, String> config() {
        return servers().config();
    }

    @Override
    protected Instant expiryTestStart(Duration lifetime) {
        return Instant.now().minus(lifetime).plus(TIME_BEFORE_EXPIRY);
    }

    @Override
    protected void awaitExpiry(MutableClock clock, Instant expiresAt) {
        // By the clock of Redis, which differs a little. It keeps a key during its last
        // millisecond.
        RedisCommands<String, String> redis = servers().commands(0);
        Await.until("the data has expired", () -> millis(redis.time()) > expiresAt.toEpochMilli());
        super.awaitExpiry(clock, expiresAt);
    }

    /** Converts the seconds and microseconds that Redis returns. */
    private static long millis(List<String> time) {
        return Long.parseLong(time.get(0)) * 1_000 + Long.parseLong(time.get(1)) / 1_000;
    }
}

// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.storageredis;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.delaymesh.spi.storage.StoragePlugin;
import com.delaymesh.testsupport.MutableClock;
import com.delaymesh.testsupport.StoragePluginContract;
import io.lettuce.core.api.sync.RedisCommands;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;

abstract class RedisContract extends StoragePluginContract {
    /** Data expires so long after the start of a test. */
    private static final Duration TIME_TO_LIVE = Duration.ofSeconds(3);

    abstract RedisServers servers();

    @Override
    protected StoragePlugin createPlugin() {
        return RedisServers.newPlugin();
    }

    @Override
    protected Map<String, String> config() {
        return servers().config();
    }

    @Override
    protected Instant expiryTestStart(Duration lifetime) {
        return Instant.now().minus(lifetime).plus(TIME_TO_LIVE);
    }

    @Override
    protected void awaitExpiry(MutableClock clock, Instant expiresAt) {
        // The clock of a container may differ a little.
        Waiting.until(expiresAt.plusMillis(300));
        clock.set(expiresAt.plusMillis(1));
    }

    static void assertNoFullScans(RedisServers servers) {
        for (RedisCommands<String, String> redis : servers.allCommands()) {
            String used = redis.info("commandstats");
            assertTrue(used.contains("cmdstat_evalsha"), "nothing has been executed");
            assertFalse(used.contains("cmdstat_keys:"), "KEYS was used");
            assertFalse(used.contains("cmdstat_scan:"), "SCAN was used");
        }
    }
}

// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.storageredis;

import static com.delaymesh.acceptance.storageredis.Messages.WHEEL;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.delaymesh.spi.storage.StoragePlugin;
import com.delaymesh.spi.storage.TimeRange;
import io.lettuce.core.api.sync.RedisCommands;
import java.time.Clock;
import java.time.Duration;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Isolated;

/** Check 9: the plugin leaves nothing behind, and scans do not hold up other operations. */
@Isolated("counts all threads of the process")
class ResourcesTest {
    private static final int ROUNDS = 5;

    @Test
    void closingReleasesEverything() {
        try (RedisServers servers = RedisServers.standalone("redis:8.12.2");
                RedisServers old = RedisServers.standalone("redis:4.0")) {
            RedisCommands<String, String> redis = servers.commands(0);
            RedisCommands<String, String> oldRedis = old.commands(0);
            // The first round also starts what the libraries keep for the whole process.
            use(servers.config());
            failToStart(old.config());
            Waiting.sleep(2_000);
            int threads = Thread.getAllStackTraces().size();
            for (int i = 0; i < ROUNDS; i++) {
                use(servers.config());
                failToStart(old.config());
            }
            Waiting.until(
                    Duration.ofSeconds(10),
                    () -> Thread.getAllStackTraces().size() < threads + ROUNDS,
                    "the threads have ended");
            Waiting.until(
                    Duration.ofSeconds(10),
                    () -> clients(redis) == 1 && clients(oldRedis) == 1,
                    "the connections are closed");
        }
    }

    private static long clients(RedisCommands<String, String> redis) {
        return redis.clientList().lines().count();
    }

    private static void use(Map<String, String> config) {
        try (StoragePlugin storage =
                RedisServers.open(config, RedisServers.newClusterName(), Clock.systemUTC())) {
            Messages.takeOver(storage);
        }
    }

    private static void failToStart(Map<String, String> config) {
        assertThrows(IllegalStateException.class, () -> use(config));
    }

    @Test
    void scansHaveTheirOwnConnection() {
        try (RedisServers servers = RedisServers.standalone("redis:8.12.2");
                StoragePlugin storage =
                        RedisServers.open(
                                servers.config(),
                                RedisServers.newClusterName(),
                                Clock.systemUTC())) {
            long now = System.currentTimeMillis();
            Messages.takeOver(storage);
            storage.scanPending(WHEEL, new TimeRange(now, now + 1), entry -> {});
            storage.takeOver(WHEEL, 1);
            // The last command of each connection.
            String clients = servers.commands(0).clientList();
            assertTrue(clients.contains(" cmd=zrangebyscore"), clients);
            assertTrue(clients.contains(" cmd=evalsha"), clients);
        }
    }
}

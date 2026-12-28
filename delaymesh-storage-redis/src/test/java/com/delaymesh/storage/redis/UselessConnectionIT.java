// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.storage.redis;

import static com.delaymesh.storage.redis.Messages.command;
import static com.delaymesh.storage.redis.Messages.ref;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.delaymesh.spi.storage.StorageTimeoutException;
import com.delaymesh.spi.storage.StorageUnavailableException;
import com.delaymesh.spi.storage.TimeRange;
import com.delaymesh.spi.storage.TimeWheelMeta;
import io.lettuce.core.api.sync.RedisCommands;
import java.io.IOException;
import java.time.Clock;
import java.util.HashMap;
import java.util.Map;
import org.junit.jupiter.api.Test;

/** Connections that stay open, but have to be replaced. */
class UselessConnectionIT {
    @Test
    void standalone() throws IOException {
        try (RedisServers servers = RedisServers.standalone(RedisServers.LATEST);
                LossyProxy proxy = new LossyProxy(servers.port(0))) {
            replacesSilentConnections(servers, proxy);
        }
    }

    @Test
    void cluster() throws IOException {
        int port = RedisServers.freePort();
        try (LossyProxy proxy = new LossyProxy(port);
                RedisServers servers = RedisServers.clusterBehind(port, proxy.port())) {
            replacesSilentConnections(servers, proxy);
        }
    }

    private static void replacesSilentConnections(RedisServers servers, LossyProxy proxy) {
        try (RedisStoragePlugin storage = open(servers, proxy)) {
            scan(storage);
            proxy.freeze();
            assertThrows(StorageTimeoutException.class, () -> storage.create(command(ref(1)), 1));
            Await.untilItWorks(() -> storage.create(command(ref(2)), 1));

            // The other connection is still silent. Once could be a scan that is only slow.
            assertThrows(StorageUnavailableException.class, () -> scan(storage));
            assertThrows(StorageUnavailableException.class, () -> scan(storage));
            Await.untilItWorks(() -> scan(storage));
        }
    }

    @Test
    void replacesConnectionsToAReplica() throws IOException {
        try (RedisServers servers = RedisServers.standalone(RedisServers.LATEST);
                LossyProxy proxy = new LossyProxy(servers.port(0));
                RedisStoragePlugin storage = open(servers, proxy)) {
            RedisCommands<String, String> redis = servers.commands(0);
            int before = proxy.accepted();
            redis.replicaof("127.0.0.1", 1);
            assertThrows(
                    StorageUnavailableException.class, () -> storage.create(command(ref(1)), 1));
            Await.until("both are replaced", () -> proxy.accepted() >= before + 2);
            redis.replicaofNoOne();
            Await.untilItWorks(() -> storage.create(command(ref(1)), 1));
        }
    }

    private static RedisStoragePlugin open(RedisServers servers, LossyProxy proxy) {
        Map<String, String> config = new HashMap<>(servers.config());
        config.put("nodes", "127.0.0.1:" + proxy.port());
        RedisStoragePlugin storage =
                RedisServers.open(config, RedisServers.newClusterName(), Clock.systemUTC());
        storage.saveTimeWheel(new TimeWheelMeta("1", "a"), 2);
        storage.takeOver("1", 1);
        return storage;
    }

    private static void scan(RedisStoragePlugin storage) {
        storage.scanPending("1", new TimeRange(0, 1), entry -> {});
    }
}

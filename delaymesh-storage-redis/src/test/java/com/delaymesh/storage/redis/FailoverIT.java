// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.storage.redis;

import static com.delaymesh.storage.redis.Messages.command;
import static com.delaymesh.storage.redis.Messages.lease;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.delaymesh.spi.MessageRef;
import java.util.List;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;

/** After another server has become the master, the plugin uses that one. */
class FailoverIT {
    @Test
    void sentinel() {
        try (RedisServers servers = RedisServers.sentinel();
                RedisStoragePlugin storage = servers.openWithTimeWheels()) {
            assertTrue(servers.hasRole(0, "master"));
            servers.failOver();
            Await.until("the former master is a replica", () -> servers.hasRole(0, "slave"));
            createAndClaim(storage, MessageRef.of("1", 1));
            assertTrue(servers.hasRole(1, "master"));
        }
    }

    @Test
    void cluster() {
        try (RedisServers servers = RedisServers.cluster(1);
                RedisStoragePlugin storage = servers.openWithTimeWheels()) {
            List<Integer> masters =
                    IntStream.range(0, 6)
                            .filter(i -> servers.hasRole(i, "master"))
                            .boxed()
                            .toList();
            assertFalse(masters.isEmpty());
            servers.stopServer(masters.getFirst());
            // One of them was on this server.
            for (String twId : RedisServers.HASH_TAGS.keySet()) {
                createAndClaim(storage, MessageRef.of(twId, 1));
            }
        }
    }

    private static void createAndClaim(RedisStoragePlugin storage, MessageRef ref) {
        // An attempt whose result is unknown may have created it.
        Await.untilItWorks(() -> storage.create(command(ref), 1));
        Await.untilItWorks(() -> storage.claim(ref, lease("a"), 1).orElseThrow());
    }
}

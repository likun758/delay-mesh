// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.storageredis;

import static com.delaymesh.acceptance.storageredis.Messages.command;
import static com.delaymesh.acceptance.storageredis.Messages.ref;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.delaymesh.spi.storage.StorageException;
import com.delaymesh.spi.storage.StoragePlugin;
import io.lettuce.core.RedisException;
import io.lettuce.core.api.sync.RedisCommands;
import io.lettuce.core.cluster.SlotHash;
import java.time.Clock;
import java.time.Duration;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.Test;

/** Check 4: the plugin follows the master when another server becomes it. */
class SentinelTest {
    @Test
    void writesToTheNewMasterAfterAFailover() {
        String cluster = RedisServers.newClusterName();
        try (RedisServers servers = RedisServers.sentinel("redis:8.12.2");
                StoragePlugin storage =
                        RedisServers.open(servers.config(), cluster, Clock.systemUTC())) {
            Messages.takeOver(storage);
            storage.create(command(ref(1), System.currentTimeMillis()), 1);
            RedisCommands<String, String> replica = servers.commands(1);
            assertTrue(replica.info("replication").contains("role:slave"));
            servers.failOver();
            Waiting.until(
                    Duration.ofSeconds(20),
                    () -> answers(() -> replica.info("replication").contains("role:master")),
                    "failover");
            String prefix = Consistency.prefix(cluster) + "st:1-";
            int[] id = {2};
            Waiting.until(
                    Duration.ofSeconds(15),
                    () -> {
                        int current = id[0]++;
                        try {
                            storage.create(command(ref(current), System.currentTimeMillis()), 1);
                        } catch (StorageException e) {
                            return false;
                        }
                        // The former master still accepts writes until it is demoted.
                        return answers(() -> replica.exists(prefix + current) == 1);
                    },
                    "writes reach the new master");
            assertTrue(storage.findState(ref(1)).isPresent());
        }
    }

    @Test
    void writesToTheNewMasterOfACluster() {
        String cluster = RedisServers.newClusterName();
        try (RedisServers servers = RedisServers.clusterWithReplicas("redis:8.12.2");
                StoragePlugin storage =
                        RedisServers.open(servers.config(), cluster, Clock.systemUTC())) {
            Messages.takeOver(storage);
            storage.create(command(ref(1), System.currentTimeMillis()), 1);
            int slot = SlotHash.getSlot(Consistency.prefix(cluster));
            int former = servers.masterOf(slot);
            servers.stopServer(former);
            Waiting.until(
                    Duration.ofSeconds(20),
                    () -> answers(() -> servers.masterOf(slot) != former),
                    "failover");
            int[] id = {2};
            Waiting.until(
                    Duration.ofSeconds(15),
                    () -> {
                        try {
                            storage.create(command(ref(id[0]++), System.currentTimeMillis()), 1);
                            return true;
                        } catch (StorageException e) {
                            return false;
                        }
                    },
                    "writes reach the new master");
            assertTrue(storage.findState(ref(1)).isPresent());
        }
    }

    /** Redis closes connections when it changes its role. */
    private static boolean answers(BooleanSupplier question) {
        try {
            return question.getAsBoolean();
        } catch (RedisException e) {
            return false;
        }
    }
}

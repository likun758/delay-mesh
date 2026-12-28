// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.storage.redis;

import static com.delaymesh.storage.redis.Messages.command;
import static com.delaymesh.storage.redis.Messages.end;
import static com.delaymesh.storage.redis.Messages.lease;
import static com.delaymesh.storage.redis.Messages.ref;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.delaymesh.spi.MessageRef;
import com.delaymesh.spi.MessageStatus;
import com.delaymesh.spi.storage.CreateResult;
import com.delaymesh.spi.storage.MessageState;
import com.delaymesh.spi.storage.StorageTimeoutException;
import com.delaymesh.spi.storage.TimeWheelMeta;
import java.io.IOException;
import java.time.Clock;
import java.util.HashMap;
import java.util.Map;
import org.junit.jupiter.api.Test;

/** A command whose response is lost is reported as unknown, and never sent again. */
class LostResponseIT {
    private static final int MESSAGES = 20;

    @Test
    void standalone() throws IOException {
        try (RedisServers servers = RedisServers.standalone(RedisServers.LATEST);
                LossyProxy proxy = new LossyProxy(servers.port(0))) {
            executesOnce(servers.config(), proxy);
        }
    }

    @Test
    void cluster() throws IOException {
        int port = RedisServers.freePort();
        try (LossyProxy proxy = new LossyProxy(port);
                RedisServers servers = RedisServers.clusterBehind(port, proxy.port())) {
            executesOnce(servers.config(), proxy);
        }
    }

    private static void executesOnce(Map<String, String> settings, LossyProxy proxy) {
        Map<String, String> config = new HashMap<>(settings);
        config.put("nodes", "127.0.0.1:" + proxy.port());
        try (RedisStoragePlugin storage =
                RedisServers.open(config, RedisServers.newClusterName(), Clock.systemUTC())) {
            storage.saveTimeWheel(new TimeWheelMeta("1", "tw1"), 2);
            storage.takeOver("1", 1);
            for (int i = 1; i <= MESSAGES; i++) {
                MessageRef ref = ref(i);
                loseResponse(proxy, () -> storage.create(command(ref), 1));
                Await.untilItWorks(() -> assertEquals(0, find(storage, ref).attempt()));
                assertEquals(CreateResult.Type.ID_CONFLICT, storage.create(command(ref), 1).type());
                assertEquals(1, storage.stat("1").pending());

                storage.claim(ref, lease("a"), 1).orElseThrow();
                loseResponse(proxy, () -> storage.complete(end(ref, "a", MessageStatus.DELIVERED)));
                Await.untilItWorks(
                        () -> assertEquals(MessageStatus.DELIVERED, find(storage, ref).status()));
                assertFalse(storage.complete(end(ref, "a", MessageStatus.DELIVERED)));
                assertEquals(1, find(storage, ref).attempt());
                assertEquals(0, storage.stat("1").pending());
                assertEquals(0, storage.stat("1").inflight());
            }
        }
    }

    private static MessageState find(RedisStoragePlugin storage, MessageRef ref) {
        return storage.findState(ref).orElseThrow();
    }

    private static void loseResponse(LossyProxy proxy, Runnable operation) {
        proxy.loseNextResponse();
        assertThrows(StorageTimeoutException.class, operation::run);
    }
}

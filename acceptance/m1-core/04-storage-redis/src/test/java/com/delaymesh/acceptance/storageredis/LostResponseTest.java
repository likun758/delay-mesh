// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.storageredis;

import static com.delaymesh.acceptance.storageredis.Messages.WHEEL;
import static com.delaymesh.acceptance.storageredis.Messages.command;
import static com.delaymesh.acceptance.storageredis.Messages.lease;
import static com.delaymesh.acceptance.storageredis.Messages.ref;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.delaymesh.spi.MessageStatus;
import com.delaymesh.spi.storage.MessageState;
import com.delaymesh.spi.storage.StorageException;
import com.delaymesh.spi.storage.StoragePlugin;
import com.delaymesh.spi.storage.StorageTimeoutException;
import io.lettuce.core.api.sync.RedisCommands;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.junit.jupiter.api.Test;

/** Check 3: a command whose response is lost is never sent again. */
class LostResponseTest {
    private static final int CLIENTS = 4;
    private static final int ROUNDS = 50;

    private final String cluster = RedisServers.newClusterName();

    @Test
    void commandsAreNotRepeated() throws Exception {
        try (RedisServers servers = RedisServers.standalone("redis:8.12.2");
                StoragePlugin direct =
                        RedisServers.open(servers.config(), cluster, Clock.systemUTC());
                ExecutorService pool = Executors.newFixedThreadPool(CLIENTS)) {
            Messages.takeOver(direct);
            RedisCommands<String, String> redis = servers.commands(0);
            long before = scripts(redis);

            List<Future<?>> clients = new ArrayList<>();
            for (int client = 0; client < CLIENTS; client++) {
                int first = 1_000 * (client + 1);
                clients.add(
                        pool.submit(() -> {
                            try (CuttingProxy proxy = new CuttingProxy(servers.port())) {
                                loseResponses(proxy, servers, direct, first);
                            }
                            return null;
                        }));
            }
            for (Future<?> client : clients) {
                client.get();
            }

            // One script to create and one to claim each message, although both responses are lost
            // in one half of them.
            assertEquals(CLIENTS * ROUNDS * 2, scripts(redis) - before, "executed scripts");
            assertEquals(Map.of("delivering", CLIENTS * ROUNDS), Consistency.check(redis, cluster));
        }
    }

    /** Cluster uses other connections, and has more ways to send a command again. */
    @Test
    void commandsAreNotRepeatedInACluster() throws Exception {
        try (CuttingProxy proxy = new CuttingProxy();
                RedisServers servers = RedisServers.clusterBehind("redis:8.12.2", proxy.port())) {
            proxy.target = servers.port();
            try (StoragePlugin direct = openBehind(proxy, servers)) {
                Messages.takeOver(direct);
                RedisCommands<String, String> redis = servers.commands(0);
                long before = scripts(redis);
                loseResponses(proxy, servers, direct, 1_000);
                assertEquals(ROUNDS * 2, scripts(redis) - before, "executed scripts");
                assertEquals(Map.of("delivering", ROUNDS), Consistency.check(redis, cluster));
            }
        }
    }

    private StoragePlugin openBehind(CuttingProxy proxy, RedisServers servers) {
        Map<String, String> config = new HashMap<>(servers.config());
        config.put("nodes", "127.0.0.1:" + proxy.port());
        return RedisServers.open(config, cluster, Clock.systemUTC());
    }

    private void loseResponses(
            CuttingProxy proxy, RedisServers servers, StoragePlugin direct, int first) {
        try (StoragePlugin storage = openBehind(proxy, servers)) {
            for (int i = first; i < first + ROUNDS; i++) {
                int id = i;
                awaitConnection(storage);
                proxy.marker = ref(id).messageId();
                assertThrows(
                        StorageTimeoutException.class,
                        () -> storage.create(command(ref(id), System.currentTimeMillis()), 1));
                proxy.marker = "attempt-" + id;
                awaitConnection(storage);
                assertEquals(
                        MessageStatus.PENDING, direct.findState(ref(id)).orElseThrow().status());
                assertThrows(
                        StorageTimeoutException.class,
                        () -> storage.claim(ref(id), lease("attempt-" + id), 1));
                proxy.marker = null;
                MessageState state = direct.findState(ref(id)).orElseThrow();
                assertEquals("attempt-" + id, state.attemptId());
                assertEquals(1, state.attempt());
            }
            awaitConnection(storage);
        }
    }

    private static void awaitConnection(StoragePlugin storage) {
        Waiting.until(
                Duration.ofSeconds(10),
                () -> {
                    try {
                        return storage.currentEpoch(WHEEL) == 1;
                    } catch (StorageException e) {
                        return false;
                    }
                },
                "connected again");
    }

    private static long scripts(RedisCommands<String, String> redis) {
        Matcher matcher =
                Pattern.compile("cmdstat_(?:evalsha|eval|fcall):calls=(\\d+)")
                        .matcher(redis.info("commandstats"));
        long calls = 0;
        while (matcher.find()) {
            calls += Long.parseLong(matcher.group(1));
        }
        return calls;
    }
}

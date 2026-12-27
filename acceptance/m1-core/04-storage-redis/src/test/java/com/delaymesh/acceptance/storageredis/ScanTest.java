// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.storageredis;

import static com.delaymesh.acceptance.storageredis.Messages.HOUR;
import static com.delaymesh.acceptance.storageredis.Messages.WHEEL;
import static com.delaymesh.acceptance.storageredis.Messages.command;
import static com.delaymesh.acceptance.storageredis.Messages.ref;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.delaymesh.spi.MessageRef;
import com.delaymesh.spi.storage.ScheduleEntry;
import com.delaymesh.spi.storage.StoragePlugin;
import com.delaymesh.spi.storage.TimeRange;
import io.lettuce.core.api.sync.RedisCommands;
import java.io.IOException;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.LongStream;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/** Check 8, and how much is read from Redis. */
class ScanTest {
    private static RedisServers servers;
    private static RedisCommands<String, String> redis;
    private static StoragePlugin storage;

    @BeforeAll
    static void start() {
        servers = RedisServers.standalone("redis:8.12.2");
        redis = servers.commands(0);
        storage =
                RedisServers.open(
                        servers.config(), RedisServers.newClusterName(), Clock.systemUTC());
        Messages.takeOver(storage);
    }

    @AfterAll
    static void stop() {
        storage.close();
        servers.close();
    }

    /** One shard has about 2,000 messages with the same score, which is more than a page. */
    @Test
    void findsAllMessagesWhileOthersAreCancelled() {
        long hour = (System.currentTimeMillis() / HOUR + 1) * HOUR;
        long same = hour + 1_000;
        LongStream.rangeClosed(1, 32_000)
                .parallel()
                .forEach(i -> storage.create(command(ref(i), same), 1));
        // Before and after them, some of which will be cancelled.
        LongStream.rangeClosed(32_001, 72_000)
                .parallel()
                .forEach(i -> storage.create(command(ref(i), hour + i % 2_000), 1));

        List<ScheduleEntry> found = new ArrayList<>();
        storage.scanPending(
                WHEEL,
                new TimeRange(hour, hour + HOUR),
                entry -> {
                    // Members that disappear before the current position move the others forward.
                    if (found.size() % 10 == 0 && found.size() < 30_000) {
                        MessageRef other = ref(70_000 - found.size() / 10 * 10);
                        storage.cancel(other, 1);
                    }
                    found.add(entry);
                });
        Set<String> ids = new HashSet<>();
        for (ScheduleEntry entry : found) {
            assertTrue(ids.add(entry.messageId()), () -> entry + " was found twice");
        }
        for (long i = 1; i <= 72_000; i++) {
            boolean cancelled = i > 40_000 && i <= 70_000 && i % 10 == 0;
            String id = ref(i).messageId();
            assertTrue(cancelled || ids.contains(id), () -> id + " is missing");
        }
    }

    /** The network needs 10 ms, so that a round trip for each of the 16 shards is noticed. */
    @Test
    void readsAnHourInOneRoundTrip() throws IOException {
        long now = System.currentTimeMillis();
        try (CuttingProxy proxy = new CuttingProxy(servers.port())) {
            proxy.delay = 10;
            Map<String, String> config = new HashMap<>(servers.config());
            config.put("nodes", "127.0.0.1:" + proxy.port());
            try (StoragePlugin distant =
                    RedisServers.open(config, RedisServers.newClusterName(), Clock.systemUTC())) {
                Messages.takeOver(distant);
                long start = System.nanoTime();
                distant.scanPending(
                        WHEEL,
                        new TimeRange(now - 200 * HOUR, now - 100 * HOUR),
                        entry -> {
                            throw new AssertionError(entry);
                        });
                Duration time = Duration.ofNanos(System.nanoTime() - start);
                assertTrue(time.toMillis() < 8_000, () -> "100 hours took " + time);
            }
        }
    }

    /** Otherwise, queries with random IDs would read all metadata each time. */
    @Test
    void unknownTimeWheelsDoNotReadTheMetadataEachTime() {
        long before = calls("hgetall") + calls("hget") + calls("hmget");
        long end = System.nanoTime() + Duration.ofSeconds(3).toNanos();
        int queries = 0;
        while (System.nanoTime() < end) {
            queries++;
            assertTrue(storage.findState(MessageRef.of("999", queries)).isEmpty());
            assertEquals(0, storage.currentEpoch("998"));
        }
        long reads = calls("hgetall") + calls("hget") + calls("hmget") - before;
        assertTrue(queries > 100 && reads <= 5, "reads: " + reads + ", queries: " + queries);
    }

    private static long calls(String command) {
        Matcher matcher =
                Pattern.compile("cmdstat_" + command + ":calls=(\\d+)")
                        .matcher(redis.info("commandstats"));
        return matcher.find() ? Long.parseLong(matcher.group(1)) : 0;
    }

    /** Another node has added a time wheel. */
    @Test
    void findsATimeWheelOfAnotherNode() {
        String cluster = RedisServers.newClusterName();
        try (StoragePlugin first = open(cluster);
                StoragePlugin second = open(cluster)) {
            assertEquals(0, second.currentEpoch(WHEEL));
            Messages.takeOver(first);
            Waiting.until(
                    Duration.ofSeconds(3),
                    () -> second.currentEpoch(WHEEL) == 1,
                    "the new time wheel is found");
        }
    }

    private static StoragePlugin open(String cluster) {
        return RedisServers.open(servers.config(), cluster, Clock.systemUTC());
    }
}

// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.storage.redis;

import static com.delaymesh.storage.redis.Messages.DAY;
import static com.delaymesh.storage.redis.Messages.HOUR;
import static com.delaymesh.storage.redis.Messages.command;
import static com.delaymesh.storage.redis.Messages.end;
import static com.delaymesh.storage.redis.Messages.lease;
import static com.delaymesh.storage.redis.Messages.ref;
import static com.delaymesh.storage.redis.Messages.retry;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.delaymesh.spi.MessageRef;
import com.delaymesh.spi.MessageStatus;
import com.delaymesh.spi.storage.DeliveryLease;
import com.delaymesh.spi.storage.InflightEntry;
import com.delaymesh.spi.storage.StoragePlugin;
import com.delaymesh.spi.storage.TimeRange;
import com.delaymesh.spi.storage.TimeWheelMeta;
import com.delaymesh.testsupport.MutableClock;
import io.lettuce.core.api.sync.RedisCommands;
import java.time.Instant;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.LongStream;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** What the plugin stores, which the contract cannot see. */
class StoredDataIT {
    private static final long RETENTION = 8 * DAY;

    private static RedisServers servers;
    private static RedisCommands<String, String> redis;

    private final String cluster = RedisServers.newClusterName();
    private final RedisKeys keys = new RedisKeys(cluster);
    private final RedisKeys.Wheel wheel = keys.wheel("a");
    private final long now = System.currentTimeMillis();
    private final MutableClock clock = new MutableClock(Instant.ofEpochMilli(now));
    private RedisStoragePlugin storage;

    @BeforeAll
    static void start() {
        servers = RedisServers.standalone(RedisServers.LATEST);
        redis = servers.commands(0);
    }

    @AfterAll
    static void stop() {
        servers.close();
    }

    @BeforeEach
    void open() {
        storage = openPlugin();
        storage.saveTimeWheel(new TimeWheelMeta("1", "a"), 2);
        storage.takeOver("1", 1);
    }

    private RedisStoragePlugin openPlugin() {
        Map<String, String> config = new HashMap<>(servers.config());
        config.put("status-retention", Long.toString(RETENTION));
        return RedisServers.open(config, cluster, clock);
    }

    @AfterEach
    void close() {
        storage.close();
    }

    private void assertExpiry(long expected, String... names) {
        for (String key : names) {
            assertEquals(expected, redis.pexpiretime(key), key);
        }
    }

    private long latestExpiry() {
        return Long.parseLong(redis.hget(wheel.stat(), "latest_state_expiry"));
    }

    /** A message with a key is known until an hour after the record of its key has expired. */
    @Test
    void everyChangeUpdatesTheExpiry() {
        MessageRef ref = ref(1);
        String content = wheel.content("1-1");
        String state = wheel.state("1-1");
        String attempts = wheel.attempts("1-1");
        long due = now - DAY;
        storage.create(command(ref, due, "hash"), 1);
        assertExpiry(due + 7 * DAY, content);
        assertExpiry(due + RETENTION + HOUR, state);
        assertExpiry(RedisKeys.startOfHour(due) + HOUR + 7 * DAY, wheel.bucket("1-1", due));
        assertEquals(due + RETENTION + HOUR, latestExpiry());

        long next = now + 10 * DAY;
        storage.claim(ref, lease("a"), 1).orElseThrow();
        storage.complete(retry(ref, "a", next));
        assertExpiry(next + 7 * DAY, content, state, attempts);
        assertExpiry(RedisKeys.startOfHour(next) + HOUR + 7 * DAY, wheel.bucket("1-1", next));

        storage.claim(ref, lease("b"), 1).orElseThrow();
        storage.complete(end(ref, "b", MessageStatus.FAILED));
        assertExpiry(now + RETENTION, content, state, attempts, wheel.failed(due));
        assertEquals((double) due, redis.zscore(wheel.failed(due), "1-1"));

        storage.redeliver(ref, 1);
        assertNull(redis.zscore(wheel.failed(due), "1-1"));
        assertExpiry(now + 7 * DAY, content);
        assertExpiry(now + 7 * DAY + HOUR, state, attempts);

        storage.cancel(ref, 1);
        assertExpiry(now + RETENTION, state, attempts);
        assertEquals(0, redis.exists(content));
        assertEquals(next + 7 * DAY, latestExpiry());
    }

    @Test
    void keepsTheLastTwentyDeliveries() {
        storage.create(command(ref(1)), 1);
        for (int i = 1; i <= 21; i++) {
            storage.claim(ref(1), lease("a" + i), 1).orElseThrow();
            storage.complete(retry(ref(1), "a" + i, now));
        }
        storage.claim(ref(1), new DeliveryLease("last", now), 1).orElseThrow();
        assertTrue(storage.recover(ref(1), "last", 1));
        List<String> entries = redis.lrange(wheel.attempts("1-1"), 0, -1);
        assertEquals(20, entries.size());
        assertEquals(
                "{\"attempt\":22,\"finished_at\":" + now + ",\"result\":\"interrupted\"}",
                entries.getFirst());
        assertEquals(
                "{\"attempt\":21,\"started_at\":1,\"finished_at\":2,\"result\":\"retry\","
                        + "\"error_code\":\"HTTP_503\",\"error_summary\":\"busy\"}",
                entries.get(1));
    }

    @Test
    void aMessageThatHasExpiredLeavesItsBucket() {
        storage.create(command(ref(1)), 1);
        storage.create(command(ref(2), now - 7 * DAY + HOUR, null), 1);
        redis.del(wheel.content("1-1"));
        assertTrue(storage.claim(ref(1), lease("a"), 1).isEmpty());
        // Without the state, the bucket follows from the time at which it expires.
        redis.del(wheel.state("1-2"), wheel.content("1-2"));
        clock.set(Instant.ofEpochMilli(now + HOUR));
        assertTrue(storage.claim(ref(2), lease("a"), 1).isEmpty());
        assertEquals(0, storage.stat("1").pending());
        assertEquals(
                List.of(),
                redis.keys(wheel.prefix() + "bkt:*").stream().toList(),
                "the buckets are empty");
    }

    @Test
    void removesDeliveriesOfExpiredMessages() {
        for (int i = 0; i < 1_000; i++) {
            redis.zadd(wheel.inflight(), (double) now - DAY + i / 300, "1-" + (100 + i));
        }
        for (int i = 1; i <= 3; i++) {
            storage.create(command(ref(i)), 1);
            storage.claim(ref(i), new DeliveryLease("a", now - 10 + i), 1).orElseThrow();
        }
        assertEquals(
                List.of(ref(1), ref(2)),
                storage.findInterrupted("1", now, 0, 2).stream().map(InflightEntry::ref).toList());
        assertEquals(3, storage.stat("1").inflight());
    }

    /** Lua would write the number as 9.007199254741e+15. */
    @Test
    void aClosedTimeWheelStaysClosed() {
        storage.takeOver("1", StoragePlugin.CLOSED_EPOCH);
        assertEquals("9007199254740991", redis.get(wheel.epoch()));
        assertEquals(StoragePlugin.CLOSED_EPOCH, storage.currentEpoch("1"));
    }

    @Test
    void usesTheHashTagOfTheFirstNode() {
        try (RedisStoragePlugin other = openPlugin()) {
            other.saveTimeWheel(new TimeWheelMeta("1", "other"), 1);
            other.create(command(ref(1)), 1);
        }
        assertTrue(storage.findState(ref(1)).isPresent());
        assertEquals(Map.of("1", "a", "next_tw_id", "2"), redis.hgetall(keys.meta()));
    }

    @Test
    void findsAllMessagesWhileOthersAreCancelled() {
        long hour = RedisKeys.startOfHour(now) + HOUR;
        // More than two pages per shard.
        LongStream.rangeClosed(1, 40_000)
                .parallel()
                .forEach(i ->
                        storage.create(
                                command(ref(i), hour + (i <= 20_000 ? i % 500 : 500), null), 1));
        Set<String> found = new HashSet<>();
        storage.scanPending(
                "1",
                new TimeRange(hour, hour + HOUR),
                entry -> {
                    assertTrue(found.add(entry.messageId()), () -> entry + " was found twice");
                    if (found.size() <= 1_000) {
                        storage.cancel(ref(found.size()), 1);
                    }
                });
        for (long i = 1_001; i <= 40_000; i++) {
            assertTrue(found.contains(ref(i).messageId()), ref(i) + " is missing");
        }
        assertEquals(39_000, storage.recount("1", 1));
    }
}

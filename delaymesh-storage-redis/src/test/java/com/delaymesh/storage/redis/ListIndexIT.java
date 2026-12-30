// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.storage.redis;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.delaymesh.spi.MessageRef;
import com.delaymesh.spi.storage.CreateCommand;
import com.delaymesh.spi.storage.MessageQueries;
import com.delaymesh.spi.storage.MessageQueries.IndexEntry;
import com.delaymesh.spi.storage.MessageQueries.MessagePage;
import com.delaymesh.spi.storage.MessageQueries.MessageQuery;
import com.delaymesh.spi.storage.MessageQueries.Position;
import com.delaymesh.spi.storage.StorageUnavailableException;
import com.delaymesh.spi.storage.TimeWheelMeta;
import io.lettuce.core.api.sync.RedisCommands;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.stream.LongStream;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** How the index of the list is stored. */
class ListIndexIT {
    private static final long HOUR = RedisKeys.HOUR;
    private static final long BASE = RedisKeys.startOfHour(System.currentTimeMillis()) + 2 * HOUR;
    private static final int SHARD = 3;

    private static RedisServers servers;
    private static RedisCommands<String, String> redis;

    private final String cluster = RedisServers.newClusterName();
    private final RedisKeys.IndexShard shard = new RedisKeys(cluster).indexShards(BASE).get(SHARD);
    private RedisStoragePlugin plugin;
    private MessageQueries queries;

    @BeforeAll
    static void start() {
        servers = RedisServers.standalone(RedisServers.OLDEST);
        redis = servers.commands(0);
    }

    @AfterAll
    static void stop() {
        servers.close();
    }

    @BeforeEach
    void open() {
        plugin = open(Map.of());
        plugin.saveTimeWheel(new TimeWheelMeta("1", "tag"), 2);
        plugin.takeOver("1", 1);
        queries = plugin.queries().orElseThrow();
    }

    private RedisStoragePlugin open(Map<String, String> settings) {
        Map<String, String> config = new HashMap<>(servers.config());
        config.putAll(settings);
        return RedisServers.open(config, cluster, Clock.systemUTC());
    }

    @AfterEach
    void close() {
        plugin.close();
    }

    /** Entries that all belong to {@link #shard}, one per millisecond. */
    private static List<IndexEntry> entries(int first, int count) {
        return LongStream.iterate(1, i -> i + 1)
                .mapToObj(i -> MessageRef.of("1", i).messageId())
                .filter(id -> RedisKeys.shardOf(id) == SHARD)
                .skip(first)
                .limit(count)
                .map(id -> new IndexEntry(id, BASE + Long.parseLong(id.substring(2))))
                .toList();
    }

    private long size(int part) {
        return redis.zcard(shard.part(part));
    }

    @Test
    void aFullPartIsFollowedByAnotherOne() {
        List<IndexEntry> entries = entries(0, 20_500);
        queries.index(entries);
        assertEquals(List.of(10_000L, 10_000L, 500L, 0L), sizes());

        // Copies must not get into the last part, no matter which one has the message.
        queries.index(entries);
        assertEquals(List.of(10_000L, 10_000L, 500L, 0L), sizes());
        MessageQuery query = new MessageQuery(BASE, BASE + HOUR, null, null, null, null, 9, 30_000);
        assertEquals(new MessagePage(List.of(), null), queries.list(query));
    }

    private List<Long> sizes() {
        return List.of(size(0), size(1), size(2), size(3));
    }

    /** The other node still knows only one part, or none. */
    @Test
    void severalNodesWriteNoCopies() throws Exception {
        List<IndexEntry> entries = entries(0, 12_000);
        queries.index(entries.subList(0, 500));
        try (RedisStoragePlugin other = open(Map.of());
                ExecutorService threads = Executors.newFixedThreadPool(4)) {
            List<Callable<Void>> writers = new ArrayList<>();
            for (int i = 0; i < 4; i++) {
                MessageQueries target = i % 2 == 0 ? queries : other.queries().orElseThrow();
                writers.add(() -> {
                    for (int begin = 0; begin < entries.size(); begin += 300) {
                        target.index(entries.subList(begin, begin + 300));
                    }
                    return null;
                });
            }
            for (Future<Void> writer : threads.invokeAll(writers)) {
                writer.get();
            }
        }
        assertEquals(12_000, size(0) + size(1));
        assertTrue(size(0) < 10_500, "the first part has " + size(0));
    }

    /** A failover can lose the last writes, while the node still remembers the parts. */
    @Test
    void lostPartsLeaveNoGap() {
        List<IndexEntry> entries = entries(0, 20_520);
        queries.index(entries.subList(0, 20_500));
        redis.del(shard.part(1), shard.part(2));
        queries.index(entries.subList(20_500, 20_510));
        assertEquals(List.of(10_000L, 10L, 0L, 0L), sizes());

        redis.del(shard.part(0), shard.part(1));
        queries.index(entries.subList(20_510, 20_520));
        assertEquals(List.of(10L, 0L, 0L, 0L), sizes());
    }

    @Test
    void theIndexExpiresOneDayAfterTheStates() {
        queries.index(entries(0, 1));
        assertExpiresIn(Duration.ofDays(8));
        redis.del(shard.part(0));
        try (RedisStoragePlugin longer =
                open(Map.of("status-retention", "" + Duration.ofDays(30).toMillis()))) {
            longer.queries().orElseThrow().index(entries(0, 1));
        }
        assertExpiresIn(Duration.ofDays(31));
    }

    private void assertExpiresIn(Duration afterHour) {
        long expected = BASE + HOUR + afterHour.toMillis() - System.currentTimeMillis();
        long actual = redis.pttl(shard.part(0));
        assertTrue(Math.abs(actual - expected) < 60_000, actual + " instead of " + expected);
    }

    /** Redis forgets the scripts when it restarts. */
    @Test
    void scriptsAreLoadedAgain() {
        redis.scriptFlush();
        queries.index(entries(0, 1));
        assertEquals(1, size(0));
        redis.scriptFlush();
        assertEquals(new MessagePage(List.of(), null), queries.list(everything(null)));
    }

    private static MessageQuery everything(Position before) {
        return new MessageQuery(BASE, BASE + HOUR, null, null, null, before, 10, 100);
    }

    /** The position is found without reading the entries before it. */
    @Test
    void manyEntriesWithTheSameTimeAreSkippedAtOnce() {
        List<String> ids = entries(0, 9_000).stream().map(IndexEntry::messageId).toList();
        queries.index(ids.stream().map(id -> new IndexEntry(id, BASE)).toList());
        List<String> sorted = ids.stream().sorted().toList();
        for (String id : sorted.subList(0, 2)) {
            create(MessageRef.parse(id));
        }
        MessagePage page = queries.list(everything(new Position(BASE, sorted.get(50))));
        assertEquals(
                List.of(sorted.get(1), sorted.get(0)),
                page.items().stream().map(state -> state.ref().messageId()).toList());
    }

    private void create(MessageRef ref) {
        plugin.create(
                new CreateCommand(
                        ref, "http", "{}", "d", new byte[0], null, BASE, BASE, null, null),
                1);
    }

    /** Such a key can only be the result of a mistake outside of DelayMesh. */
    @Test
    void aFailureNamesOnlyTheCode() {
        redis.set(shard.part(0), "a string");
        StorageUnavailableException failure =
                assertThrows(
                        StorageUnavailableException.class, () -> queries.list(everything(null)));
        assertTrue(failure.getMessage().startsWith("page: Redis has replied"));
        String key = shard.part(0);
        assertTrue(!failure.getMessage().contains(key), failure.getMessage());
        assertThrows(RuntimeException.class, () -> queries.index(entries(0, 1)));
    }
}

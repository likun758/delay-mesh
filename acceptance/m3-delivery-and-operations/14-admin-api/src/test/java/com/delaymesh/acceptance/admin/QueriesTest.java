// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.admin;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.delaymesh.spi.MessageRef;
import com.delaymesh.spi.MessageStatus;
import com.delaymesh.spi.PluginContext;
import com.delaymesh.spi.storage.CreateCommand;
import com.delaymesh.spi.storage.DeliveryLease;
import com.delaymesh.spi.storage.DeliveryOutcome;
import com.delaymesh.spi.storage.MessageQueries;
import com.delaymesh.spi.storage.MessageQueries.AttemptRecord;
import com.delaymesh.spi.storage.MessageQueries.IndexEntry;
import com.delaymesh.spi.storage.MessageQueries.MessagePage;
import com.delaymesh.spi.storage.MessageQueries.MessageQuery;
import com.delaymesh.spi.storage.MessageQueries.Position;
import com.delaymesh.spi.storage.MessageState;
import com.delaymesh.spi.storage.StoragePlugin;
import com.delaymesh.spi.storage.TimeWheelMeta;
import com.delaymesh.testsupport.InMemoryStoragePlugin;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.ServiceLoader;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.LongStream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/** Check 12 of the spec: both implementations of the queries behave in the same way. */
class QueriesTest {
    private static final long HOUR = 3_600_000;

    /** The start of an hour that is in the future. */
    private static final long BASE = (System.currentTimeMillis() / HOUR + 2) * HOUR;

    private String cluster;
    private final List<StoragePlugin> opened = new ArrayList<>();
    private StoragePlugin storage;
    private MessageQueries queries;

    private record Context(String clusterName, Map<String, String> config, Clock clock)
            implements PluginContext {}

    private void open(String type) {
        cluster = Node.cluster();
        storage = plugin(type);
        for (int wheel = 1; wheel <= 3; wheel++) {
            storage.saveTimeWheel(new TimeWheelMeta("" + wheel, "tw" + wheel + "-0"), wheel + 1);
            storage.takeOver("" + wheel, 1);
        }
        queries = storage.queries().orElseThrow();
    }

    private StoragePlugin plugin(String type) {
        StoragePlugin plugin =
                type.equals("memory")
                        ? new InMemoryStoragePlugin()
                        : ServiceLoader.load(StoragePlugin.class).stream()
                                .map(ServiceLoader.Provider::get)
                                .filter(candidate -> candidate.type().equals("redis"))
                                .findFirst()
                                .orElseThrow();
        Map<String, String> config =
                type.equals("memory")
                        ? Map.of()
                        : Map.of(
                                "mode", "standalone", "nodes", "127.0.0.1:" + Services.redisPort());
        plugin.init(new Context(cluster, config, Clock.systemUTC()));
        opened.add(plugin);
        return plugin;
    }

    /** The queries of another node with the same storage. */
    private MessageQueries another(String type) {
        return plugin(type).queries().orElseThrow();
    }

    @AfterEach
    void close() {
        opened.forEach(StoragePlugin::close);
    }

    private MessageRef create(int wheel, long number, long deliverAt, String sink, String tag) {
        MessageRef ref = MessageRef.of("" + wheel, number);
        storage.create(
                new CreateCommand(
                        ref,
                        sink,
                        "{}",
                        "d",
                        new byte[] {1},
                        tag,
                        System.currentTimeMillis(),
                        deliverAt,
                        null,
                        null),
                1);
        return ref;
    }

    private void fail(MessageRef ref, String attempt) {
        long now = System.currentTimeMillis();
        storage.claim(ref, new DeliveryLease(attempt, now + 60_000), 1).orElseThrow();
        assertTrue(
                storage.complete(
                        new DeliveryOutcome(
                                ref,
                                attempt,
                                MessageStatus.FAILED,
                                now - 5,
                                now,
                                null,
                                "HTTP_400",
                                "refused")));
    }

    private static MessageQuery query(
            long from, long to, MessageStatus status, String sink, String tag) {
        return new MessageQuery(from, to, status, sink, tag, null, 10, 5_000);
    }

    private static MessageQuery after(MessageQuery q, Position position) {
        return new MessageQuery(
                q.from(),
                q.to(),
                q.status(),
                q.sinkType(),
                q.businessTag(),
                position,
                q.limit(),
                q.maxScanned());
    }

    private List<String> all(MessageQuery query) {
        List<String> ids = new ArrayList<>();
        MessagePage page = queries.list(query);
        while (true) {
            assertTrue(page.items().size() <= query.limit());
            page.items().forEach(state -> ids.add(state.ref().messageId()));
            if (page.next() == null) {
                return ids;
            }
            page = queries.list(after(query, page.next()));
        }
    }

    private static IndexEntry entry(MessageRef ref, long deliverAt) {
        return new IndexEntry(ref.messageId(), deliverAt);
    }

    @ParameterizedTest
    @ValueSource(strings = {"memory", "redis"})
    void pagesAreCompleteInOrderAndWithoutDuplicates(String type) {
        open(type);
        List<IndexEntry> entries = new ArrayList<>();
        for (int i = 1; i <= 300; i++) {
            // One hundred are due at the same time, the others in several hours.
            long deliverAt = i <= 100 ? BASE + 5 : BASE + i * 60_000L;
            entries.add(entry(create(1 + i % 3, i * 7L, deliverAt, "http", null), deliverAt));
        }
        List<IndexEntry> shuffled = new ArrayList<>(entries);
        shuffled.addAll(entries.subList(50, 200));
        Collections.shuffle(shuffled, new Random(3));
        queries.index(shuffled);
        queries.index(entries.subList(0, 60));
        queries.index(List.of());

        List<String> expected =
                entries.stream()
                        .sorted(
                                Comparator.comparingLong(IndexEntry::deliverAt)
                                        .thenComparing(IndexEntry::messageId)
                                        .reversed())
                        .map(IndexEntry::messageId)
                        .toList();
        assertEquals(expected, all(query(BASE, BASE + 24 * HOUR, null, null, null)));

        // The start belongs to the range, and the end does not.
        long first = BASE + 101 * 60_000L;
        assertEquals(
                List.of(MessageRef.of("" + (1 + 101 % 3), 707).messageId()),
                all(query(first, first + 60_000, null, null, null)));
        assertEquals(List.of(), all(query(BASE - HOUR, BASE + 5, null, null, null)));
    }

    @ParameterizedTest
    @ValueSource(strings = {"memory", "redis"})
    void filtersApplyToTheCurrentState(String type) {
        open(type);
        List<IndexEntry> entries = new ArrayList<>();
        for (int i = 1; i <= 40; i++) {
            String sink = i % 2 == 0 ? "http" : "kafka";
            String tag = i % 5 == 0 ? "five" : null;
            entries.add(entry(create(1, i, BASE + i, sink, tag), BASE + i));
        }
        queries.index(entries);
        assertEquals(20, all(query(BASE, BASE + HOUR, null, "http", null)).size());
        assertEquals(8, all(query(BASE, BASE + HOUR, null, null, "five")).size());
        assertEquals(4, all(query(BASE, BASE + HOUR, null, "http", "five")).size());
        assertEquals(0, all(query(BASE, BASE + HOUR, null, null, "fiv")).size());

        storage.cancel(MessageRef.of("1", 10), 1);
        assertEquals(
                List.of("1-10"),
                all(query(BASE, BASE + HOUR, MessageStatus.CANCELLED, null, null)));
        assertEquals(39, all(query(BASE, BASE + HOUR, MessageStatus.PENDING, null, null)).size());
    }

    /** Entries that are written again have the time of the next attempt. */
    @ParameterizedTest
    @ValueSource(strings = {"memory", "redis"})
    void aMessageIsOnlyListedAtItsOriginalTime(String type) {
        open(type);
        MessageRef ref = create(1, 1, BASE + 5, "http", null);
        queries.index(List.of(entry(ref, BASE + 5), entry(ref, BASE + 9), entry(ref, BASE + HOUR)));
        assertEquals(List.of("1-1"), all(query(BASE, BASE + 2 * HOUR, null, null, null)));
        assertEquals(List.of(), all(query(BASE + 6, BASE + 2 * HOUR, null, null, null)));
    }

    @ParameterizedTest
    @ValueSource(strings = {"memory", "redis"})
    void onlySomeCandidatesAreExamined(String type) {
        open(type);
        create(1, 1, BASE + 1, "http", null);
        // These have never been created, as if they had expired. They count, too.
        List<IndexEntry> entries =
                LongStream.rangeClosed(1, 100)
                        .mapToObj(i -> entry(MessageRef.of("1", i), BASE + i))
                        .toList();
        queries.index(entries);
        queries.index(entries);
        MessageQuery query = new MessageQuery(BASE, BASE + HOUR, null, null, null, null, 10, 30);
        List<MessageState> found = new ArrayList<>();
        int requests = 0;
        Position position = null;
        do {
            MessagePage page = queries.list(after(query, position));
            found.addAll(page.items());
            position = page.next();
            requests++;
            if (requests == 1) {
                assertEquals(new Position(BASE + 71, "1-71"), position);
            }
        } while (position != null && requests < 10);
        assertEquals(4, requests);
        assertEquals(1, found.size());
    }

    @ParameterizedTest
    @ValueSource(strings = {"memory", "redis"})
    void failedMessagesNeedNoIndex(String type) {
        open(type);
        for (int i = 1; i <= 45; i++) {
            fail(create(1 + i % 3, i, BASE + i / 2, "http", i % 9 == 0 ? "nine" : null), "a" + i);
        }
        create(1, 99, BASE, "http", null);
        MessageQuery failed = query(BASE, BASE + HOUR, MessageStatus.FAILED, null, null);
        List<String> found = all(failed);
        assertEquals(45, found.size());
        assertEquals(45, found.stream().distinct().count());
        assertEquals(5, all(query(BASE, BASE + HOUR, MessageStatus.FAILED, null, "nine")).size());
        assertEquals(0, all(query(BASE, BASE + HOUR, null, null, null)).size());

        MessageRef ref = MessageRef.parse(found.get(0));
        storage.redeliver(ref, 1);
        assertEquals(found.subList(1, 45), all(failed));

        storage.deleteTimeWheel("2");
        List<String> left = found.stream().filter(id -> !id.startsWith("2-")).toList();
        assertEquals(left.stream().filter(id -> !id.equals(ref.messageId())).toList(), all(failed));
    }

    @ParameterizedTest
    @ValueSource(strings = {"memory", "redis"})
    void theLatestAttemptsAreReturned(String type) {
        open(type);
        MessageRef ref = create(1, 1, BASE, "http", null);
        assertEquals(List.of(), queries.attempts(ref));
        assertEquals(List.of(), queries.attempts(MessageRef.of("1", 2)));
        assertEquals(List.of(), queries.attempts(MessageRef.of("9", 2)));
        for (int i = 1; i <= 24; i++) {
            fail(ref, "a" + i);
            storage.redeliver(ref, 1);
        }
        // A new Leader finds a delivery that was interrupted.
        storage.claim(ref, new DeliveryLease("lost", BASE), 1).orElseThrow();
        storage.takeOver("1", 2);
        assertTrue(storage.recover(ref, "lost", 2));

        List<AttemptRecord> attempts = queries.attempts(ref);
        assertEquals(
                LongStream.iterate(25, i -> i - 1).limit(20).boxed().toList(),
                attempts.stream().map(attempt -> (long) attempt.attempt()).toList());
        AttemptRecord interrupted = attempts.get(0);
        assertEquals("interrupted", interrupted.result());
        assertNull(interrupted.startedAt());
        assertNull(interrupted.errorCode());
        AttemptRecord failed = attempts.get(1);
        assertEquals("failed", failed.result());
        assertNotNull(failed.startedAt());
        assertEquals(5, failed.finishedAt() - failed.startedAt());
        assertEquals("HTTP_400", failed.errorCode());
        assertEquals("refused", failed.errorSummary());
    }

    /** One query reads the index in several steps, between which it grows. */
    @ParameterizedTest
    @ValueSource(strings = {"memory", "redis"})
    void newEntriesDoNotDisturbAQuery(String type) throws InterruptedException {
        open(type);
        List<IndexEntry> entries = new ArrayList<>();
        for (int i = 1; i <= 8_000; i++) {
            long deliverAt = BASE + i * 400L;
            entries.add(entry(create(1, i, deliverAt, "http", null), deliverAt));
        }
        queries.index(entries);
        AtomicBoolean ended = new AtomicBoolean();
        Thread writer =
                Thread.startVirtualThread(() -> {
                    Random random = new Random(5);
                    for (long i = 1; !ended.get(); i++) {
                        List<IndexEntry> more = new ArrayList<>();
                        for (int k = 0; k < 20; k++) {
                            long time = BASE + random.nextInt(3_200_000);
                            more.add(entry(MessageRef.of("1", 100_000 + i * 20 + k), time));
                        }
                        queries.index(more);
                    }
                });
        try {
            MessageQuery query =
                    new MessageQuery(BASE, BASE + HOUR, null, null, null, null, 10_000, 1_000_000);
            for (int i = 0; i < 5; i++) {
                List<String> found = all(query);
                assertEquals(8_000, found.size());
                assertEquals(8_000, found.stream().distinct().count());
            }
        } finally {
            ended.set(true);
            writer.join();
        }
    }

    /** One part of the index of an hour contains about 10,000 entries. */
    @ParameterizedTest
    @ValueSource(strings = {"redis"})
    void anIndexHasSeveralParts(String type) throws InterruptedException {
        open(type);
        List<IndexEntry> entries =
                LongStream.rangeClosed(1, 340_000)
                        .mapToObj(i -> entry(MessageRef.of("1", i), BASE + i))
                        .toList();
        // With 16 shards, these are three parts of each. This node still knows only one part when
        // it writes again.
        MessageQueries early = another(type);
        write(early, entries.subList(0, 500));
        MessageQueries other = another(type);
        AtomicReference<RuntimeException> failure = new AtomicReference<>();
        Thread thread =
                Thread.startVirtualThread(() -> {
                    try {
                        write(other, entries);
                    } catch (RuntimeException e) {
                        failure.set(e);
                    }
                });
        write(queries, entries);
        thread.join();
        assertNull(failure.get());
        assertEquals(340_000, size());
        String largest = eval("n = math.max(n, redis.call('ZCARD', key))", "0");
        assertTrue(Long.parseLong(largest) < 11_000, "a part has " + largest + " entries");
        // As the Leader does it every hour. Copies in later parts would fill Redis.
        write(queries, entries.subList(0, 50_000));
        write(early, entries.subList(320_000, 340_000));
        assertEquals(340_000, size());
        create(1, 1, BASE + 1, "http", null);
        create(1, 340_000, BASE + 340_000, "http", null);
        MessageQuery query = new MessageQuery(BASE, BASE + HOUR, null, null, null, null, 10, 5_000);
        assertEquals(List.of("1-340000", "1-1"), all(query));
    }

    private static void write(MessageQueries target, List<IndexEntry> entries) {
        for (int i = 0; i < entries.size(); i += 500) {
            target.index(entries.subList(i, i + 500));
        }
    }

    /** Counts the entries of the hour that begins with {@link #BASE} in all parts. */
    private long size() {
        return Long.parseLong(eval("n = n + redis.call('ZCARD', key)", "0"));
    }

    /** Runs a statement for each part of that hour that exists. */
    private String eval(String statement, String initial) {
        String hour =
                DateTimeFormatter.ofPattern("yyyyMMddHH")
                        .withZone(ZoneOffset.UTC)
                        .format(Instant.ofEpochMilli(BASE));
        String script =
                "local n = %s; for shard = 0, 15 do for part = 0, 99 do "
                        + "local key = 'delaymesh:%s:adm:{%s:' .. shard .. '}:' .. part; "
                        + "if redis.call('EXISTS', key) == 1 then %s end end end return n";
        return Services.redis("EVAL", script.formatted(initial, cluster, hour, statement), "0")
                .strip();
    }

    @ParameterizedTest
    @ValueSource(strings = {"redis"})
    void theIndexExpires(String type) {
        open(type);
        queries.index(List.of(entry(MessageRef.of("1", 1), BASE + 1)));
        // Without a setting, the state of a message is kept for 7 days.
        long expected = BASE + HOUR + 8 * 24 * HOUR - System.currentTimeMillis();
        long actual = Long.parseLong(eval("n = redis.call('PTTL', key)", "0"));
        assertTrue(Math.abs(actual - expected) < 60_000, actual + " instead of " + expected);
    }

    /** Skipping them one by one would take longer than a query may. */
    @ParameterizedTest
    @ValueSource(strings = {"redis"})
    void aPositionAmongManyEqualTimesIsFoundQuickly(String type) {
        open(type);
        int count = 500_000;
        List<IndexEntry> entries =
                LongStream.range(count, 2L * count)
                        .mapToObj(i -> entry(MessageRef.of("1", i), BASE))
                        .toList();
        for (int i = 0; i < count; i += 2_000) {
            queries.index(entries.subList(i, i + 2_000));
        }
        create(1, count + 5, BASE, "http", null);
        Position before = new Position(BASE, "1-" + (count + 50));
        MessagePage page = queries.list(equalTimes(before));
        assertEquals(1, page.items().size());
        assertNull(page.next());
        // Both examine a few messages, but one of them has almost all others before it.
        // The fastest of several, so that a short pause of the computer does not matter.
        long first = Long.MAX_VALUE;
        long last = Long.MAX_VALUE;
        for (int i = 0; i < 10; i++) {
            long start = System.nanoTime();
            queries.list(equalTimes(null));
            long middle = System.nanoTime();
            queries.list(equalTimes(before));
            first = Math.min(first, middle - start);
            last = Math.min(last, System.nanoTime() - middle);
        }
        String times = last / 1_000_000 + " ms instead of " + first / 1_000_000 + " ms";
        assertTrue(last < 5 * first + 50_000_000, times);
    }

    private static MessageQuery equalTimes(Position before) {
        return new MessageQuery(BASE, BASE + HOUR, null, null, null, before, 10, 60);
    }
}

// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.testsupport;

import static org.junit.jupiter.api.Assertions.assertEquals;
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
import com.delaymesh.spi.storage.RedeliverResult;
import com.delaymesh.spi.storage.StoragePlugin;
import com.delaymesh.spi.storage.TimeWheelMeta;
import java.time.Clock;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.UUID;
import java.util.stream.IntStream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * The behavior that every implementation of {@link MessageQueries} must have. A plugin that has one
 * tests itself by extending this class.
 *
 * <p>Each test uses its own cluster name, like those of {@link StoragePluginContract}.
 */
public abstract class MessageQueriesContract {
    private static final long HOUR = 3_600_000;

    /** The start of an hour in the future. */
    private static final long BASE = (System.currentTimeMillis() / HOUR + 2) * HOUR;

    private static final List<String> WHEELS = List.of("1", "2", "3");

    private StoragePlugin storage;
    private MessageQueries queries;

    /**
     * Creates a plugin that has not been initialized. Called once per test, which also closes it.
     */
    protected abstract StoragePlugin createPlugin();

    /** Returns the settings that the plugin needs, such as the address of Redis. */
    protected Map<String, String> config() {
        return Map.of();
    }

    /** Opens a storage with three time wheels, whose Leaders have epoch 1. */
    @BeforeEach
    void openStorage() {
        storage = createPlugin();
        storage.init(new Context("queries-" + UUID.randomUUID(), config(), Clock.systemUTC()));
        for (String twId : WHEELS) {
            storage.saveTimeWheel(new TimeWheelMeta(twId, "tw" + twId + "-0"), 4);
            storage.takeOver(twId, 1);
        }
        queries = storage.queries().orElseThrow();
    }

    @AfterEach
    void closeStorage() {
        if (storage != null) {
            storage.close();
        }
    }

    private record Context(String clusterName, Map<String, String> config, Clock clock)
            implements PluginContext {

        /** Leaves out the settings, which may contain a password. */
        @Override
        public String toString() {
            return "Context[" + clusterName + "]";
        }
    }

    private IndexEntry create(String twId, long number, long deliverAt) {
        return create(twId, number, deliverAt, "http", null);
    }

    private IndexEntry create(
            String twId, long number, long deliverAt, String sinkType, String businessTag) {
        MessageRef ref = MessageRef.of(twId, number);
        storage.create(
                new CreateCommand(
                        ref,
                        sinkType,
                        "{}",
                        "destination",
                        new byte[] {1},
                        businessTag,
                        System.currentTimeMillis(),
                        deliverAt,
                        null,
                        null),
                1);
        return new IndexEntry(ref.messageId(), deliverAt);
    }

    /** Creates messages at these times, one after the other in different time wheels. */
    private List<IndexEntry> createAt(long... times) {
        List<IndexEntry> entries = new ArrayList<>();
        for (long time : times) {
            entries.add(create(WHEELS.get(entries.size() % 3), entries.size() + 1, time));
        }
        return entries;
    }

    private void fail(IndexEntry message, String attemptId) {
        MessageRef ref = MessageRef.parse(message.messageId());
        storage.claim(ref, new DeliveryLease(attemptId, BASE + HOUR), 1).orElseThrow();
        assertTrue(
                storage.complete(
                        new DeliveryOutcome(
                                ref,
                                attemptId,
                                MessageStatus.FAILED,
                                100,
                                105,
                                null,
                                "HTTP_400",
                                "refused")));
    }

    private static MessageQuery all(MessageStatus status) {
        return new MessageQuery(BASE, BASE + 24 * HOUR, status, null, null, null, 7, 1_000);
    }

    private static MessageQuery between(long from, long to) {
        return new MessageQuery(from, to, null, null, null, null, 7, 1_000);
    }

    private static MessageQuery after(MessageQuery query, Position position) {
        return new MessageQuery(
                query.from(),
                query.to(),
                query.status(),
                query.sinkType(),
                query.businessTag(),
                position,
                query.limit(),
                query.maxScanned());
    }

    /** Reads all pages. */
    private List<String> ids(MessageQuery query) {
        List<String> ids = new ArrayList<>();
        MessagePage page = queries.list(query);
        ids.addAll(ids(page));
        while (page.next() != null) {
            page = queries.list(after(query, page.next()));
            ids.addAll(ids(page));
        }
        return ids;
    }

    private static List<String> ids(MessagePage page) {
        return page.items().stream().map(MessageState::ref).map(MessageRef::messageId).toList();
    }

    private static List<String> idsOf(List<IndexEntry> entries) {
        return entries.stream().map(IndexEntry::messageId).toList();
    }

    @Test
    void messagesAreListedInDescendingOrder() {
        List<IndexEntry> entries =
                new ArrayList<>(
                        createAt(
                                BASE + 5 * HOUR,
                                BASE + 2 * HOUR,
                                BASE + 2 * HOUR - 1,
                                BASE + 9,
                                BASE + 8,
                                BASE));
        // The bytes decide, not the numbers.
        List<IndexEntry> sameTime =
                List.of(
                        create("2", 100, BASE + 7),
                        create("1", 20, BASE + 7),
                        create("1", 100, BASE + 7),
                        create("1", 10, BASE + 7));
        List<IndexEntry> expected = new ArrayList<>(entries.subList(0, 5));
        expected.addAll(sameTime);
        expected.add(entries.get(5));

        List<IndexEntry> shuffled = new ArrayList<>(expected);
        Collections.shuffle(shuffled, new Random(1));
        queries.index(shuffled);
        assertEquals(idsOf(expected), ids(all(null)));
    }

    @Test
    void theStateIsTheCurrentOne() {
        IndexEntry entry = create("1", 1, BASE, "kafka", "tag");
        queries.index(List.of(entry));
        MessageRef ref = MessageRef.parse(entry.messageId());
        assertEquals(
                List.of(storage.findState(ref).orElseThrow()), queries.list(all(null)).items());
        storage.cancel(ref, 1);
        assertEquals(
                List.of(storage.findState(ref).orElseThrow()), queries.list(all(null)).items());
        assertEquals(List.of(), queries.list(all(MessageStatus.PENDING)).items());
    }

    @Test
    void theStartIsIncludedAndTheEndIsNot() {
        List<IndexEntry> entries = createAt(BASE + 3, BASE + 2, BASE + 1);
        queries.index(entries);
        assertEquals(idsOf(entries.subList(1, 3)), ids(between(BASE + 1, BASE + 3)));
        assertEquals(idsOf(entries.subList(1, 2)), ids(between(BASE + 2, BASE + 3)));
        assertEquals(List.of(), ids(between(BASE - HOUR, BASE + 1)));
        // A position after the end is not a way around it.
        MessageQuery query = between(BASE + 1, BASE + 2);
        assertEquals(
                idsOf(entries.subList(2, 3)),
                ids(queries.list(after(query, new Position(BASE + 9, "9-9")))));
    }

    @Test
    void repeatedEntriesChangeNothing() {
        List<IndexEntry> entries = createAt(BASE + 30, BASE + 20, BASE + 10);
        queries.index(List.of());
        queries.index(entries);
        queries.index(entries);
        List<IndexEntry> twice = new ArrayList<>(entries);
        twice.addAll(entries);
        queries.index(twice);
        assertEquals(idsOf(entries), ids(all(null)));
    }

    /** The Leader adds pending messages again, with the time of their next attempt. */
    @Test
    void entriesWithAnotherTimeNeitherAppearNorReplaceTheRightOne() {
        IndexEntry entry = create("1", 1, BASE + 5);
        queries.index(List.of(entry));
        queries.index(
                List.of(
                        new IndexEntry(entry.messageId(), BASE + 9),
                        new IndexEntry(entry.messageId(), BASE + HOUR)));
        assertEquals(List.of("1-1"), ids(all(null)));
        assertEquals(List.of(), ids(between(BASE + 6, BASE + 2 * HOUR)));
    }

    @Test
    void allFiltersHaveToMatch() {
        queries.index(
                List.of(
                        create("1", 1, BASE, "http", "a"),
                        create("1", 2, BASE, "http", null),
                        create("1", 3, BASE, "kafka", "a"),
                        create("1", 4, BASE, "http", "ab")));
        assertEquals(List.of("1-3", "1-1"), ids(filtered(null, "a")));
        assertEquals(List.of("1-4", "1-2", "1-1"), ids(filtered("http", null)));
        assertEquals(List.of("1-1"), ids(filtered("http", "a")));
        assertEquals(List.of(), ids(filtered("kafka", "ab")));
    }

    private static MessageQuery filtered(String sinkType, String businessTag) {
        return new MessageQuery(
                BASE, BASE + HOUR, MessageStatus.PENDING, sinkType, businessTag, null, 7, 1_000);
    }

    @Test
    void aQueryStopsAtTheLimitOrAfterEnoughCandidates() {
        IndexEntry first = create("1", 1, BASE + 10);
        queries.index(List.of(first, create("1", 2, BASE + 20)));
        // These do not exist, but count nevertheless.
        queries.index(
                IntStream.range(11, 20).mapToObj(i -> new IndexEntry("2-" + i, BASE + i)).toList());

        MessageQuery one = new MessageQuery(BASE, BASE + HOUR, null, null, null, null, 1, 1_000);
        MessagePage page = queries.list(one);
        assertEquals(List.of("1-2"), ids(page));
        assertEquals(new Position(BASE + 20, "1-2"), page.next());

        MessageQuery few = new MessageQuery(BASE, BASE + HOUR, null, null, null, null, 7, 4);
        page = queries.list(few);
        assertEquals(List.of("1-2"), ids(page));
        assertEquals(new Position(BASE + 17, "2-17"), page.next());
        page = queries.list(after(few, page.next()));
        assertEquals(List.of(), ids(page));
        assertEquals(new Position(BASE + 13, "2-13"), page.next());
        page = queries.list(after(few, page.next()));
        assertEquals(List.of("1-1"), ids(page));
        assertNull(page.next());
    }

    @Test
    void aPositionDoesNotHaveToExist() {
        queries.index(
                List.of(
                        create("1", 1, BASE + 1),
                        create("1", 3, BASE + 1),
                        create("1", 5, BASE + 1)));
        assertEquals(
                List.of("1-3", "1-1"),
                ids(queries.list(after(all(null), new Position(BASE + 1, "1-4")))));
        assertEquals(
                List.of("1-5", "1-3", "1-1"),
                ids(queries.list(after(all(null), new Position(BASE + 2, "1-0")))));
        assertEquals(List.of(), ids(queries.list(after(all(null), new Position(BASE + 1, "1-1")))));
    }

    @Test
    @Timeout(30)
    void nothingFollowsAPositionBeforeTheRange() {
        List<IndexEntry> entries = createAt(BASE + 1, BASE - 2);
        queries.index(entries);
        fail(entries.get(0), "attempt");
        for (long time : List.of(BASE - 1, 0L, Long.MIN_VALUE)) {
            for (MessageStatus status : Arrays.asList(null, MessageStatus.FAILED)) {
                assertEquals(
                        new MessagePage(List.of(), null),
                        queries.list(after(all(status), new Position(time, "9-9"))));
            }
        }
    }

    @Test
    void manyMessagesWithTheSameTimeAreNeitherSkippedNorRepeated() {
        List<IndexEntry> entries =
                new ArrayList<>(
                        createAt(IntStream.range(0, 200).mapToLong(i -> BASE + 1).toArray()));
        queries.index(entries);
        List<String> expected = idsOf(entries).stream().sorted(Collections.reverseOrder()).toList();
        assertEquals(expected, ids(all(null)));
    }

    @Test
    void failedMessagesNeedNoIndex() {
        List<IndexEntry> entries = createAt(BASE + 5 * HOUR, BASE + 5, BASE + 5, BASE + 3);
        create("1", 100, BASE);
        for (IndexEntry entry : entries) {
            fail(entry, "attempt");
        }
        assertEquals(List.of("1-1", "3-3", "2-2", "1-4"), ids(all(MessageStatus.FAILED)));
        assertEquals(List.of(), ids(all(null)));

        assertEquals(
                RedeliverResult.Type.REDELIVERED,
                storage.redeliver(MessageRef.parse("3-3"), 1).type());
        assertEquals(List.of("1-1", "2-2", "1-4"), ids(all(MessageStatus.FAILED)));
        storage.deleteTimeWheel("2");
        assertEquals(List.of("1-1", "1-4"), ids(all(MessageStatus.FAILED)));
    }

    @Test
    void messagesOfADeletedTimeWheelAreNotListed() {
        queries.index(createAt(BASE + 3, BASE + 2, BASE + 1));
        storage.deleteTimeWheel("2");
        assertEquals(List.of("1-1", "3-3"), ids(all(null)));
    }

    @Test
    void theLatestAttemptsAreKept() {
        IndexEntry entry = create("1", 1, BASE);
        MessageRef ref = MessageRef.parse(entry.messageId());
        assertEquals(List.of(), queries.attempts(ref));
        for (int i = 1; i <= 21; i++) {
            fail(entry, "attempt-" + i);
            storage.redeliver(ref, 1);
        }
        List<AttemptRecord> attempts = queries.attempts(ref);
        assertEquals(20, attempts.size());
        assertEquals(
                new AttemptRecord(21, 100L, 105, "failed", "HTTP_400", "refused"),
                attempts.getFirst());
        assertEquals(2, attempts.getLast().attempt());
    }

    @Test
    void everyResultOfAnAttemptIsKept() {
        IndexEntry entry = create("1", 1, BASE);
        MessageRef ref = MessageRef.parse(entry.messageId());
        storage.claim(ref, new DeliveryLease("lost", BASE), 1).orElseThrow();
        assertTrue(storage.recover(ref, "lost", 2));
        storage.claim(ref, new DeliveryLease("a", BASE), 2).orElseThrow();
        assertTrue(
                storage.complete(
                        new DeliveryOutcome(
                                ref, "a", MessageStatus.PENDING, 1, 2, BASE, "TIMEOUT", null)));
        storage.claim(ref, new DeliveryLease("b", BASE), 2).orElseThrow();
        assertTrue(
                storage.complete(
                        new DeliveryOutcome(
                                ref, "b", MessageStatus.DELIVERED, 3, 4, null, null, null)));

        List<AttemptRecord> attempts = queries.attempts(ref);
        assertEquals(
                List.of(
                        new AttemptRecord(3, 3L, 4, "success", null, null),
                        new AttemptRecord(2, 1L, 2, "retry", "TIMEOUT", null)),
                attempts.subList(0, 2));
        AttemptRecord interrupted = attempts.get(2);
        assertEquals(1, interrupted.attempt());
        assertEquals("interrupted", interrupted.result());
        assertNull(interrupted.startedAt());
        assertNull(interrupted.errorCode());
    }

    @Test
    void unknownMessagesHaveNoAttempts() {
        assertEquals(List.of(), queries.attempts(MessageRef.of("1", 9)));
        assertEquals(List.of(), queries.attempts(MessageRef.of("9", 1)));
    }
}

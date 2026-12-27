// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.domainmodel;

import static com.delaymesh.acceptance.domainmodel.Storage.DAY;
import static com.delaymesh.acceptance.domainmodel.Storage.HOUR;
import static com.delaymesh.acceptance.domainmodel.Storage.LEASE;
import static com.delaymesh.acceptance.domainmodel.Storage.PAYLOAD;
import static com.delaymesh.acceptance.domainmodel.Storage.SINK_CONFIG;
import static com.delaymesh.acceptance.domainmodel.Storage.WHEEL;
import static com.delaymesh.acceptance.domainmodel.Storage.ref;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.delaymesh.spi.MessageRef;
import com.delaymesh.spi.MessageStatus;
import com.delaymesh.spi.storage.CancelResult;
import com.delaymesh.spi.storage.ClaimedMessage;
import com.delaymesh.spi.storage.ClusterMeta;
import com.delaymesh.spi.storage.CreateCommand;
import com.delaymesh.spi.storage.CreateResult;
import com.delaymesh.spi.storage.IdempotencyRecord;
import com.delaymesh.spi.storage.MessageState;
import com.delaymesh.spi.storage.RedeliverResult;
import com.delaymesh.spi.storage.ScheduleEntry;
import com.delaymesh.spi.storage.TimeWheelMeta;
import com.delaymesh.testsupport.InMemoryStoragePlugin;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import org.junit.jupiter.api.Test;

/** Check 5: what each operation of the storage returns and changes, without other callers. */
class StorageStateTest {

    private final Storage storage = new Storage();

    /** The fields of a message, changed step by step like in the table of section 5.3. */
    private record Expected(
            MessageStatus status,
            long next,
            Long deliveredAt,
            int retries,
            String error,
            int attempt,
            String attemptId,
            Long attemptEpoch,
            Long leaseUntil) {}

    private void check(MessageRef ref, long createdAt, String hash, Expected e) {
        assertEquals(
                new MessageState(
                        ref,
                        e.status,
                        "test",
                        "d",
                        "tag",
                        createdAt,
                        createdAt + HOUR,
                        e.next,
                        e.deliveredAt,
                        e.retries,
                        e.error,
                        e.attempt,
                        e.attemptId,
                        e.attemptEpoch,
                        e.leaseUntil,
                        hash,
                        "trace"),
                storage.state(ref));
    }

    @Test
    void updatesTheFieldsOfTheSpec() {
        MessageRef ref = ref(1);
        long created = storage.now();
        long due = created + HOUR;
        CreateResult result = storage.create(ref, "hash", 1);
        assertEquals(CreateResult.Type.CREATED, result.type());
        assertEquals(storage.state(ref), result.state());
        check(
                ref,
                created,
                "hash",
                new Expected(MessageStatus.PENDING, due, null, 0, null, 0, null, null, null));

        storage.advance(HOUR);
        long lease = storage.now() + LEASE;
        ClaimedMessage claimed = storage.claim(ref, "a", 1).orElseThrow();
        assertEquals(storage.state(ref), claimed.state());
        assertEquals(SINK_CONFIG, claimed.sinkConfig());
        assertArrayEquals(PAYLOAD, claimed.payload());
        check(
                ref,
                created,
                "hash",
                new Expected(MessageStatus.DELIVERING, due, null, 0, null, 1, "a", 1L, lease));

        storage.advance(100);
        long next = storage.now() + 30_000;
        assertTrue(storage.plugin.complete(storage.retry(ref, "a", next)));
        check(
                ref,
                created,
                "hash",
                new Expected(
                        MessageStatus.PENDING,
                        next,
                        null,
                        1,
                        "HTTP_503: busy",
                        1,
                        null,
                        null,
                        null));

        storage.advance(30_000);
        storage.claim(ref, "b", 1).orElseThrow();
        storage.advance(LEASE);
        assertTrue(storage.plugin.recover(ref, "b", 1));
        long recovered = storage.now();
        check(
                ref,
                created,
                "hash",
                new Expected(
                        MessageStatus.PENDING,
                        recovered,
                        null,
                        1,
                        "HTTP_503: busy",
                        2,
                        null,
                        null,
                        null));

        storage.advance(5);
        storage.claim(ref, "c", 1).orElseThrow();
        assertTrue(storage.plugin.complete(storage.failure(ref, "c")));
        check(
                ref,
                created,
                "hash",
                new Expected(
                        MessageStatus.FAILED, recovered, null, 1, "HTTP_400", 3, null, null, null));

        storage.advance(7);
        long again = storage.now();
        RedeliverResult redelivered = storage.plugin.redeliver(ref, 1);
        assertEquals(RedeliverResult.Type.REDELIVERED, redelivered.type());
        assertEquals(storage.state(ref), redelivered.state());
        check(
                ref,
                created,
                "hash",
                new Expected(
                        MessageStatus.PENDING, again, null, 0, "HTTP_400", 3, null, null, null));

        storage.advance(9);
        ClaimedMessage last = storage.claim(ref, "d", 1).orElseThrow();
        assertArrayEquals(PAYLOAD, last.payload());
        assertTrue(storage.plugin.complete(storage.success(ref, "d")));
        check(
                ref,
                created,
                "hash",
                new Expected(
                        MessageStatus.DELIVERED,
                        again,
                        storage.now() - 10,
                        0,
                        "HTTP_400",
                        4,
                        null,
                        null,
                        null));
    }

    @Test
    void cancelsOnlyPendingMessages() {
        MessageRef pending = storage.pending(1);
        MessageState before = storage.state(pending);
        CancelResult cancelled = storage.plugin.cancel(pending, 1);
        assertEquals(CancelResult.Type.CANCELLED, cancelled.type());
        assertEquals(storage.state(pending), cancelled.state());
        check(
                pending,
                before.createdAt(),
                null,
                new Expected(
                        MessageStatus.CANCELLED,
                        before.nextAttemptAt(),
                        null,
                        0,
                        null,
                        0,
                        null,
                        null,
                        null));

        assertCancelConflict(pending, MessageStatus.CANCELLED);
        assertCancelConflict(storage.delivering(2), MessageStatus.DELIVERING);
        assertCancelConflict(storage.failed(3), MessageStatus.FAILED);
        MessageRef delivered = storage.delivering(4);
        storage.plugin.complete(storage.success(delivered, "a4"));
        assertCancelConflict(delivered, MessageStatus.DELIVERED);

        CancelResult missing = storage.plugin.cancel(ref(99), 1);
        assertEquals(CancelResult.Type.NOT_FOUND, missing.type());
        assertNull(missing.state());
    }

    private void assertCancelConflict(MessageRef ref, MessageStatus status) {
        MessageState before = storage.state(ref);
        assertEquals(status, before.status());
        CancelResult result = storage.plugin.cancel(ref, 1);
        assertEquals(new CancelResult(CancelResult.Type.STATE_CONFLICT, before), result);
        assertEquals(before, storage.state(ref));
    }

    @Test
    void redeliversOnlyFailedMessages() {
        MessageRef pending = storage.pending(1);
        MessageRef delivering = storage.delivering(2);
        MessageRef cancelled = storage.pending(3);
        storage.plugin.cancel(cancelled, 1);
        for (MessageRef ref : List.of(pending, delivering, cancelled)) {
            MessageState before = storage.state(ref);
            assertEquals(
                    new RedeliverResult(RedeliverResult.Type.STATE_CONFLICT, before),
                    storage.plugin.redeliver(ref, 1));
            assertEquals(before, storage.state(ref));
        }
        RedeliverResult missing = storage.plugin.redeliver(ref(99), 1);
        assertEquals(RedeliverResult.Type.NOT_FOUND, missing.type());
        assertNull(missing.state());
    }

    @Test
    void claimsOnlyPendingMessages() {
        MessageRef delivering = storage.delivering(1);
        MessageRef failed = storage.failed(2);
        MessageRef cancelled = storage.pending(3);
        storage.plugin.cancel(cancelled, 1);
        for (MessageRef ref : List.of(delivering, failed, cancelled, ref(99))) {
            List<Object> before = storage.snapshot(ref);
            assertEquals(Optional.empty(), storage.claim(ref, "other", 1));
            assertEquals(before, storage.snapshot(ref));
        }
    }

    @Test
    void completesOnlyTheCurrentAttempt() {
        MessageRef ref = storage.delivering(1);
        List<Object> before = storage.snapshot(ref);
        assertFalse(storage.plugin.complete(storage.success(ref, "other")));
        assertFalse(storage.plugin.complete(storage.success(ref(99), "a1")));
        assertEquals(before, storage.snapshot(ref));

        assertTrue(storage.plugin.complete(storage.success(ref, "a1")));
        before = storage.snapshot(ref);
        assertFalse(storage.plugin.complete(storage.failure(ref, "a1")));
        assertEquals(before, storage.snapshot(ref));
    }

    @Test
    void tellsARepeatedRequestFromAnIdConflict() {
        MessageRef ref = ref(1);
        storage.create(ref, "hash", 1);
        storage.claim(ref, "a", 1);
        List<Object> before = storage.snapshot(ref);
        assertEquals(
                new CreateResult(CreateResult.Type.DUPLICATE, storage.state(ref)),
                storage.create(ref, "hash", 1));
        for (String hash : new String[] {"other", null}) {
            CreateResult conflict = storage.create(ref, hash, 1);
            assertEquals(CreateResult.Type.ID_CONFLICT, conflict.type());
            assertNull(conflict.state());
        }
        assertEquals(before, storage.snapshot(ref));

        MessageRef plain = storage.pending(2);
        byte[] other = "other".getBytes(StandardCharsets.UTF_8);
        CreateCommand second =
                new CreateCommand(
                        plain, "test", "{}", "e", other, null, 1, storage.now(), null, null);
        assertEquals(CreateResult.Type.ID_CONFLICT, storage.plugin.create(second, 1).type());
        ClaimedMessage claimed = storage.claim(plain, "b", 1).orElseThrow();
        assertEquals(SINK_CONFIG, claimed.sinkConfig());
        assertArrayEquals(PAYLOAD, claimed.payload());
    }

    @Test
    void keepsTheFirstIdempotencyRecord() {
        long due = storage.now() + HOUR;
        IdempotencyRecord first = new IdempotencyRecord("key", "1-1", due, "f1");
        IdempotencyRecord second = new IdempotencyRecord("key", "1-2", due + 1, "f2");
        assertEquals(Optional.empty(), storage.plugin.findIdempotency("key"));
        assertFalse(storage.plugin.replace(first, second));
        assertEquals(Optional.empty(), storage.plugin.findIdempotency("key"));
        assertEquals(first, storage.plugin.reserve(first));
        assertEquals(first, storage.plugin.reserve(second));

        for (IdempotencyRecord wrong :
                List.of(
                        second,
                        new IdempotencyRecord("key", "1-3", due, "f1"),
                        new IdempotencyRecord("key", "1-1", due + 1, "f1"),
                        new IdempotencyRecord("key", "1-1", due, "f3"))) {
            assertFalse(storage.plugin.replace(wrong, second));
        }
        assertEquals(Optional.of(first), storage.plugin.findIdempotency("key"));
        assertTrue(storage.plugin.replace(first, second));
        assertEquals(Optional.of(second), storage.plugin.findIdempotency("key"));
    }

    @Test
    void scansPendingMessagesFromEarlyToLate() {
        long base = storage.now() / HOUR * HOUR + 2 * HOUR;
        long[] times = {base + 2 * HOUR, base, base + HOUR, base + HOUR - 1, base + 3 * HOUR};
        for (int i = 0; i < times.length; i++) {
            storage.plugin.create(Storage.command(ref(i + 1), 1, times[i], null), 1);
        }
        storage.plugin.create(Storage.command(ref(6), 1, base + 1, null), 1);
        storage.plugin.cancel(ref(6), 1);
        storage.plugin.create(Storage.command(ref(7), 1, base + 1, null), 1);
        storage.claim(ref(7), "a", 1);

        List<ScheduleEntry> entries = storage.scan(base, base + 3 * HOUR);
        assertEquals(4, entries.size(), entries::toString);
        assertEquals(
                Set.of(new ScheduleEntry("1-2", times[1]), new ScheduleEntry("1-4", times[3])),
                Set.copyOf(entries.subList(0, 2)));
        assertEquals(new ScheduleEntry("1-3", times[2]), entries.get(2));
        assertEquals(new ScheduleEntry("1-1", times[0]), entries.get(3));
        assertEquals(List.of(), storage.scan(base + 1, base + 1));

        long retryAt = base + 5 * HOUR;
        storage.plugin.complete(storage.retry(ref(7), "a", retryAt));
        assertEquals(
                List.of(new ScheduleEntry("1-7", retryAt)), storage.scan(retryAt, retryAt + 1));
        assertEquals(List.of(), storage.scan(base + 1, base + 2));
    }

    @Test
    void countsMessages() {
        assertStat(0, 0);
        MessageRef first = storage.pending(1);
        MessageRef second = storage.pending(2);
        storage.pending(3);
        assertStat(3, 0);
        storage.create(ref(3), null, 1);
        assertStat(3, 0);
        storage.claim(first, "a", 1);
        assertStat(2, 1);
        storage.plugin.complete(storage.retry(first, "a", storage.now() + 5));
        assertStat(3, 0);
        storage.claim(first, "b", 1);
        storage.plugin.complete(storage.failure(first, "b"));
        assertStat(2, 0);
        storage.plugin.redeliver(first, 1);
        assertStat(3, 0);
        storage.plugin.cancel(second, 1);
        assertStat(2, 0);
        long expiry = storage.now() + Storage.RETENTION;
        assertTrue(storage.plugin.stat(WHEEL).latestStateExpiry() >= expiry);
        assertEquals(2, storage.plugin.recount(WHEEL, 1));

        storage.advance(HOUR + 7 * DAY + 1);
        assertEquals(0, storage.plugin.recount(WHEEL, 1));
        assertStat(0, 0);
    }

    private void assertStat(long pending, long inflight) {
        assertEquals(pending, storage.plugin.stat(WHEEL).pending(), "pending");
        assertEquals(inflight, storage.plugin.stat(WHEEL).inflight(), "inflight");
    }

    @Test
    void keepsTheMetadata() {
        Storage empty = new Storage();
        empty.plugin.deleteTimeWheel(WHEEL);
        empty.plugin.deleteTimeWheel(WHEEL);
        assertEquals(new ClusterMeta(List.of(), 2), empty.plugin.loadMeta());

        TimeWheelMeta first = new TimeWheelMeta(WHEEL, "tw1-0");
        TimeWheelMeta second = new TimeWheelMeta("2", "tw2-3");
        storage.plugin.saveTimeWheel(second, 3);
        storage.plugin.saveTimeWheel(new TimeWheelMeta("2", "other"), 2);
        ClusterMeta meta = storage.plugin.loadMeta();
        assertEquals(Set.of(first, second), Set.copyOf(meta.timeWheels()));
        assertEquals(2, meta.timeWheels().size());
        assertEquals(3, meta.nextTwId());
    }

    @Test
    void startsWithoutTimeWheels() {
        InMemoryStoragePlugin plugin = new InMemoryStoragePlugin();
        assertEquals("memory", plugin.type());
        plugin.init(Storage.context(Map.of(), storage.clock));
        assertEquals(new ClusterMeta(List.of(), 1), plugin.loadMeta());
        plugin.close();
    }

    @Test
    void timeWheelsAreIndependent() {
        storage.plugin.saveTimeWheel(new TimeWheelMeta("2", "tw2-3"), 3);
        storage.plugin.takeOver("2", 7);
        MessageRef first = storage.pending(1);
        MessageRef second = MessageRef.of("2", 1);
        MessageRef third = MessageRef.of("2", 2);
        storage.create(second, null, 7);
        storage.create(third, null, 7);
        storage.claim(third, "a", 7).orElseThrow();
        assertEquals(1, storage.plugin.currentEpoch(WHEEL));
        assertStat(1, 0);
        assertEquals(1, storage.plugin.recount(WHEEL, 1));
        assertEquals(
                List.of("1-1"), storage.scanAll().stream().map(ScheduleEntry::messageId).toList());
        assertEquals(List.of(), storage.plugin.findInterrupted(WHEEL, Long.MAX_VALUE, 9, 10));
        assertEquals(1, storage.plugin.stat("2").pending());
        assertEquals(1, storage.plugin.stat("2").inflight());

        storage.plugin.cancel(second, 7);
        storage.plugin.takeOver("2", 8);
        assertEquals(MessageStatus.PENDING, storage.state(first).status());
        assertEquals(1, storage.plugin.currentEpoch(WHEEL));
        assertStat(1, 0);
    }
}

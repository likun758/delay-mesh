// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.domainmodel;

import static com.delaymesh.acceptance.domainmodel.Storage.DAY;
import static com.delaymesh.acceptance.domainmodel.Storage.HOUR;
import static com.delaymesh.acceptance.domainmodel.Storage.RETENTION;
import static com.delaymesh.acceptance.domainmodel.Storage.ref;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.delaymesh.spi.MessageRef;
import com.delaymesh.spi.storage.CreateResult;
import com.delaymesh.spi.storage.IdempotencyRecord;
import com.delaymesh.spi.storage.RedeliverResult;
import com.delaymesh.testsupport.InMemoryStoragePlugin;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/** Check 5: how long data is kept, see section 6.3. */
class StorageExpiryTest {

    private final Storage storage = new Storage();

    private void assertExpiresAt(Storage storage, MessageRef ref, long expiry) {
        storage.clock.set(Instant.ofEpochMilli(expiry - 1));
        assertTrue(storage.plugin.findState(ref).isPresent(), "expired too early");
        storage.clock.set(Instant.ofEpochMilli(expiry + 1));
        assertEquals(Optional.empty(), storage.plugin.findState(ref), "not expired");
    }

    @Test
    void unfinishedMessagesAreKeptForSevenDaysAfterTheNextAttempt() {
        MessageRef pending = storage.pending(1);
        long expiry = storage.state(pending).nextAttemptAt() + 7 * DAY;
        MessageRef delivering = storage.delivering(2);
        MessageRef retried = storage.delivering(3);
        storage.plugin.complete(storage.retry(retried, "a3", storage.now() + 2 * HOUR));
        storage.clock.set(Instant.ofEpochMilli(expiry - 1));
        assertTrue(storage.plugin.findState(delivering).isPresent());
        assertExpiresAt(storage, pending, expiry);
        assertEquals(Optional.empty(), storage.plugin.findState(delivering));
        assertExpiresAt(storage, retried, expiry + HOUR);
        assertEquals(List.of(), storage.scanAll());
        assertEquals(Optional.empty(), storage.claim(pending, "x", 1));
    }

    @Test
    void finishedMessagesAreKeptForTheConfiguredTime() {
        MessageRef cancelled = storage.pending(1);
        MessageRef delivered = storage.delivering(2);
        storage.advance(10 * HOUR);
        long finished = storage.now();
        storage.plugin.cancel(cancelled, 1);
        storage.plugin.complete(storage.success(delivered, "a2"));
        assertExpiresAt(storage, cancelled, finished + RETENTION);
        assertEquals(Optional.empty(), storage.plugin.findState(delivered));
    }

    @Test
    void failedMessagesCanBeRedeliveredUntilTheyExpire() {
        MessageRef first = storage.failed(1);
        MessageRef second = storage.failed(2);
        long expiry = storage.now() + RETENTION;
        storage.clock.set(Instant.ofEpochMilli(expiry - 1));
        assertEquals(RedeliverResult.Type.REDELIVERED, storage.plugin.redeliver(first, 1).type());
        storage.clock.set(Instant.ofEpochMilli(expiry + 1));
        assertEquals(RedeliverResult.Type.NOT_FOUND, storage.plugin.redeliver(second, 1).type());
        assertArrayEquals(Storage.PAYLOAD, storage.claim(first, "b", 1).orElseThrow().payload());
        assertExpiresAt(storage, first, expiry - 1 + 7 * DAY);
    }

    @Test
    void theStateOutlivesTheIdempotencyRecord() {
        MessageRef ref = ref(1);
        long due = storage.now() + HOUR;
        IdempotencyRecord record = new IdempotencyRecord("key", ref.messageId(), due, "f");
        storage.plugin.reserve(record);
        storage.create(ref, "key", 1);
        storage.plugin.cancel(ref, 1);

        long expiry = due + RETENTION;
        storage.clock.set(Instant.ofEpochMilli(expiry - 1));
        assertEquals(Optional.of(record), storage.plugin.findIdempotency("key"));
        assertEquals(CreateResult.Type.DUPLICATE, storage.create(ref, "key", 1).type());
        storage.clock.set(Instant.ofEpochMilli(expiry + 1));
        assertEquals(Optional.empty(), storage.plugin.findIdempotency("key"));
        IdempotencyRecord next = new IdempotencyRecord("key", "1-2", expiry + HOUR, "g");
        assertEquals(next, storage.plugin.reserve(next));
        storage.clock.set(Instant.ofEpochMilli(expiry + HOUR));
        assertTrue(storage.plugin.findState(ref).isPresent(), "expired before the record + 1 hour");
        // The spec only has a lower limit. A day is more than any implementation needs.
        storage.clock.set(Instant.ofEpochMilli(expiry + DAY));
        assertEquals(Optional.empty(), storage.plugin.findState(ref));
    }

    @Test
    void aReplacedRecordIsKeptForItsOwnTime() {
        long due = storage.now() + HOUR;
        IdempotencyRecord first = new IdempotencyRecord("key", "1-1", due, "f");
        IdempotencyRecord second = new IdempotencyRecord("key", "1-2", due + HOUR, "f");
        storage.plugin.reserve(first);
        assertTrue(storage.plugin.replace(first, second));
        storage.clock.set(Instant.ofEpochMilli(due + HOUR + RETENTION - 1));
        assertEquals(Optional.of(second), storage.plugin.findIdempotency("key"));
        storage.clock.set(Instant.ofEpochMilli(due + HOUR + RETENTION + 1));
        assertEquals(Optional.empty(), storage.plugin.findIdempotency("key"));
    }

    @Test
    void theDefaultIsSevenDays() {
        Storage withDefaults = new Storage(Map.of());
        MessageRef ref = withDefaults.pending(1);
        withDefaults.plugin.cancel(ref, 1);
        assertExpiresAt(withDefaults, ref, withDefaults.now() + 7 * DAY);
    }

    @ParameterizedTest
    @ValueSource(strings = {"0", "-1", "", "7d", "1.5"})
    void rejectsAnInvalidRetention(String value) {
        InMemoryStoragePlugin plugin = new InMemoryStoragePlugin();
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        plugin.init(
                                Storage.context(Map.of("status-retention", value), storage.clock)));
    }
}

// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.domainmodel;

import static com.delaymesh.acceptance.domainmodel.Storage.HOUR;
import static com.delaymesh.acceptance.domainmodel.Storage.LEASE;
import static com.delaymesh.acceptance.domainmodel.Storage.WHEEL;
import static com.delaymesh.acceptance.domainmodel.Storage.ref;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.delaymesh.spi.MessageRef;
import com.delaymesh.spi.MessageStatus;
import com.delaymesh.spi.storage.InflightEntry;
import com.delaymesh.spi.storage.StaleEpochException;
import com.delaymesh.spi.storage.StoragePlugin;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.LongConsumer;
import org.junit.jupiter.api.Test;

/** Check 5: epochs, closed and unknown time wheels, and the recovery of interrupted deliveries. */
class StorageEpochTest {

    private final Storage storage = new Storage();

    /** Every write that has an epoch, each in the state in which it would succeed. */
    private Map<String, LongConsumer> writes() {
        MessageRef pending = storage.pending(1);
        MessageRef delivering = storage.delivering(2);
        MessageRef failed = storage.failed(3);
        storage.advance(LEASE);
        Map<String, LongConsumer> writes = new LinkedHashMap<>();
        writes.put("create", epoch -> storage.create(ref(4), null, epoch));
        writes.put("cancel", epoch -> storage.plugin.cancel(pending, epoch));
        writes.put("claim", epoch -> storage.claim(pending, "x", epoch));
        writes.put("recover", epoch -> storage.plugin.recover(delivering, "a2", epoch));
        writes.put("redeliver", epoch -> storage.plugin.redeliver(failed, epoch));
        writes.put("takeOver", epoch -> storage.plugin.takeOver(WHEEL, epoch));
        writes.put("recount", epoch -> storage.plugin.recount(WHEEL, epoch));
        // The epoch comes before the state: these would otherwise report a conflict.
        writes.put("create again", epoch -> storage.create(pending, null, epoch));
        writes.put("cancel in delivery", epoch -> storage.plugin.cancel(delivering, epoch));
        writes.put("claim in delivery", epoch -> storage.claim(delivering, "x", epoch));
        writes.put("recover another", epoch -> storage.plugin.recover(delivering, "x", epoch));
        writes.put("redeliver pending", epoch -> storage.plugin.redeliver(pending, epoch));
        writes.put("cancel a missing one", epoch -> storage.plugin.cancel(ref(9), epoch));
        return writes;
    }

    private void assertRejected(Map<String, LongConsumer> writes, long epoch, boolean closed) {
        MessageRef[] refs = {ref(1), ref(2), ref(3), ref(4)};
        List<Object> before = storage.snapshot(refs);
        writes.forEach((name, write) -> {
            StaleEpochException e =
                    assertThrows(StaleEpochException.class, () -> write.accept(epoch), name);
            assertEquals(closed, e.isClosed(), name);
            assertEquals(before, storage.snapshot(refs), name);
        });
    }

    @Test
    void rejectsWritesOfAFormerLeader() {
        Map<String, LongConsumer> writes = writes();
        storage.plugin.takeOver(WHEEL, 3);
        assertRejected(writes, 2, false);
        assertEquals(3, storage.plugin.currentEpoch(WHEEL));
    }

    @Test
    void rejectsWritesToAClosedTimeWheel() {
        Map<String, LongConsumer> writes = writes();
        storage.plugin.takeOver(WHEEL, StoragePlugin.CLOSED_EPOCH);
        storage.plugin.takeOver(WHEEL, StoragePlugin.CLOSED_EPOCH);
        assertEquals(StoragePlugin.CLOSED_EPOCH, storage.plugin.currentEpoch(WHEEL));
        assertRejected(writes, 1_000, true);
    }

    @Test
    void rejectsWritesToATimeWheelThatWasDeleted() {
        Map<String, LongConsumer> writes = writes();
        storage.plugin.takeOver(WHEEL, StoragePlugin.CLOSED_EPOCH);
        storage.plugin.deleteTimeWheel(WHEEL);
        assertRejected(writes, 1_000, true);
        assertUnknown(WHEEL, ref(2));
    }

    @Test
    void rejectsWritesToAnUnknownTimeWheel() {
        MessageRef unknown = MessageRef.of("42", 1);
        Map<String, LongConsumer> writes = new LinkedHashMap<>();
        writes.put("create", epoch -> storage.create(unknown, null, epoch));
        writes.put("cancel", epoch -> storage.plugin.cancel(unknown, epoch));
        writes.put("claim", epoch -> storage.claim(unknown, "x", epoch));
        writes.put("recover", epoch -> storage.plugin.recover(unknown, "x", epoch));
        writes.put("redeliver", epoch -> storage.plugin.redeliver(unknown, epoch));
        writes.put("takeOver", epoch -> storage.plugin.takeOver("42", epoch));
        writes.put("recount", epoch -> storage.plugin.recount("42", epoch));
        assertRejected(writes, 1, true);
        assertUnknown("42", unknown);
    }

    private void assertUnknown(String twId, MessageRef ref) {
        assertEquals(Optional.empty(), storage.plugin.findState(ref));
        assertEquals(0, storage.plugin.currentEpoch(twId));
        assertEquals(0, storage.plugin.stat(twId).pending());
        assertEquals(0, storage.plugin.stat(twId).inflight());
        assertEquals(List.of(), storage.plugin.findInterrupted(twId, Long.MAX_VALUE, 0, 10));
        assertFalse(storage.plugin.complete(storage.success(ref, "a2")));
        storage.plugin.scanPending(
                twId,
                storage.anyTime(),
                entry -> {
                    throw new AssertionError(entry);
                });
    }

    @Test
    void aNewerEpochIsRemembered() {
        MessageRef first = storage.pending(1);
        MessageRef second = storage.pending(2);
        storage.claim(first, "a", 5).orElseThrow();
        assertEquals(5, storage.plugin.currentEpoch(WHEEL));
        assertEquals(5L, storage.state(first).attemptEpoch());
        assertThrows(StaleEpochException.class, () -> storage.plugin.cancel(second, 4));
        storage.plugin.takeOver(WHEEL, 5);
        assertEquals(5, storage.plugin.currentEpoch(WHEEL));
        storage.plugin.takeOver(WHEEL, 6);
        assertThrows(StaleEpochException.class, () -> storage.plugin.takeOver(WHEEL, 5));
        assertEquals(6, storage.plugin.currentEpoch(WHEEL));
    }

    @Test
    void aFormerLeaderCanStillReportItsResult() {
        MessageRef ref = storage.delivering(1);
        storage.plugin.takeOver(WHEEL, 2);
        assertTrue(storage.plugin.complete(storage.success(ref, "a1")));
        assertEquals(MessageStatus.DELIVERED, storage.state(ref).status());
        assertEquals(2, storage.plugin.currentEpoch(WHEEL));
    }

    @Test
    void recoversWhenTheLeaseEnds() {
        MessageRef ref = storage.delivering(1);
        long lease = storage.now() + LEASE;
        InflightEntry entry = new InflightEntry(ref, "a1", 1, lease);
        assertEquals(List.of(), storage.plugin.findInterrupted(WHEEL, lease - 1, 0, 10));
        assertEquals(List.of(entry), storage.plugin.findInterrupted(WHEEL, lease, 0, 10));
        assertEquals(List.of(), storage.plugin.findInterrupted(WHEEL, lease - 1, 1, 10));

        storage.advance(LEASE - 1);
        List<Object> before = storage.snapshot(ref);
        assertFalse(storage.plugin.recover(ref, "a1", 1));
        assertEquals(before, storage.snapshot(ref));
        storage.advance(1);
        assertFalse(storage.plugin.recover(ref, "other", 1));
        assertFalse(storage.plugin.recover(ref(99), "a1", 1));
        assertTrue(storage.plugin.recover(ref, "a1", 1));
        assertFalse(storage.plugin.recover(ref, "a1", 1));

        assertFalse(storage.plugin.complete(storage.success(ref, "a1")));
        storage.claim(ref, "b", 1).orElseThrow();
        assertFalse(storage.plugin.complete(storage.success(ref, "a1")));
        assertEquals("b", storage.state(ref).attemptId());
    }

    @Test
    void recoversDeliveriesOfAFormerLeaderAtOnce() {
        MessageRef old = storage.delivering(1);
        MessageRef own = storage.pending(2);
        storage.plugin.takeOver(WHEEL, 2);
        storage.claim(own, "own", 2).orElseThrow();
        assertEquals(List.of(), storage.plugin.findInterrupted(WHEEL, storage.now(), 0, 10));
        List<InflightEntry> found = storage.plugin.findInterrupted(WHEEL, storage.now(), 2, 10);
        assertEquals(List.of(old), found.stream().map(InflightEntry::ref).toList());
        assertFalse(storage.plugin.recover(own, "own", 2));
        assertTrue(storage.plugin.recover(old, "a1", 2));
        assertEquals(0, storage.state(old).retryCount());
    }

    @Test
    void limitsTheNumberOfInterruptedDeliveries() {
        for (int i = 1; i <= 5; i++) {
            storage.delivering(i);
        }
        storage.advance(HOUR);
        assertEquals(3, storage.plugin.findInterrupted(WHEEL, storage.now(), 0, 3).size());
        assertEquals(5, storage.plugin.findInterrupted(WHEEL, storage.now(), 0, 100).size());
    }
}

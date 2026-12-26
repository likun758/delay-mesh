// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.domainmodel;

import static com.delaymesh.acceptance.domainmodel.Storage.HOUR;
import static com.delaymesh.acceptance.domainmodel.Storage.WHEEL;
import static com.delaymesh.acceptance.domainmodel.Storage.ref;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.delaymesh.spi.storage.IdempotencyRecord;
import com.delaymesh.spi.storage.ScheduleEntry;
import com.delaymesh.spi.storage.StorageException;
import com.delaymesh.spi.storage.StorageTimeoutException;
import com.delaymesh.spi.storage.StorageUnavailableException;
import com.delaymesh.spi.storage.TimeWheelMeta;
import com.delaymesh.testsupport.InMemoryStoragePlugin.Fault;
import com.delaymesh.testsupport.InMemoryStoragePlugin.Operation;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/** Check 8: the failures that the in-memory storage can simulate. */
class StorageFaultTest {

    private static final Set<Operation> READS =
            EnumSet.of(
                    Operation.FIND_STATE,
                    Operation.FIND_IDEMPOTENCY,
                    Operation.CURRENT_EPOCH,
                    Operation.SCAN_PENDING,
                    Operation.FIND_INTERRUPTED,
                    Operation.STAT,
                    Operation.LOAD_META);

    private final Storage storage = new Storage();
    private final long due = storage.now() + HOUR;
    private final IdempotencyRecord first = new IdempotencyRecord("key", "1-1", due, "f");
    private final IdempotencyRecord second = new IdempotencyRecord("key", "1-2", due, "f");
    private final IdempotencyRecord unused = new IdempotencyRecord("unused", "1-9", due, "f");
    private final List<ScheduleEntry> scanned = new ArrayList<>();

    /** A state in which every write changes something. */
    private void prepare() {
        storage.pending(1);
        storage.delivering(2);
        storage.failed(3);
        storage.delivering(4);
        storage.advance(Storage.LEASE);
        storage.plugin.reserve(first);
        storage.plugin.saveTimeWheel(new TimeWheelMeta("2", "tw2-3"), 3);
    }

    private void call(Operation operation) {
        var plugin = storage.plugin;
        switch (operation) {
            case CREATE -> storage.create(ref(5), null, 1);
            case FIND_STATE -> plugin.findState(ref(1));
            case CANCEL -> plugin.cancel(ref(1), 1);
            case RESERVE -> plugin.reserve(unused);
            case FIND_IDEMPOTENCY -> plugin.findIdempotency("key");
            case REPLACE -> plugin.replace(first, second);
            case CLAIM -> storage.claim(ref(1), "a", 1);
            case COMPLETE -> plugin.complete(storage.success(ref(2), "a2"));
            case RECOVER -> plugin.recover(ref(4), "a4", 1);
            case REDELIVER -> plugin.redeliver(ref(3), 1);
            case TAKE_OVER -> plugin.takeOver(WHEEL, 9);
            case CURRENT_EPOCH -> plugin.currentEpoch(WHEEL);
            case SCAN_PENDING -> plugin.scanPending(WHEEL, storage.anyTime(), scanned::add);
            case FIND_INTERRUPTED -> plugin.findInterrupted(WHEEL, storage.now(), 0, 10);
            case STAT -> plugin.stat(WHEEL);
            case RECOUNT -> plugin.recount(WHEEL, 7);
            case LOAD_META -> plugin.loadMeta();
            case SAVE_TIME_WHEEL -> plugin.saveTimeWheel(new TimeWheelMeta("3", "tw3-10"), 4);
            case DELETE_TIME_WHEEL -> plugin.deleteTimeWheel("2");
        }
    }

    private List<Object> observe() {
        List<Object> all = storage.snapshot(ref(1), ref(2), ref(3), ref(4), ref(5));
        all.add(storage.plugin.findIdempotency("key"));
        all.add(storage.plugin.findIdempotency("unused"));
        return all;
    }

    @ParameterizedTest
    @EnumSource(Operation.class)
    void unavailableMeansNotExecuted(Operation operation) {
        prepare();
        List<Object> before = observe();
        storage.plugin.failNext(operation, Fault.UNAVAILABLE, 1);
        assertThrows(StorageUnavailableException.class, () -> call(operation));
        assertEquals(before, observe());
        assertEquals(List.of(), scanned);
        assertWorksAgain(operation, before);
    }

    @ParameterizedTest
    @EnumSource(Operation.class)
    void aTimeoutCanMeanNotExecuted(Operation operation) {
        prepare();
        List<Object> before = observe();
        storage.plugin.failNext(operation, Fault.TIMEOUT_NOT_APPLIED, 1);
        assertThrows(StorageTimeoutException.class, () -> call(operation));
        assertEquals(before, observe());
        assertEquals(List.of(), scanned);
        assertWorksAgain(operation, before);
    }

    @ParameterizedTest
    @EnumSource(Operation.class)
    void aTimeoutCanMeanExecuted(Operation operation) {
        prepare();
        List<Object> before = observe();
        storage.plugin.failNext(operation, Fault.TIMEOUT_APPLIED, 1);
        assertThrows(StorageTimeoutException.class, () -> call(operation));
        assertChanged(operation, before);
        assertDoesNotThrow(() -> call(operation));
    }

    private void assertWorksAgain(Operation operation, List<Object> before) {
        assertDoesNotThrow(() -> call(operation));
        assertChanged(operation, before);
    }

    private void assertChanged(Operation operation, List<Object> before) {
        if (READS.contains(operation)) {
            assertEquals(before, observe());
            assertEquals(operation == Operation.SCAN_PENDING, !scanned.isEmpty());
        } else {
            assertNotEquals(before, observe(), "nothing has changed");
        }
    }

    @Test
    void failsAsOftenAsConfigured() {
        storage.pending(1);
        storage.plugin.failNext(Operation.CLAIM, Fault.UNAVAILABLE, 3);
        storage.plugin.failNext(Operation.CANCEL, Fault.TIMEOUT_NOT_APPLIED, 1);
        for (int i = 0; i < 3; i++) {
            assertThrows(StorageUnavailableException.class, () -> storage.claim(ref(1), "a", 1));
        }
        assertEquals(1, storage.claim(ref(1), "a", 1).orElseThrow().state().attempt());
        assertThrows(StorageTimeoutException.class, () -> storage.plugin.cancel(ref(1), 1));
        assertDoesNotThrow(() -> storage.plugin.cancel(ref(1), 1));
    }

    @Test
    void theLastSettingWins() {
        storage.plugin.failNext(Operation.FIND_STATE, Fault.UNAVAILABLE, 5);
        storage.plugin.failNext(Operation.FIND_STATE, Fault.TIMEOUT_NOT_APPLIED, 1);
        StorageException e =
                assertThrows(StorageException.class, () -> storage.plugin.findState(ref(1)));
        assertInstanceOf(StorageTimeoutException.class, e);
        assertEquals(Optional.empty(), storage.plugin.findState(ref(1)));
        storage.plugin.failNext(Operation.FIND_STATE, Fault.UNAVAILABLE, 5);
        storage.plugin.failNext(Operation.FIND_STATE, Fault.UNAVAILABLE, 0);
        assertEquals(Optional.empty(), storage.plugin.findState(ref(1)));
    }
}

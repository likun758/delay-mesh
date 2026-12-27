// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.testsupport;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.delaymesh.spi.MessageRef;
import com.delaymesh.spi.MessageStatus;
import com.delaymesh.spi.PluginContext;
import com.delaymesh.spi.storage.CreateCommand;
import com.delaymesh.spi.storage.ScheduleEntry;
import com.delaymesh.spi.storage.StaleEpochException;
import com.delaymesh.spi.storage.StorageException;
import com.delaymesh.spi.storage.StorageTimeoutException;
import com.delaymesh.spi.storage.StorageUnavailableException;
import com.delaymesh.spi.storage.TimeRange;
import com.delaymesh.spi.storage.TimeWheelMeta;
import com.delaymesh.testsupport.InMemoryStoragePlugin.Fault;
import com.delaymesh.testsupport.InMemoryStoragePlugin.Operation;
import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

/** What the in-memory storage has in addition to the contract: failures and its settings. */
class InMemoryStoragePluginFaultTest {

    private static final MessageRef REF = MessageRef.of("1", 1);

    private final InMemoryStoragePlugin storage = new InMemoryStoragePlugin();

    private record Context(String clusterName, Map<String, String> config, Clock clock)
            implements PluginContext {}

    private static Context context(Map<String, String> config) {
        return new Context("test", config, new MutableClock(Instant.EPOCH));
    }

    @BeforeEach
    void createMessage() {
        storage.init(context(Map.of()));
        storage.saveTimeWheel(new TimeWheelMeta("1", "tw1-0"), 2);
        storage.takeOver("1", 1);
        storage.create(
                new CreateCommand(REF, "test", "{}", "d", new byte[0], null, 0, 5, null, null), 1);
    }

    private MessageStatus status() {
        return storage.findState(REF).orElseThrow().status();
    }

    @ParameterizedTest
    @EnumSource(Fault.class)
    void failsOnceAndThenWorksAgain(Fault fault) {
        storage.failNext(Operation.CANCEL, fault, 1);
        Class<? extends StorageException> expected =
                fault == Fault.UNAVAILABLE
                        ? StorageUnavailableException.class
                        : StorageTimeoutException.class;
        assertThrows(expected, () -> storage.cancel(REF, 1));
        assertEquals(
                fault == Fault.TIMEOUT_APPLIED ? MessageStatus.CANCELLED : MessageStatus.PENDING,
                status());
        assertDoesNotThrow(() -> storage.cancel(REF, 1));
        assertEquals(MessageStatus.CANCELLED, status());
    }

    @Test
    void failsAsOftenAsTheLastSettingSays() {
        storage.failNext(Operation.LOAD_META, Fault.TIMEOUT_NOT_APPLIED, 9);
        storage.failNext(Operation.LOAD_META, Fault.UNAVAILABLE, 2);
        assertThrows(StorageUnavailableException.class, storage::loadMeta);
        assertThrows(StorageUnavailableException.class, storage::loadMeta);
        assertDoesNotThrow(storage::loadMeta);

        storage.failNext(Operation.LOAD_META, Fault.UNAVAILABLE, 2);
        storage.failNext(Operation.LOAD_META, Fault.UNAVAILABLE, 0);
        assertDoesNotThrow(storage::loadMeta);
        assertThrows(
                IllegalArgumentException.class,
                () -> storage.failNext(Operation.LOAD_META, Fault.UNAVAILABLE, -1));
    }

    @Test
    void aTimeoutHidesTheRejectionOfAWrite() {
        storage.takeOver("1", 2);
        storage.failNext(Operation.CANCEL, Fault.TIMEOUT_APPLIED, 1);
        StorageTimeoutException e =
                assertThrows(StorageTimeoutException.class, () -> storage.cancel(REF, 1));
        assertInstanceOf(StaleEpochException.class, e.getCause());
        assertEquals(MessageStatus.PENDING, status());
    }

    @ParameterizedTest
    @EnumSource(Fault.class)
    void aFailedScanOnlyPassesMessagesIfItWasExecuted(Fault fault) {
        List<ScheduleEntry> entries = new ArrayList<>();
        storage.failNext(Operation.SCAN_PENDING, fault, 1);
        assertThrows(
                StorageException.class,
                () -> storage.scanPending("1", new TimeRange(0, 10), entries::add));
        assertEquals(
                fault == Fault.TIMEOUT_APPLIED ? List.of(new ScheduleEntry("1-1", 5)) : List.of(),
                entries);
    }

    @ParameterizedTest
    @ValueSource(strings = {"0", "-1", "", "7d"})
    void rejectsAnInvalidRetention(String retention) {
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        new InMemoryStoragePlugin()
                                .init(context(Map.of("status-retention", retention))));
    }

    @Test
    void keepsFinishedMessagesForSevenDaysByDefault() {
        MutableClock clock = new MutableClock(Instant.EPOCH);
        storage.init(new Context("test", Map.of(), clock));
        storage.cancel(REF, 1);
        clock.set(Instant.parse("1970-01-08T00:00:00Z"));
        assertEquals(MessageStatus.CANCELLED, status());
        clock.set(Instant.parse("1970-01-08T00:00:00.001Z"));
        assertEquals(Optional.empty(), storage.findState(REF));
    }
}

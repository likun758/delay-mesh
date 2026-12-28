// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.server;

import static org.junit.jupiter.api.Assertions.assertEquals;

import com.delaymesh.testsupport.InMemoryStoragePlugin;
import com.delaymesh.testsupport.InMemoryStoragePlugin.Fault;
import com.delaymesh.testsupport.InMemoryStoragePlugin.Operation;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

class StorageMonitorTest {
    private final InMemoryStoragePlugin storage = new InMemoryStoragePlugin();
    private final StorageMonitor monitor = new StorageMonitor(storage);
    private final List<Boolean> reported = new ArrayList<>();

    @AfterEach
    void close() {
        monitor.close();
    }

    private void check(int times) {
        for (int i = 0; i < times; i++) {
            monitor.check(reported::add);
        }
    }

    @Test
    void reportsChanges() {
        check(2);
        assertEquals(List.of(true), reported);
        storage.failNext(Operation.LOAD_META, Fault.UNAVAILABLE, 3);
        check(1);
        assertEquals(List.of(true), reported);
        check(2);
        assertEquals(List.of(true, false), reported);
        check(1);
        assertEquals(List.of(true, false, true), reported);
    }

    @Test
    void oneFailureIsNotEnough() {
        check(1);
        storage.failNext(Operation.LOAD_META, Fault.UNAVAILABLE, 1);
        check(2);
        storage.failNext(Operation.LOAD_META, Fault.TIMEOUT_NOT_APPLIED, 1);
        check(2);
        assertEquals(List.of(true), reported);
    }

    @Test
    void reportsAStorageThatWasNeverAvailable() {
        storage.failNext(Operation.LOAD_META, Fault.UNAVAILABLE, 2);
        check(2);
        assertEquals(List.of(false), reported);
    }
}

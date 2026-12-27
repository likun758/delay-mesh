// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster.etcd;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.List;
import org.junit.jupiter.api.Test;

class InMemoryEtcdStoreTest extends EtcdStoreContract {
    private static final List<Write> WRITE = List.of(new Write.Put("x", "1", 0));

    private final InMemoryEtcd etcd = new InMemoryEtcd();

    @Override
    EtcdStore open() {
        return etcd.open();
    }

    @Test
    void anInterruptionAffectsOneStore() throws Exception {
        try (InMemoryEtcdStore store = etcd.open();
                InMemoryEtcdStore other = etcd.open()) {
            RecordingWatchHandler handler = new RecordingWatchHandler();
            store.watch(2, handler);
            store.setConnected(false);
            assertEquals(RecordingWatchHandler.Call.END, handler.next());
            assertThrows(EtcdUnavailableException.class, store::readAll);
            other.commit(List.of(new Condition.Absent("x")), WRITE);
            store.setConnected(true);
            assertEquals("1", store.readAll().entries().get("x").value());
        }
    }

    @Test
    void aLostResponseDoesNotUndoTheWrite() {
        try (InMemoryEtcdStore store = etcd.open()) {
            store.loseNextResponse();
            assertThrows(
                    EtcdTimeoutException.class,
                    () -> store.commit(List.of(new Condition.Absent("x")), WRITE));
            assertEquals("1", store.readAll().entries().get("x").value());
        }
    }
}

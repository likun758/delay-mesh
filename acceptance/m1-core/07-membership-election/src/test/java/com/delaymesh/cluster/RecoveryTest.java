// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.delaymesh.cluster.Cluster.Node;
import com.delaymesh.cluster.etcd.TimeWheelRecord;
import com.delaymesh.spi.storage.StoragePlugin;
import com.delaymesh.spi.storage.TimeWheelMeta;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/** Check 8: ETCD or Redis has lost the time wheels, or a part of them. */
class RecoveryTest {
    private final Cluster cluster = new Cluster();

    @AfterEach
    void close() {
        cluster.close();
    }

    private void runOnce() {
        cluster.start("a");
        cluster.waitUntilRunning();
        cluster.stopNodes();
    }

    private Map<String, String> tags() {
        Map<String, String> tags = new TreeMap<>();
        cluster.storage.loadMeta().timeWheels().forEach(t -> tags.put(t.twId(), t.hashTag()));
        return tags;
    }

    private void checkTags(Map<String, String> expected) {
        Map<String, String> found = new TreeMap<>();
        cluster.wheels().forEach((id, wheel) -> found.put(id, wheel.hashTag()));
        assertEquals(expected, found);
        assertEquals(expected, tags());
    }

    @Test
    void restoresEverythingFromTheStorage() {
        runOnce();
        cluster.wheels().keySet().forEach(id -> cluster.storage.takeOver(id, 7));
        Map<String, String> tags = tags();
        cluster.loseHistory();
        cluster.start("b");
        cluster.waitUntilRunning();
        checkTags(tags);
        cluster.wheels().values().forEach(wheel -> assertTrue(wheel.epoch() > 7));
        assertEquals(5, cluster.nextNumber());
        assertEquals(4, cluster.ring().twIds().size());
    }

    /** More than fit into one transaction. */
    @Test
    void restoresManyTimeWheels() {
        for (int i = 1; i <= 256; i++) {
            cluster.storage.saveTimeWheel(new TimeWheelMeta("" + i, "tw" + i + "-0"), 300);
        }
        cluster.start("a");
        cluster.waitUntilRunning();
        assertEquals(256, cluster.wheels().size());
        assertEquals(256, cluster.ring().twIds().size());
        assertEquals(300, cluster.nextNumber());
    }

    /** Messages must be available again before all time wheels have a Leader. */
    @Test
    void restoredTimeWheelsJoinTheRingAtOnce() {
        cluster.storage.saveTimeWheel(new TimeWheelMeta("3", "tw3-0"), 4);
        Node node = cluster.node("a");
        node.module.membership().start();
        node.module.controller().start();
        Waiting.until(Cluster.LIMIT, () -> cluster.ring().version() == 1, "published");
        assertEquals(Set.of("3"), Set.copyOf(cluster.ring().twIds()));
        node.module.membership().updateStatus(com.delaymesh.cluster.etcd.NodeStatus.READY);
        cluster.waitUntilRunning();
        assertEquals(4, cluster.nextNumber());
    }

    @Test
    void anOldBackupDoesNotBringBackOldEpochs() {
        runOnce();
        Map<String, String> tags = tags();
        tags.keySet().forEach(id -> cluster.storage.takeOver(id, 9));
        cluster.storage.saveTimeWheel(new TimeWheelMeta("5", "tw5-1"), 6);
        cluster.storage.takeOver("5", 3);
        tags.put("5", "tw5-1");
        cluster.start("a");
        cluster.waitUntilRunning();
        checkTags(tags);
        cluster.wheels().forEach((id, w) -> assertTrue(w.epoch() > (id.equals("5") ? 3 : 9), id));
        assertEquals(6, cluster.nextNumber());
        assertEquals(5, cluster.ring().twIds().size());
        assertEquals(2, cluster.ring().version());
    }

    @Test
    void restoresTheMetadataInTheStorage() {
        runOnce();
        Map<String, String> tags = tags();
        cluster.storage.deleteTimeWheel("2");
        cluster.start("a");
        cluster.waitUntilRunning();
        Waiting.until(Cluster.LIMIT, () -> tags().size() == 4, "saved again");
        checkTags(tags);
        assertEquals(1, cluster.ring().version());
    }

    /** It is being deleted, which iteration 11 completes. */
    @Test
    void doesNotRestoreAClosedTimeWheel() {
        cluster.storage.saveTimeWheel(new TimeWheelMeta("1", "tw1-0"), 3);
        cluster.storage.saveTimeWheel(new TimeWheelMeta("2", "tw2-0"), 3);
        cluster.storage.takeOver("2", StoragePlugin.CLOSED_EPOCH);
        cluster.start("a");
        cluster.waitUntilRunning();
        Map<String, TimeWheelRecord> wheels = cluster.wheels();
        assertEquals(Set.of("1"), wheels.keySet());
        assertEquals(3, cluster.nextNumber());
    }
}

// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.delaymesh.cluster.Cluster.Node;
import com.delaymesh.cluster.etcd.NodeStatus;
import com.delaymesh.cluster.etcd.TimeWheelRecord;
import com.delaymesh.cluster.etcd.TimeWheelStatus;
import com.delaymesh.common.TimeWheelLifecycle;
import com.delaymesh.spi.storage.StoragePlugin;
import com.delaymesh.spi.storage.TimeWheelMeta;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

/** Checks 8, 14 and 15: ETCD or Redis has lost the time wheels, or a part of them. */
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
        node.module.membership().updateStatus(NodeStatus.READY);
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

    /** Check 14. Only a person can repair it, and until then the others need a Leader. */
    @ParameterizedTest
    @CsvSource({
        "timewheels/1, false",
        "timewheels/1, true",
        "config/next_tw_id, false",
        "config/next_tw_id, true",
        "ring, false",
        "ring, true"
    })
    void unreadableContentAffectsNothingElse(String key, boolean hasSeenIt) {
        Node a = cluster.start("a");
        cluster.waitUntilRunning();
        Node b = hasSeenIt ? cluster.start("b") : null;
        if (hasSeenIt) {
            Waiting.until(
                    Cluster.LIMIT,
                    () -> Etcd.read(cluster.prefix + "nodes/").size() == 2,
                    "b is registered");
        } else {
            a.close();
        }
        String valid = damage(key);
        a.close();
        Node node = hasSeenIt ? b : cluster.start("b");
        Set<String> others =
                key.equals("timewheels/1") ? Set.of("2", "3", "4") : Set.of("1", "2", "3", "4");
        Waiting.until(Cluster.LIMIT, () -> runningOn("b").equals(others), "the others are running");
        // It is read again every 5 seconds.
        Waiting.sleep(6_000);
        assertEquals("{", Etcd.read(cluster.prefix).get(key), "is overwritten");
        assertEquals(4, Etcd.read(cluster.prefix + "timewheels/").size());
        assertEquals(others, runningOn("b"));
        others.forEach(id -> assertTrue(node.events.contains("+" + id + "@2"), id));

        Etcd.put(cluster.prefix + key, valid);
        cluster.waitUntilRunning();
        assertEquals(Set.of("1", "2", "3", "4"), runningOn("b"));
        cluster.wheels().forEach((id, wheel) -> assertEquals(2, wheel.epoch(), id));
        assertEquals(5, cluster.nextNumber());
        assertEquals(1, cluster.ring().version());
    }

    /** Returns what was there. */
    private String damage(String key) {
        String valid = Etcd.read(cluster.prefix).get(key);
        Etcd.put(cluster.prefix + key, "{");
        return valid;
    }

    /** The storage knows time wheel 5, which ETCD does not. */
    @Test
    void anUnreadableTimeWheelStaysInTheRing() {
        runOnce();
        String valid = damage("timewheels/1");
        cluster.storage.saveTimeWheel(new TimeWheelMeta("5", "tw5-0"), 6);
        cluster.start("b");
        Waiting.until(Cluster.LIMIT, () -> runningOn("b").size() == 4, "the others are running");
        assertEquals(2, cluster.ring().version());
        assertEquals(Set.of("1", "2", "3", "4", "5"), Set.copyOf(cluster.ring().twIds()));
        Etcd.put(cluster.prefix + "timewheels/1", valid);
        cluster.waitUntilRunning();
        assertEquals(2, cluster.ring().version());
    }

    @Test
    void restoresTimeWheelsWithoutTheNextNumber() {
        runOnce();
        String valid = damage("config/next_tw_id");
        cluster.storage.saveTimeWheel(new TimeWheelMeta("5", "tw5-0"), 6);
        cluster.start("b");
        Waiting.until(Cluster.LIMIT, () -> runningOn("b").size() == 5, "all are running");
        assertEquals(5, cluster.ring().twIds().size());
        Etcd.put(cluster.prefix + "config/next_tw_id", valid);
        Waiting.until(Cluster.LIMIT, () -> cluster.nextNumber() == 6, "the number is raised");
    }

    @Test
    void restoresTimeWheelsOnlyWithTheRing() {
        runOnce();
        String valid = damage("ring");
        cluster.storage.saveTimeWheel(new TimeWheelMeta("5", "tw5-0"), 6);
        cluster.start("b");
        Waiting.until(Cluster.LIMIT, () -> runningOn("b").size() == 4, "the others are running");
        Waiting.sleep(6_000);
        assertEquals(4, cluster.wheels().size());
        Etcd.put(cluster.prefix + "ring", valid);
        Waiting.until(Cluster.LIMIT, () -> runningOn("b").size() == 5, "all are running");
        assertEquals(2, cluster.ring().version());
        assertEquals(5, cluster.ring().twIds().size());
    }

    /** Even if the storage knows nothing, they are not a reason to create others. */
    @Test
    void unreadableTimeWheelsAreNotReplacedByNewOnes() {
        runOnce();
        Set<String> ids = Set.of("1", "2", "3", "4");
        ids.forEach(id -> damage("timewheels/" + id));
        ids.forEach(cluster.storage::deleteTimeWheel);
        Node node = cluster.start("b");
        Waiting.until(Cluster.LIMIT, node::active, "b is the Controller");
        Waiting.sleep(7_000);
        assertEquals(ids, Etcd.read(cluster.prefix + "timewheels/").keySet());
        assertEquals(5, cluster.nextNumber());
        assertEquals(1, cluster.ring().version());
    }

    /** The Controller has ended while the first time wheels were created. */
    @Test
    void anUnreadableTimeWheelDoesNotKeepTheOthersOutOfTheRing() {
        for (int i = 1; i <= 4; i++) {
            TimeWheelRecord wheel =
                    new TimeWheelRecord(
                            null,
                            null,
                            null,
                            "tw" + i + "-0",
                            0,
                            TimeWheelStatus.UNASSIGNED,
                            null,
                            TimeWheelLifecycle.CREATING,
                            Map.of());
            Etcd.put(cluster.prefix + "timewheels/" + i, wheel.toJson());
            cluster.storage.saveTimeWheel(new TimeWheelMeta("" + i, "tw" + i + "-0"), 5);
        }
        Etcd.put(cluster.prefix + "config/next_tw_id", "5");
        String valid = damage("timewheels/1");
        cluster.start("a");
        Waiting.until(Cluster.LIMIT, () -> cluster.ring().version() == 1, "published");
        assertEquals(Set.of("2", "3", "4"), Set.copyOf(cluster.ring().twIds()));
        Etcd.put(cluster.prefix + "timewheels/1", valid);
        cluster.waitUntilRunning();
        assertEquals(2, cluster.ring().version());
        assertEquals(4, cluster.ring().twIds().size());
    }

    /** The Controller has already seen the valid content, and wants to publish all of them. */
    @Test
    void damageDuringATermDoesNotKeepTheOthersOutOfTheRing() {
        Node a = cluster.node("a");
        AtomicReference<String> valid = new AtomicReference<>();
        a.store.before =
                commit -> {
                    if (commit.changes("ring") && valid.get() == null) {
                        valid.set(damage("timewheels/1"));
                    }
                };
        a.start();
        Waiting.until(Cluster.LIMIT, () -> cluster.ring().version() == 1, "published");
        assertEquals(Set.of("2", "3", "4"), Set.copyOf(cluster.ring().twIds()));
        Etcd.put(cluster.prefix + "timewheels/1", valid.get());
        cluster.waitUntilRunning();
        Waiting.until(Cluster.LIMIT, () -> cluster.ring().version() == 2, "published again");
        assertEquals(4, cluster.ring().twIds().size());
    }

    /** A failover of the others needs only ETCD. */
    @Test
    void readingItAgainDoesNotMakeAFailoverDependOnTheStorage() {
        runOnce();
        String valid = damage("timewheels/1");
        Node a = cluster.node("a");
        a.module.membership().start();
        a.module.controller().start();
        Waiting.until(Cluster.LIMIT, a::active, "a is the Controller");
        Node b = cluster.start("b");
        Waiting.until(Cluster.LIMIT, () -> runningOn("b").size() == 3, "the others are running");
        a.module.membership().updateStatus(NodeStatus.READY);
        cluster.faulty.down = true;
        try {
            Etcd.put(cluster.prefix + "timewheels/1", valid);
            // Long enough to fail at least once.
            Waiting.sleep(6_000);
            assertEquals(valid, Etcd.read(cluster.prefix).get("timewheels/1"), "not compared");
            b.crash();
            Set<String> others = Set.of("2", "3", "4");
            // The old record of time wheel 1 names a former process with the same name.
            Waiting.until(
                    Cluster.LIMIT, () -> runningOn("a").containsAll(others), "a has taken over");
        } finally {
            cluster.faulty.down = false;
        }
        cluster.waitUntilRunning();
        assertEquals(2, cluster.wheels().get("1").epoch());
    }

    /** The time wheels that run on a node, without those that cannot be read. */
    private Set<String> runningOn(String node) {
        Set<String> running = new TreeSet<>();
        Etcd.read(cluster.prefix + "timewheels/")
                .forEach((id, json) -> {
                    if (!json.equals("{")) {
                        TimeWheelRecord wheel = TimeWheelRecord.parse(json);
                        if (wheel.status() == TimeWheelStatus.RUNNING
                                && node.equals(wheel.leader())) {
                            running.add(id);
                        }
                    }
                });
        return running;
    }

    /** It was compared with the storage before it could be read. */
    @Test
    void anUnreadableEpochThatIsTooOldIsNotReused() {
        runOnce();
        String valid = Etcd.read(cluster.prefix).get("timewheels/1");
        cluster.storage.takeOver("1", 9);
        Etcd.put(cluster.prefix + "timewheels/1", "{");
        cluster.start("b");
        Waiting.until(Cluster.LIMIT, () -> runningOn("b").size() == 3, "the others are running");
        Etcd.put(cluster.prefix + "timewheels/1", valid);
        cluster.waitUntilRunning();
        assertTrue(cluster.wheels().get("1").epoch() > 9, () -> "" + cluster.wheels());
    }

    /** Check 15. The storage still knows them. */
    @Test
    void lostTimeWheelsAreNotReplacedByNewOnes() {
        Node first = cluster.start("a");
        cluster.waitUntilRunning();
        Map<String, String> tags = tags();
        tags.keySet().forEach(id -> cluster.storage.takeOver(id, 1));
        Etcd.deleteAll(cluster.prefix + "timewheels/");
        // Everything is checked every 5 seconds.
        Waiting.sleep(7_000);
        assertTrue(first.active());
        assertEquals(Map.of(), cluster.wheels());
        assertEquals(tags, tags());
        assertEquals(5, cluster.nextNumber());
        cluster.stopNodes();
        cluster.start("b");
        cluster.waitUntilRunning();
        checkTags(tags);
        cluster.wheels().forEach((id, wheel) -> assertEquals(2, wheel.epoch(), id));
    }
}

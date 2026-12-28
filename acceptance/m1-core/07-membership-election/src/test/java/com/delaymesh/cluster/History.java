// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.delaymesh.cluster.etcd.RingRecord;
import com.delaymesh.cluster.etcd.TimeWheelRecord;
import com.delaymesh.cluster.etcd.TimeWheelStatus;
import com.delaymesh.common.TimeWheelLifecycle;
import io.etcd.jetcd.Watch;
import io.etcd.jetcd.watch.WatchEvent;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.CopyOnWriteArrayList;

/** Replays everything that has been written, and checks section 6.3 of the spec after each step. */
final class History {
    private record Change(long revision, String key, String value) {}

    private static final String WHEELS = "timewheels/";

    private History() {}

    static void check(String prefix, long from) {
        String end = prefix + "end-of-test";
        Etcd.put(end, "");
        List<Change> changes = new CopyOnWriteArrayList<>();
        try (Watch.Watcher watcher =
                Etcd.watch(prefix, from, response -> read(response.getEvents(), prefix, changes))) {
            Objects.requireNonNull(watcher);
            Waiting.until(
                    Duration.ofSeconds(20),
                    () -> changes.stream().anyMatch(change -> change.key.equals("end-of-test")),
                    "the history is complete");
        }
        Map<Long, List<Change>> revisions = new TreeMap<>();
        changes.forEach(change ->
                revisions
                        .computeIfAbsent(change.revision, r -> new CopyOnWriteArrayList<>())
                        .add(change));
        Map<String, TimeWheelRecord> wheels = new TreeMap<>();
        RingRecord ring = new RingRecord(0, List.of());
        Map<String, String> valid = new TreeMap<>();
        Set<String> damaged = new TreeSet<>();
        for (List<Change> transaction : revisions.values()) {
            for (Change change : transaction) {
                String description = change.toString();
                if ("{".equals(change.value)) {
                    // A test has damaged it, and only the test may repair it.
                    damaged.add(change.key);
                    continue;
                }
                if (damaged.remove(change.key)) {
                    assertEquals(valid.get(change.key), change.value, description);
                    continue;
                }
                if (change.value != null) {
                    valid.put(change.key, change.value);
                }
                if (change.key.equals("ring") && change.value != null) {
                    RingRecord next = RingRecord.parse(change.value);
                    assertEquals(ring.version() + 1, next.version(), description);
                    ring = next;
                } else if (change.key.startsWith(WHEELS) && change.value != null) {
                    TimeWheelRecord next = TimeWheelRecord.parse(change.value);
                    TimeWheelRecord last = wheels.put(change.key, next);
                    checkChange(last, next, description);
                }
            }
            List<String> active =
                    wheels.entrySet().stream()
                            .filter(e -> e.getValue().lifecycle() == TimeWheelLifecycle.ACTIVE)
                            .map(e -> e.getKey().substring(WHEELS.length()))
                            .sorted()
                            .toList();
            assertEquals(active, ring.twIds().stream().sorted().toList(), transaction.toString());
        }
    }

    private static void checkChange(TimeWheelRecord last, TimeWheelRecord next, String text) {
        if (last == null) {
            return;
        }
        assertEquals(last.hashTag(), next.hashTag(), text);
        assertTrue(next.epoch() >= last.epoch(), text);
        boolean sameLeader =
                Objects.equals(last.leader(), next.leader())
                        && Objects.equals(last.leaderInstance(), next.leaderInstance());
        if (next.leader() != null && !sameLeader) {
            assertTrue(next.epoch() > last.epoch(), text);
            assertEquals(TimeWheelStatus.SWITCHING, next.status(), text);
        }
        if (last.lifecycle() == TimeWheelLifecycle.CREATING
                && next.lifecycle() == TimeWheelLifecycle.ACTIVE) {
            assertEquals(TimeWheelStatus.RUNNING, last.status(), text);
        }
    }

    private static void read(List<WatchEvent> events, String prefix, List<Change> changes) {
        for (WatchEvent event : events) {
            boolean put = event.getEventType() == WatchEvent.EventType.PUT;
            changes.add(
                    new Change(
                            event.getKeyValue().getModRevision(),
                            event.getKeyValue().getKey().toString(UTF_8).substring(prefix.length()),
                            put ? event.getKeyValue().getValue().toString(UTF_8) : null));
        }
    }
}

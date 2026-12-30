// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.balancing;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.delaymesh.acceptance.balancing.Cluster.Node;
import com.delaymesh.cluster.etcd.NodeStatus;
import com.delaymesh.common.ClusterSnapshot;
import com.delaymesh.common.NodeCountMismatchException;
import com.delaymesh.common.NotControllerException;
import com.delaymesh.common.TimeWheelLifecycle;
import com.delaymesh.spi.MessageRef;
import com.delaymesh.spi.storage.StaleEpochException;
import java.time.Duration;
import java.util.List;
import java.util.Set;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/** Sections 4.5, 4.6 and 5 of the spec: fewer time wheels, and what an administrator can see. */
class ShrinkTest {
    /** Two checks once a minute, and the 10 seconds between them. */
    private static final Duration DELETED = Duration.ofSeconds(150);

    private final Cluster cluster = new Cluster();

    @AfterEach
    void close() {
        cluster.close();
    }

    @Test
    void theOnesWithTheFewestMessagesAreRetiredAndDeleted() throws Exception {
        cluster.prepare(12);
        Node a = cluster.start("a");
        cluster.untilActive(12, Cluster.LIMIT);
        Set<String> empty = Set.of("2", "5", "12");
        for (int i = 1; i <= 12; i++) {
            for (int j = 1; j <= (i == 3 ? 1 : 2) && !empty.contains("" + i); j++) {
                cluster.create("" + i, j, Duration.ofHours(1));
            }
        }
        // Among equal ones those with the greater numbers go first.
        List<String> chosen = cluster.controller().admin().shrink(1);
        assertEquals(List.of("2", "3", "5", "8", "9", "10", "11", "12"), chosen);
        assertEquals(Set.copyOf(chosen), cluster.in(TimeWheelLifecycle.RETIRING));
        assertEquals(Set.of("1", "4", "6", "7"), Set.copyOf(cluster.ring().twIds()));
        assertEquals(2, cluster.ring().version());
        assertEquals(List.of(), cluster.controller().admin().shrink(1));

        cluster.until(DELETED, wheels -> wheels.keySet().stream().noneMatch(empty::contains));
        // Those with messages stay.
        assertEquals(Set.of("3", "8", "9", "10", "11"), cluster.in(TimeWheelLifecycle.RETIRING));
        Waiting.until(
                Cluster.LIMIT,
                () -> cluster.storage.loadMeta().timeWheels().size() == 9,
                () -> "the storage has " + cluster.storage.loadMeta());
        cluster.check();
        assertEquals(13, cluster.nextNumber());
        assertEquals(2, cluster.ring().version());
        for (String id : empty) {
            assertTrue(a.events.contains("-" + id + "@1"), () -> id + " in " + a.events);
            assertThrows(
                    StaleEpochException.class,
                    () -> cluster.storage.takeOver(id, 1_000),
                    "time wheel " + id + " can still be used");
        }
    }

    /** One that is created before the Leader knows that the time wheel is being deleted. */
    @Test
    void aLateMessageIsNotLost() throws Exception {
        cluster.prepare(5);
        Node a = cluster.start("a");
        cluster.untilActive(5, Cluster.LIMIT);
        a.admin().shrink(1);
        cluster.until(
                Cluster.LIMIT,
                wheels -> wheels.get("5").lifecycle() == TimeWheelLifecycle.DELETING);
        Waiting.sleep(5_000);
        MessageRef late = cluster.create("5", 1, Duration.ofHours(1));
        Waiting.sleep(15_000);
        assertTrue(cluster.storage.findState(late).isPresent());
        assertFalse(a.events.contains("-5@" + cluster.wheels().get("5").epoch()));
        cluster.storage.cancel(late, cluster.storage.currentEpoch("5"));
    }

    @Test
    void refusesWhatDoesNotMatchTheCluster() throws Exception {
        cluster.prepare(12);
        Node a = cluster.start("a");
        Node b = cluster.start("b");
        cluster.untilActive(12, Cluster.LIMIT);
        assertEquals(cluster.controller(), a);
        NotControllerException other =
                assertThrows(NotControllerException.class, () -> b.admin().shrink(2));
        assertEquals("a", other.controller().orElseThrow().nodeId());
        assertEquals(
                2,
                assertThrows(NodeCountMismatchException.class, () -> a.admin().shrink(1)).actual());
        assertEquals(
                2,
                assertThrows(NodeCountMismatchException.class, () -> a.admin().shrink(3)).actual());
        b.module.membership().updateStatus(NodeStatus.NOT_READY);
        Waiting.until(
                Cluster.LIMIT,
                () ->
                        a.admin().snapshot().nodes().stream()
                                .anyMatch(node -> node.status().equals("not_ready")),
                () -> "" + a.admin().snapshot());
        // It might be back soon, whatever number is given. A check that has already begun may still
        // compare with the state before.
        Waiting.until(
                Cluster.LIMIT,
                () ->
                        assertThrows(NodeCountMismatchException.class, () -> a.admin().shrink(1))
                                        .actual()
                                == 1,
                () -> "" + a.admin().snapshot());
        assertThrows(NodeCountMismatchException.class, () -> a.admin().shrink(2));
        assertEquals(12, cluster.in(TimeWheelLifecycle.ACTIVE).size());
        assertEquals(1, cluster.ring().version());
    }

    @Test
    void everyNodeShowsTheSame() {
        cluster.prepare(11);
        Node a = cluster.start("a");
        Node b = cluster.start("b");
        cluster.untilActive(11, Cluster.LIMIT);
        long before = System.currentTimeMillis();
        for (Node node : List.of(a, b)) {
            Waiting.until(
                    Cluster.LIMIT,
                    () ->
                            node.admin().snapshot().timeWheels().stream()
                                    .allMatch(wheel ->
                                            wheel.status().equals("running")
                                                    && wheel.follower().isPresent()),
                    () -> "" + node.admin().snapshot());
            ClusterSnapshot snapshot = node.admin().snapshot();
            assertTrue(snapshot.connected());
            assertTrue(snapshot.updatedAt() >= before);
            assertEquals("a", snapshot.controller().orElseThrow());
            assertEquals(
                    List.of("a", "b"),
                    snapshot.nodes().stream().map(view -> view.endpoint().nodeId()).toList());
            assertEquals(
                    List.of("1", "2", "3", "4", "5", "6", "7", "8", "9", "10", "11"),
                    snapshot.timeWheels().stream()
                            .map(ClusterSnapshot.TimeWheelView::twId)
                            .toList());
            assertEquals(11, snapshot.nodes().stream().mapToInt(view -> view.leaders()).sum());
            assertEquals(11, snapshot.nodes().stream().mapToInt(view -> view.followers()).sum());
            snapshot.nodes().forEach(view -> assertEquals("ready", view.status()));
        }
        b.cut();
        Waiting.until(
                Cluster.LIMIT,
                () -> !b.admin().snapshot().connected(),
                () -> "b is still connected");
        long since = b.admin().snapshot().updatedAt();
        Waiting.sleep(1_500);
        assertEquals(since, b.admin().snapshot().updatedAt());
        assertEquals(11, b.admin().snapshot().timeWheels().size());
        b.connect();
    }
}

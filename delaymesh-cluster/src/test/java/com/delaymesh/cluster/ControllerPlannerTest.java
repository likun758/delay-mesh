// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster;

import static com.delaymesh.cluster.PlannerFixture.timeWheel;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

import com.delaymesh.cluster.etcd.EtcdKeys;
import com.delaymesh.cluster.etcd.NodeStatus;
import com.delaymesh.cluster.etcd.RingRecord;
import com.delaymesh.cluster.etcd.TimeWheelRecord;
import com.delaymesh.cluster.etcd.TimeWheelStatus;
import com.delaymesh.common.SwitchReason;
import com.delaymesh.common.TimeWheelLifecycle;
import com.delaymesh.spi.storage.StoragePlugin;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;

class ControllerPlannerTest {
    private final PlannerFixture etcd = new PlannerFixture();
    private final ControllerPlanner planner = new ControllerPlanner(3);

    private static StoredTimeWheels stored(String... twIds) {
        Map<String, String> tags =
                Stream.of(twIds).collect(Collectors.toMap(id -> id, id -> "tag"));
        return new StoredTimeWheels(tags, Map.of(), 1);
    }

    private List<Change> plan(StoredTimeWheels stored) {
        return plan(TermMetadata.EMPTY.withStored(stored));
    }

    private List<Change> plan(TermMetadata metadata) {
        return planner.plan(etcd.state(), metadata, PlannerFixture.NO_PROGRESS);
    }

    @Test
    void createsTheFirstTimeWheelsForAReadyNode() {
        etcd.node("a", NodeStatus.STARTING);
        assertEquals(List.of(), plan(stored()));
        etcd.node("a", NodeStatus.READY);
        List<Change> changes = plan(stored());
        assertEquals(1, changes.size());
        etcd.execute(changes);
        assertEquals(List.of("1", "2", "3"), List.copyOf(etcd.state().timeWheels().keySet()));
        assertEquals(4, etcd.state().nextNumber().value());
        assertNull(etcd.state().ring());
        assertEquals("tw2-3", etcd.timeWheel("2").hashTag());
        assertEquals(TimeWheelLifecycle.CREATING, etcd.timeWheel("2").lifecycle());
        assertEquals(TimeWheelStatus.UNASSIGNED, etcd.timeWheel("2").status());
        assertEquals(0, etcd.timeWheel("2").epoch());
    }

    @Test
    void closedTimeWheelsDoNotCountButTheirNumbersAreNotUsedAgain() {
        etcd.node("a", NodeStatus.READY);
        etcd.timeWheel("5", timeWheel(null, null, 3, TimeWheelLifecycle.DELETING));
        etcd.nextNumber(6);
        StoredTimeWheels closed =
                new StoredTimeWheels(
                        Map.of("5", "tag"), Map.of("5", StoragePlugin.CLOSED_EPOCH), 6);
        etcd.execute(plan(closed));
        assertEquals(List.of("5", "6", "7", "8"), List.copyOf(etcd.state().timeWheels().keySet()));
        // Nobody could take over the closed one.
        assertEquals(List.of(), plan(closed));
    }

    @Test
    void onlyChoosesLeadersForTimeWheelsInTheStorage() {
        etcd.node("a", NodeStatus.READY);
        etcd.timeWheel("1", timeWheel(null, null, 0, TimeWheelLifecycle.CREATING));
        etcd.timeWheel("2", timeWheel(null, null, 0, TimeWheelLifecycle.CREATING));
        etcd.execute(plan(stored("2")));
        assertNull(etcd.timeWheel("1").leader());
        assertEquals("a", etcd.timeWheel("2").leader());
    }

    @Test
    void replacesLeadersThatAreGoneOrHaveRestarted() {
        etcd.node("a", NodeStatus.READY);
        etcd.timeWheel("1", timeWheel("a", "a-0", 4, TimeWheelLifecycle.ACTIVE));
        etcd.timeWheel("2", timeWheel("b", "b-1", 5, TimeWheelLifecycle.RETIRING));
        etcd.timeWheel("3", timeWheel("a", "a-1", 6, TimeWheelLifecycle.ACTIVE));
        etcd.ring(1, "1", "3");
        List<Change> changes = plan(stored("1", "2", "3"));
        assertEquals(2, changes.size());
        etcd.execute(changes);
        assertEquals(
                new TimeWheelRecord(
                        "a",
                        "a-1",
                        "follower",
                        "tag",
                        5,
                        TimeWheelStatus.SWITCHING,
                        SwitchReason.FAILOVER,
                        TimeWheelLifecycle.ACTIVE,
                        Map.of("later", 1)),
                etcd.timeWheel("1"));
        assertEquals(6, etcd.timeWheel("2").epoch());
        assertEquals(6, etcd.timeWheel("3").epoch());
        assertEquals(List.of(), plan(stored("1", "2", "3")));
    }

    @Test
    void choosesTheReadyNodeWithTheFewestLeaders() {
        etcd.node("a", NodeStatus.READY);
        etcd.node("b", NodeStatus.READY);
        etcd.node("c", NodeStatus.READY);
        etcd.node("d", NodeStatus.NOT_READY);
        etcd.node("e", NodeStatus.DRAINING);
        etcd.timeWheel("1", timeWheel("a", "a-1", 1, TimeWheelLifecycle.ACTIVE));
        etcd.timeWheel("2", timeWheel("a", "a-1", 1, TimeWheelLifecycle.ACTIVE));
        etcd.timeWheel("3", timeWheel("c", "c-1", 1, TimeWheelLifecycle.ACTIVE));
        // One that is not ready keeps what it has.
        etcd.timeWheel("4", timeWheel("d", "d-1", 1, TimeWheelLifecycle.ACTIVE));
        for (String twId : List.of("5", "6", "7", "10")) {
            etcd.timeWheel(twId, timeWheel(null, null, 1, TimeWheelLifecycle.ACTIVE));
        }
        etcd.execute(plan(stored("1", "2", "3", "4", "5", "6", "7", "10")));
        assertEquals("d", etcd.timeWheel("4").leader());
        assertEquals("b", etcd.timeWheel("5").leader());
        assertEquals("b", etcd.timeWheel("6").leader());
        assertEquals("c", etcd.timeWheel("7").leader());
        assertEquals("a", etcd.timeWheel("10").leader());
    }

    @Test
    void timeWheelsWaitWhenNoNodeIsReady() {
        etcd.node("a", NodeStatus.NOT_READY);
        etcd.timeWheel("1", timeWheel("b", "b-1", 4, TimeWheelLifecycle.ACTIVE));
        etcd.execute(plan(stored("1")));
        TimeWheelRecord waiting = etcd.timeWheel("1");
        assertNull(waiting.leader());
        assertNull(waiting.leaderInstance());
        assertEquals(TimeWheelStatus.UNASSIGNED, waiting.status());
        assertEquals(4, waiting.epoch());
        assertEquals("follower", waiting.follower());
        assertEquals(List.of(), plan(stored("1")));
    }

    @Test
    void publishesNewTimeWheelsWhenAllAreRunning() {
        etcd.node("a", NodeStatus.READY);
        etcd.timeWheel("1", timeWheel("a", "a-1", 1, TimeWheelLifecycle.ACTIVE));
        etcd.ring(3, "1");
        TimeWheelRecord running = timeWheel("a", "a-1", 1, TimeWheelLifecycle.CREATING);
        etcd.timeWheel("2", running);
        etcd.timeWheel("10", running.withLeader("a", "a-1", 1, SwitchReason.FAILOVER));
        TermMetadata metadata = TermMetadata.EMPTY.withStored(stored("1", "2", "10"));
        assertEquals(Optional.empty(), planner.complete(etcd.state(), metadata));
        etcd.timeWheel("10", running);
        etcd.execute(planner.complete(etcd.state(), metadata).stream().toList());
        assertEquals(new RingRecord(4, List.of("1", "2", "10")), etcd.state().ring().value());
        assertEquals(TimeWheelLifecycle.ACTIVE, etcd.timeWheel("10").lifecycle());
        assertEquals(TimeWheelStatus.RUNNING, etcd.timeWheel("10").status());
    }

    /** It was running, but its Leader is gone: it has to be running again first. */
    @Test
    void doesNotPublishATimeWheelWithoutALeader() {
        etcd.node("a", NodeStatus.READY);
        etcd.timeWheel("1", timeWheel("b", "b-1", 1, TimeWheelLifecycle.CREATING));
        TermMetadata metadata = TermMetadata.EMPTY.withStored(stored("1"));
        assertEquals(Optional.empty(), planner.complete(etcd.state(), metadata));
        List<Change> changes = plan(metadata);
        assertEquals(1, changes.size());
        etcd.execute(changes);
        assertEquals(Optional.empty(), planner.complete(etcd.state(), metadata));
        assertEquals(TimeWheelLifecycle.CREATING, etcd.timeWheel("1").lifecycle());
        assertNull(etcd.state().ring());
    }

    /** ETCD is empty, but the cluster is not new. */
    @Test
    void doesNotCreateTimeWheelsWhenThereAreOthers() {
        etcd.node("a", NodeStatus.READY);
        assertEquals(List.of(), plan(stored("1")));
        TermMetadata empty = TermMetadata.EMPTY;
        // Lost during this term, before it was saved.
        assertEquals(List.of(), plan(new TermMetadata(empty.stored(), Map.of("1", 1L), Set.of())));
        for (String key : List.of(EtcdKeys.timeWheel("1"), EtcdKeys.NEXT_TW_ID, EtcdKeys.RING)) {
            assertEquals(List.of(), plan(empty.skippingUnreadable(etcd.unreadable(key))), key);
        }
        assertEquals(1, plan(empty).size());
    }

    /** The mirror still shows the earlier values, with a revision that is not the current one. */
    @Test
    void leavesOutTimeWheelsThatCannotBeRead() {
        etcd.node("a", NodeStatus.READY);
        etcd.node("b", NodeStatus.READY);
        etcd.timeWheel("1", timeWheel("a", "a-1", 1, TimeWheelLifecycle.ACTIVE));
        etcd.timeWheel("2", timeWheel("gone", "gone-1", 1, TimeWheelLifecycle.CREATING));
        etcd.timeWheel("3", timeWheel("b", "b-1", 1, TimeWheelLifecycle.CREATING));
        etcd.timeWheel("4", timeWheel(null, null, 1, TimeWheelLifecycle.ACTIVE));
        etcd.ring(1, "1", "4");
        ClusterState mirrored = etcd.state();
        TermMetadata metadata =
                TermMetadata.EMPTY
                        .withStored(stored("1", "2", "3", "4"))
                        .skippingUnreadable(etcd.unreadable(EtcdKeys.timeWheel("1")))
                        .skippingUnreadable(etcd.unreadable(EtcdKeys.timeWheel("2")));
        List<Change> changes = planner.plan(mirrored, metadata, PlannerFixture.NO_PROGRESS);
        assertEquals(1, changes.size());
        etcd.execute(changes);
        etcd.execute(planner.complete(mirrored, metadata).stream().toList());
        // The Leader of the first one does not count.
        assertEquals("a", etcd.timeWheel("4").leader());
        // The second one is not waited for, and the first one stays.
        assertEquals(new RingRecord(2, List.of("1", "3", "4")), etcd.state().ring().value());
    }

    @Test
    void choosesLeadersWithoutTheHashRing() {
        etcd.node("a", NodeStatus.READY);
        etcd.timeWheel("1", timeWheel("a", "a-1", 1, TimeWheelLifecycle.CREATING));
        etcd.timeWheel("2", timeWheel(null, null, 1, TimeWheelLifecycle.ACTIVE));
        TermMetadata metadata =
                TermMetadata.EMPTY
                        .withStored(stored("1", "2"))
                        .skippingUnreadable(etcd.unreadable(EtcdKeys.RING));
        etcd.execute(plan(metadata));
        assertEquals("a", etcd.timeWheel("2").leader());
        assertEquals(Optional.empty(), planner.complete(etcd.state(), metadata));
    }

    /** Otherwise the next epoch could be one that has been used already. */
    @Test
    void waitsUntilAnOldEpochHasBeenRaised() {
        etcd.node("a", NodeStatus.READY);
        etcd.timeWheel("1", timeWheel(null, null, 3, TimeWheelLifecycle.ACTIVE));
        Map<String, String> tags = Map.of("1", "tag");
        assertEquals(List.of(), plan(new StoredTimeWheels(tags, Map.of("1", 4L), 2)));
        assertEquals(1, plan(new StoredTimeWheels(tags, Map.of("1", 3L), 2)).size());
    }
}

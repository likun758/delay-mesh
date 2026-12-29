// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster;

import static com.delaymesh.cluster.PlannerFixture.timeWheel;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.delaymesh.cluster.etcd.EtcdKeys;
import com.delaymesh.cluster.etcd.RingRecord;
import com.delaymesh.cluster.etcd.TimeWheelRecord;
import com.delaymesh.cluster.etcd.TimeWheelStatus;
import com.delaymesh.common.TimeWheelLifecycle;
import com.delaymesh.spi.storage.StoragePlugin;
import com.delaymesh.spi.storage.TimeWheelMeta;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import org.junit.jupiter.api.Test;

class MetadataPlannerTest {
    private final PlannerFixture etcd = new PlannerFixture();

    /** Repairs until nothing is left to do, and returns the number of transactions. */
    private int repair(StoredTimeWheels stored) {
        return repair(TermMetadata.EMPTY.withStored(stored));
    }

    private int repair(TermMetadata metadata) {
        int count = 0;
        Optional<Change> change = MetadataPlanner.repair(etcd.state(), metadata);
        while (change.isPresent()) {
            assertTrue(change.get().conditions().size() < 128);
            etcd.execute(List.of(change.get()));
            count++;
            change = MetadataPlanner.repair(etcd.state(), metadata);
        }
        return count;
    }

    private List<TimeWheelMeta> unsaved(StoredTimeWheels stored) {
        return MetadataPlanner.unsaved(etcd.state(), TermMetadata.EMPTY.withStored(stored));
    }

    @Test
    void anEmptyClusterNeedsNothing() {
        StoredTimeWheels empty = new StoredTimeWheels(Map.of(), Map.of(), 1);
        assertEquals(0, repair(empty));
        assertEquals(List.of(), unsaved(empty));
    }

    @Test
    void equalEpochsAreNormal() {
        etcd.timeWheel("1", timeWheel("a", "a-1", 3, TimeWheelLifecycle.ACTIVE));
        etcd.nextNumber(2);
        assertEquals(0, repair(new StoredTimeWheels(Map.of("1", "tag"), Map.of("1", 3L), 2)));
    }

    @Test
    void restoresWhatEtcdHasLost() {
        etcd.timeWheel("1", timeWheel("a", "a-1", 3, TimeWheelLifecycle.ACTIVE));
        etcd.ring(2, "1");
        etcd.nextNumber(2);
        StoredTimeWheels stored =
                new StoredTimeWheels(
                        Map.of("1", "tag", "2", "tw2-3", "3", "tw3-10"),
                        Map.of("2", 7L, "3", StoragePlugin.CLOSED_EPOCH),
                        5);
        assertEquals(1, repair(stored));
        assertEquals(
                new TimeWheelRecord(
                        null,
                        null,
                        null,
                        "tw2-3",
                        7,
                        TimeWheelStatus.UNASSIGNED,
                        null,
                        TimeWheelLifecycle.ACTIVE,
                        Map.of()),
                etcd.timeWheel("2"));
        assertNull(etcd.state().timeWheels().get("3"));
        assertEquals(new RingRecord(3, List.of("1", "2")), etcd.state().ring().value());
        assertEquals(5, etcd.state().nextNumber().value());
    }

    /** ETCD was restored from an old backup. */
    @Test
    void raisesOldEpochsAndRemovesWhatIsClosed() {
        etcd.timeWheel("1", timeWheel("a", "a-1", 3, TimeWheelLifecycle.ACTIVE));
        etcd.timeWheel("2", timeWheel("a", "a-1", 3, TimeWheelLifecycle.ACTIVE));
        etcd.ring(1, "1", "2");
        etcd.nextNumber(9);
        StoredTimeWheels stored =
                new StoredTimeWheels(
                        Map.of("1", "tag", "2", "tag"),
                        Map.of("1", 4L, "2", StoragePlugin.CLOSED_EPOCH),
                        5);
        assertEquals(1, repair(stored));
        assertEquals(
                timeWheel("a", "a-1", 3, TimeWheelLifecycle.ACTIVE).withoutLeader(4),
                etcd.timeWheel("1"));
        assertEquals(Set.of("1"), etcd.state().timeWheels().keySet());
        assertEquals(new RingRecord(2, List.of("1")), etcd.state().ring().value());
        assertEquals(9, etcd.state().nextNumber().value());
    }

    /** Those that have left the ring do not have to wait until it is readable again. */
    @Test
    void anActiveTimeWheelIsOnlyRemovedTogetherWithItsPlaceInTheRing() {
        etcd.timeWheel("1", timeWheel("a", "a-1", 3, TimeWheelLifecycle.ACTIVE));
        etcd.timeWheel("2", timeWheel("a", "a-1", 3, TimeWheelLifecycle.RETIRING));
        etcd.nextNumber(3);
        StoredTimeWheels stored =
                new StoredTimeWheels(
                        Map.of("1", "tag", "2", "tag"),
                        Map.of("1", StoragePlugin.CLOSED_EPOCH, "2", StoragePlugin.CLOSED_EPOCH),
                        3);
        TermMetadata metadata =
                TermMetadata.EMPTY
                        .withStored(stored)
                        .skippingUnreadable(etcd.unreadable(EtcdKeys.RING));
        assertEquals(1, repair(metadata));
        assertEquals(Set.of("1"), etcd.state().timeWheels().keySet());
        assertEquals(Set.of("2"), metadata.leftovers(etcd.state()));
        StoredTimeWheels remaining = stored.without("2");
        assertEquals(Set.of(), metadata.withStored(remaining).leftovers(etcd.state()));
        assertTrue(remaining.isClosed("2"));
    }

    @Test
    void worksInBatches() {
        Map<String, String> tags = new HashMap<>();
        for (int i = 1; i <= 130; i++) {
            tags.put(Integer.toString(i), "tag" + i);
        }
        assertEquals(3, repair(new StoredTimeWheels(tags, Map.of(), 131)));
        assertEquals(130, etcd.state().timeWheels().size());
        assertEquals(130, etcd.state().ring().value().twIds().size());
        assertEquals(3, etcd.state().ring().value().version());
    }

    /** The records are lost, but not the ring: nobody may see one that lacks most of them. */
    @Test
    void theRingStaysCompleteWhileItsTimeWheelsAreRestored() {
        Map<String, String> tags = new HashMap<>();
        for (int i = 1; i <= 66; i++) {
            tags.put(Integer.toString(i), "tag" + i);
        }
        List<String> published = tags.keySet().stream().sorted(ClusterState.BY_NUMBER).toList();
        etcd.ring(1, published.toArray(String[]::new));
        TermMetadata metadata =
                TermMetadata.EMPTY.withStored(
                        new StoredTimeWheels(tags, Map.of("66", StoragePlugin.CLOSED_EPOCH), 67));
        etcd.execute(List.of(MetadataPlanner.repair(etcd.state(), metadata).orElseThrow()));
        assertEquals(64, etcd.state().timeWheels().size());
        // Only the closed one leaves.
        assertEquals(published.subList(0, 65), etcd.state().ring().value().twIds());
        assertEquals(1, repair(metadata));
        assertEquals(65, etcd.state().timeWheels().size());
        assertEquals(published.subList(0, 65), etcd.state().ring().value().twIds());
    }

    @Test
    void findsWhatTheStorageLacks() {
        etcd.timeWheel("1", timeWheel(null, null, 0, TimeWheelLifecycle.ACTIVE));
        etcd.timeWheel("2", timeWheel(null, null, 0, TimeWheelLifecycle.CREATING));
        etcd.nextNumber(4);
        StoredTimeWheels stored = new StoredTimeWheels(Map.of("1", "tag"), Map.of(), 2);
        TimeWheelMeta missing = new TimeWheelMeta("2", "tag");
        assertEquals(List.of(missing), unsaved(stored));
        assertEquals(List.of(), unsaved(stored.with(missing, 4, 0)));
        // The next number can only be saved together with a time wheel.
        assertEquals(List.of(new TimeWheelMeta("1", "tag")), unsaved(stored.with(missing, 3, 0)));
    }

    /** Time wheel 1 is in ETCD with an old epoch, 2 is missing. */
    private TermMetadata incomplete(String unreadable) {
        etcd.timeWheel("1", timeWheel("a", "a-1", 3, TimeWheelLifecycle.ACTIVE));
        etcd.ring(1, "1");
        etcd.nextNumber(2);
        return TermMetadata.EMPTY
                .withStored(
                        new StoredTimeWheels(
                                Map.of("1", "tag", "2", "tag"), Map.of("1", 4L, "2", 7L), 3))
                .skippingUnreadable(etcd.unreadable(unreadable));
    }

    @Test
    void anUnreadableTimeWheelStaysInTheRing() {
        assertEquals(1, repair(incomplete(EtcdKeys.timeWheel("1"))));
        assertEquals(Set.of(EtcdKeys.timeWheel("1")), etcd.state().unreadable());
        assertEquals(7, etcd.timeWheel("2").epoch());
        assertEquals(new RingRecord(2, List.of("1", "2")), etcd.state().ring().value());
        assertEquals(3, etcd.state().nextNumber().value());
    }

    @Test
    void restoresWithoutTheNextNumber() {
        TermMetadata metadata = incomplete(EtcdKeys.NEXT_TW_ID);
        assertEquals(1, repair(metadata));
        assertEquals(Set.of(EtcdKeys.NEXT_TW_ID), etcd.state().unreadable());
        assertEquals(4, etcd.timeWheel("1").epoch());
        assertEquals(7, etcd.timeWheel("2").epoch());
        assertEquals(3, MetadataPlanner.numberToSave(etcd.state(), metadata));
    }

    @Test
    void doesNotRestoreWithoutTheRing() {
        assertEquals(1, repair(incomplete(EtcdKeys.RING)));
        assertEquals(Set.of(EtcdKeys.RING), etcd.state().unreadable());
        assertEquals(4, etcd.timeWheel("1").epoch());
        assertEquals(Set.of("1"), etcd.state().timeWheels().keySet());
        assertEquals(3, etcd.state().nextNumber().value());
    }

    @Test
    void doesNotRestoreWhatWasLostDuringTheTerm() {
        etcd.timeWheel("1", timeWheel("a", "a-1", 3, TimeWheelLifecycle.ACTIVE));
        StoredTimeWheels stored = new StoredTimeWheels(Map.of("1", "tag"), Map.of("1", 3L), 1);
        TermMetadata metadata = TermMetadata.EMPTY.withStored(stored).seeing(etcd.state());
        PlannerFixture empty = new PlannerFixture();
        assertEquals(Set.of("1"), metadata.lost(empty.state()));
        assertEquals(Optional.empty(), MetadataPlanner.repair(empty.state(), metadata));
    }

    /** The mirror may be behind, and then it does not show the repaired value yet. */
    @Test
    void whatWasUnreadableIsSkippedUntilTheMirrorShowsIt() {
        String key = EtcdKeys.timeWheel("1");
        TermMetadata metadata = incomplete(key);
        ClusterState damaged = etcd.state();
        assertEquals(Set.of(), metadata.repaired(damaged, damaged));
        etcd.timeWheel("1", timeWheel("a", "a-1", 3, TimeWheelLifecycle.ACTIVE));
        ClusterState repaired = etcd.state();
        assertEquals(Set.of(), metadata.repaired(repaired, damaged));
        assertEquals(Set.of(key), metadata.repaired(repaired, repaired));
        assertEquals(Set.of("1"), metadata.outdated(Set.of(key), repaired));
        assertEquals(Set.of("2"), metadata.outdated(Set.of(EtcdKeys.RING), repaired));
        assertTrue(metadata.skipsTimeWheel("1"));
        assertEquals(Set.of(), metadata.comparedWith(metadata.stored(), Set.of(key)).skipped());
    }

    /** Each one is logged when it is found, and not each time that ETCD is read again. */
    @Test
    void findsUnreadableContentOnce() {
        String key = EtcdKeys.timeWheel("1");
        etcd.unreadable(EtcdKeys.node("a"));
        ClusterState damaged = etcd.unreadable(key);
        assertEquals(Set.of(key), TermMetadata.EMPTY.newlyUnreadable(damaged));
        TermMetadata metadata = TermMetadata.EMPTY.skippingUnreadable(damaged);
        assertEquals(Set.of(), metadata.newlyUnreadable(damaged));
        ClusterState both = etcd.unreadable(EtcdKeys.RING);
        assertEquals(Set.of(EtcdKeys.RING), metadata.newlyUnreadable(both));
    }
}

// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster;

import static com.delaymesh.cluster.PlannerFixture.timeWheel;
import static org.junit.jupiter.api.Assertions.assertEquals;

import com.delaymesh.cluster.etcd.EtcdKeys;
import com.delaymesh.cluster.etcd.RingRecord;
import com.delaymesh.common.TimeWheelLifecycle;
import com.delaymesh.spi.storage.TimeWheelStat;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

class ShrinkingTest {
    private final PlannerFixture etcd = new PlannerFixture();

    private void wheels(int from, int to, TimeWheelLifecycle lifecycle) {
        for (int i = from; i <= to; i++) {
            etcd.timeWheel(Integer.toString(i), timeWheel("a", "a-1", 3, lifecycle));
        }
    }

    private int count(long target) {
        return Shrinking.count(etcd.state(), TermMetadata.EMPTY, target);
    }

    @Test
    void countsWhatIsLeftOver() {
        wheels(1, 5, TimeWheelLifecycle.ACTIVE);
        wheels(6, 7, TimeWheelLifecycle.CREATING);
        wheels(8, 9, TimeWheelLifecycle.RETIRING);
        wheels(10, 10, TimeWheelLifecycle.DELETING);
        assertEquals(0, count(8));
        assertEquals(0, count(7));
        assertEquals(3, count(4));
        // One stays, whatever happens.
        assertEquals(4, count(1));
        wheels(11, 90, TimeWheelLifecycle.ACTIVE);
        assertEquals(64, count(4));
    }

    @Test
    void thereMayBeNothingToTakeAway() {
        assertEquals(0, count(0));
        wheels(1, 3, TimeWheelLifecycle.CREATING);
        assertEquals(0, count(1));
    }

    @Test
    void doesNotCountWhatCannotBeRead() {
        wheels(1, 3, TimeWheelLifecycle.ACTIVE);
        ClusterState mirrored = etcd.state();
        TermMetadata metadata =
                TermMetadata.EMPTY.skippingUnreadable(etcd.unreadable(EtcdKeys.timeWheel("3")));
        assertEquals(List.of("1", "2"), Shrinking.candidates(mirrored, metadata));
        assertEquals(1, Shrinking.count(mirrored, metadata, 1));
    }

    @Test
    void choosesTheFewestMessagesAndThenTheGreatestNumber() {
        Map<String, TimeWheelStat> stats = new HashMap<>();
        stats.put("1", new TimeWheelStat(5, 0, 0));
        stats.put("2", new TimeWheelStat(1, 9, 9));
        stats.put("9", new TimeWheelStat(3, 0, 0));
        stats.put("10", new TimeWheelStat(3, 0, 0));
        assertEquals(List.of("2"), Shrinking.choose(stats, 1));
        assertEquals(List.of("2", "10"), Shrinking.choose(stats, 2));
        assertEquals(List.of("2", "9", "10"), Shrinking.choose(stats, 3));
    }

    @Test
    void changesTheRingInTheSameTransaction() {
        wheels(1, 3, TimeWheelLifecycle.ACTIVE);
        etcd.ring(6, "1", "2", "3");
        etcd.execute(
                List.of(Shrinking.retire(List.of("1", "3"), etcd.state(), TermMetadata.EMPTY)));
        assertEquals(new RingRecord(7, List.of("2")), etcd.state().ring().value());
        assertEquals(timeWheel("a", "a-1", 3, TimeWheelLifecycle.RETIRING), etcd.timeWheel("3"));
        assertEquals(TimeWheelLifecycle.ACTIVE, etcd.timeWheel("2").lifecycle());
    }
}

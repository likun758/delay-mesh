// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster;

import static org.junit.jupiter.api.Assertions.assertTrue;

import com.delaymesh.cluster.etcd.EtcdKeys;
import com.delaymesh.cluster.etcd.EtcdStore;
import com.delaymesh.cluster.etcd.EtcdValues;
import com.delaymesh.cluster.etcd.InMemoryEtcd;
import com.delaymesh.cluster.etcd.NodeRecord;
import com.delaymesh.cluster.etcd.NodeStatus;
import com.delaymesh.cluster.etcd.RingRecord;
import com.delaymesh.cluster.etcd.TimeWheelRecord;
import com.delaymesh.cluster.etcd.TimeWheelStatus;
import com.delaymesh.common.SwitchReason;
import com.delaymesh.common.TimeWheelLifecycle;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** The state that a planner gets. Executing its changes also checks their conditions. */
final class PlannerFixture {
    /** Nothing has happened before that would matter. */
    static final Progress NO_PROGRESS = new Progress(Map.of(), Set.of(), Set.of(), Set.of(), 0);

    private final InMemoryEtcd etcd = new InMemoryEtcd();
    private final EtcdStore store = etcd.open();

    static TimeWheelRecord timeWheel(
            String leader, String instance, long epoch, TimeWheelLifecycle lifecycle) {
        return new TimeWheelRecord(
                leader,
                instance,
                "follower",
                "tag",
                epoch,
                leader == null ? TimeWheelStatus.UNASSIGNED : TimeWheelStatus.RUNNING,
                leader == null ? null : SwitchReason.PLANNED,
                lifecycle,
                Map.of("later", 1));
    }

    /** The instance ID is the node ID and "-1". */
    void node(String nodeId, NodeStatus status) {
        etcd.put(
                EtcdKeys.node(nodeId),
                new NodeRecord(nodeId + "-1", "host", 1, 0, status).toJson());
    }

    /** The next instance ID ends with "-2". Its time wheels are led by the new process at once. */
    void restart(String nodeId) {
        etcd.put(
                EtcdKeys.node(nodeId),
                new NodeRecord(nodeId + "-2", "host", 1, 0, NodeStatus.READY).toJson());
        state().timeWheels()
                .forEach((twId, known) -> {
                    TimeWheelRecord led = known.value();
                    if (nodeId.equals(led.leader())) {
                        SwitchReason reason = SwitchReason.FAILOVER;
                        timeWheel(
                                twId,
                                led.withLeader(nodeId, nodeId + "-2", led.epoch() + 1, reason)
                                        .running());
                    }
                });
    }

    void remove(String nodeId) {
        etcd.delete(EtcdKeys.node(nodeId));
    }

    void timeWheel(String twId, TimeWheelRecord timeWheel) {
        etcd.put(EtcdKeys.timeWheel(twId), timeWheel.toJson());
    }

    void ring(long version, String... twIds) {
        etcd.put(EtcdKeys.RING, new RingRecord(version, List.of(twIds)).toJson());
    }

    void nextNumber(long number) {
        etcd.put(EtcdKeys.NEXT_TW_ID, EtcdValues.ofLong(number));
    }

    /** Damages a key, and returns what ETCD contains then. */
    ClusterState unreadable(String key) {
        etcd.put(key, "{");
        return state();
    }

    ClusterState state() {
        return new ClusterState(store.readAll());
    }

    TimeWheelRecord timeWheel(String twId) {
        return state().timeWheels().get(twId).value();
    }

    void execute(Iterable<Change> changes) {
        for (Change change : changes) {
            assertTrue(store.commit(change.conditions(), change.writes()), change.toString());
        }
    }
}

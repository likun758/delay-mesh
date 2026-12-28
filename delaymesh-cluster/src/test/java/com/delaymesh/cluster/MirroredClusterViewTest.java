// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster;

import static com.delaymesh.cluster.PlannerFixture.timeWheel;
import static org.junit.jupiter.api.Assertions.assertEquals;

import com.delaymesh.cluster.etcd.EtcdKeys;
import com.delaymesh.cluster.etcd.EtcdMirror;
import com.delaymesh.cluster.etcd.InMemoryEtcd;
import com.delaymesh.cluster.etcd.InMemoryEtcdStore;
import com.delaymesh.cluster.etcd.NodeRecord;
import com.delaymesh.cluster.etcd.NodeStatus;
import com.delaymesh.cluster.etcd.RingRecord;
import com.delaymesh.common.HashRing;
import com.delaymesh.common.Leadership;
import com.delaymesh.common.NodeEndpoint;
import com.delaymesh.common.TimeWheelLifecycle;
import java.util.List;
import java.util.Optional;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

class MirroredClusterViewTest {
    private final InMemoryEtcd etcd = new InMemoryEtcd();
    private final InMemoryEtcdStore store = etcd.open();
    private final EtcdMirror mirror = EtcdMirror.create(store);
    private final MirroredClusterView view =
            new MirroredClusterView(new StateReader(mirror), Optional::empty);

    @AfterEach
    void close() {
        mirror.close();
        store.close();
    }

    private static Leadership leadership(String node, long epoch) {
        return new Leadership(
                "1", new NodeEndpoint(node, "host-" + node, 9), epoch, TimeWheelLifecycle.ACTIVE);
    }

    private void put(String key, String value) {
        long revision = etcd.put(key, value);
        Await.until("the change", () -> mirror.current().revision() >= revision);
    }

    private void lead(String node, long epoch) {
        put(
                EtcdKeys.timeWheel("1"),
                timeWheel(node, node + "-1", epoch, TimeWheelLifecycle.ACTIVE).toJson());
    }

    private void start() {
        mirror.start();
        put(EtcdKeys.node("a"), new NodeRecord("a-1", "host-a", 9, 0, NodeStatus.READY).toJson());
    }

    @Test
    void knowsNothingBeforeTheStart() {
        assertEquals(Optional.empty(), view.localNode());
        assertEquals(Optional.empty(), view.leaderOf("1"));
        assertEquals(new HashRing(0, List.of()), view.ring());
    }

    @Test
    void onlyReturnsLeadersThatAreRegistered() {
        start();
        lead("a", 1);
        assertEquals(Optional.of(leadership("a", 1)), view.leaderOf("1"));
        lead("b", 2);
        assertEquals(Optional.empty(), view.leaderOf("1"));
        put(EtcdKeys.timeWheel("1"), timeWheel("a", "a-0", 3, TimeWheelLifecycle.ACTIVE).toJson());
        assertEquals(Optional.empty(), view.leaderOf("1"));
    }

    @Test
    void keepsItsAnswersWithoutAConnection() {
        start();
        lead("a", 1);
        store.setConnected(false);
        Await.until("disconnected", () -> !mirror.connected());
        assertEquals(Optional.of(leadership("a", 1)), view.leaderOf("1"));
    }

    @Test
    void learnsNewerLeadersUntilEtcdKnowsThem() {
        start();
        lead("a", 2);
        view.learn(leadership("x", 2));
        assertEquals(Optional.of(leadership("a", 2)), view.leaderOf("1"));
        view.learn(leadership("x", 4));
        view.learn(leadership("y", 3));
        view.learn(leadership("y", 4));
        assertEquals(Optional.of(leadership("x", 4)), view.leaderOf("1"));
        lead("a", 3);
        assertEquals(Optional.of(leadership("x", 4)), view.leaderOf("1"));
        lead("a", 4);
        assertEquals(Optional.of(leadership("a", 4)), view.leaderOf("1"));
        // It has been dropped, not only hidden.
        lead("a", 1);
        assertEquals(Optional.of(leadership("a", 1)), view.leaderOf("1"));
    }

    @Test
    void learnsANewerRingUntilEtcdKnowsIt() {
        start();
        put(EtcdKeys.RING, new RingRecord(2, List.of("1")).toJson());
        view.learn(new HashRing(2, List.of("9")));
        assertEquals(new HashRing(2, List.of("1")), view.ring());
        view.learn(new HashRing(4, List.of("4")));
        view.learn(new HashRing(3, List.of("3")));
        assertEquals(new HashRing(4, List.of("4")), view.ring());
        put(EtcdKeys.RING, new RingRecord(4, List.of("1", "4")).toJson());
        assertEquals(new HashRing(4, List.of("1", "4")), view.ring());
        put(EtcdKeys.RING, new RingRecord(1, List.of()).toJson());
        assertEquals(1, view.ring().version());
    }
}

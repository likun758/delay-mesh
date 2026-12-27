// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster;

import static org.junit.jupiter.api.Assertions.assertEquals;

import com.delaymesh.cluster.Cluster.Node;
import com.delaymesh.common.ClusterView;
import com.delaymesh.common.HashRing;
import com.delaymesh.common.Leadership;
import com.delaymesh.common.NodeEndpoint;
import com.delaymesh.common.TimeWheelLifecycle;
import java.util.List;
import java.util.Optional;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/** Check 10: what other nodes have reported. */
class ViewTest {
    private final Cluster cluster = new Cluster();

    @AfterEach
    void close() {
        cluster.close();
    }

    private static Leadership leadership(String twId, String node, long epoch) {
        return new Leadership(
                twId, new NodeEndpoint(node, "test", 1), epoch, TimeWheelLifecycle.ACTIVE);
    }

    @Test
    void isEmptyBeforeTheStart() {
        Node node = cluster.node("a");
        ClusterView view = node.module.view();
        assertEquals(Optional.empty(), view.localNode());
        assertEquals(Optional.empty(), view.leaderOf("1"));
        assertEquals(new HashRing(0, List.of()), view.ring());
    }

    @Test
    void onlyLearnsWhatIsNewer() {
        Node node = cluster.start("a");
        cluster.waitUntilRunning();
        ClusterView view = node.module.view();
        Waiting.until(Cluster.LIMIT, () -> view.ring().version() == 1, "ring");
        List<String> events = List.copyOf(node.events);
        Leadership own = view.leaderOf("1").orElseThrow();

        view.learn(leadership("1", "x", 1));
        assertEquals(own, view.leaderOf("1").orElseThrow());
        view.learn(leadership("1", "x", 3));
        view.learn(leadership("1", "y", 2));
        view.learn(leadership("1", "y", 3));
        assertEquals(leadership("1", "x", 3), view.leaderOf("1").orElseThrow());
        assertEquals("a", view.leaderOf("2").orElseThrow().leader().nodeId());
        view.learn(leadership("9", "x", 1));
        assertEquals(leadership("9", "x", 1), view.leaderOf("9").orElseThrow());

        HashRing current = view.ring();
        view.learn(new HashRing(1, List.of("7")));
        assertEquals(current, view.ring());
        view.learn(new HashRing(3, List.of("7")));
        view.learn(new HashRing(2, List.of("8")));
        assertEquals(new HashRing(3, List.of("7")), view.ring());
        assertEquals(events, node.events);

        // What ETCD says counts as soon as it is as new.
        var wheel = cluster.wheels().get("1");
        Etcd.put(
                cluster.prefix + "timewheels/1",
                new com.delaymesh.cluster.etcd.TimeWheelRecord(
                                "a",
                                node.instance(),
                                null,
                                wheel.hashTag(),
                                3,
                                com.delaymesh.cluster.etcd.TimeWheelStatus.SWITCHING,
                                wheel.switchReason(),
                                wheel.lifecycle(),
                                java.util.Map.of())
                        .toJson());
        Waiting.until(
                Cluster.LIMIT,
                () -> view.leaderOf("1").orElseThrow().leader().nodeId().equals("a"),
                "the Leader according to ETCD");
    }

    /** A new process with the same name does not have the messages of the former one. */
    @Test
    void aRestartedNodeIsNotTheLeaderYet() {
        cluster.start("a");
        cluster.waitUntilRunning();
        cluster.nodes.getFirst().crash();
        Node second = cluster.node("a");
        second.module.membership().start();
        assertEquals(Optional.empty(), second.module.view().leaderOf("1"));
    }
}

// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.testsupport;

import static org.junit.jupiter.api.Assertions.assertEquals;

import com.delaymesh.common.HashRing;
import com.delaymesh.common.Leadership;
import com.delaymesh.common.LocalNode;
import com.delaymesh.common.NodeEndpoint;
import com.delaymesh.common.TimeWheelLifecycle;
import java.util.List;
import java.util.Optional;
import org.junit.jupiter.api.Test;

class FixedClusterViewTest {

    private final FixedClusterView view = new FixedClusterView(null);

    private static Leadership leader(String nodeId, long epoch) {
        NodeEndpoint endpoint = new NodeEndpoint(nodeId, "localhost", 1);
        return new Leadership("1", endpoint, epoch, TimeWheelLifecycle.ACTIVE);
    }

    @Test
    void theLocalNodeCanBeMissing() {
        assertEquals(Optional.empty(), view.localNode());
        LocalNode node = new LocalNode(new NodeEndpoint("a", "localhost", 1), "i", 0);
        view.setLocalNode(node);
        assertEquals(Optional.of(node), view.localNode());
    }

    @Test
    void learnsOnlyLeadersWithAGreaterEpoch() {
        assertEquals(Optional.empty(), view.leaderOf("1"));
        view.learn(leader("a", 2));
        view.learn(leader("b", 2));
        view.learn(leader("c", 1));
        assertEquals(Optional.of(leader("a", 2)), view.leaderOf("1"));
        view.learn(leader("d", 3));
        assertEquals(Optional.of(leader("d", 3)), view.leaderOf("1"));

        view.setLeader(leader("e", 1));
        assertEquals(Optional.of(leader("e", 1)), view.leaderOf("1"));
        view.removeLeader("1");
        assertEquals(Optional.empty(), view.leaderOf("1"));
    }

    @Test
    void learnsOnlyRingsWithAGreaterVersion() {
        assertEquals(new HashRing(0, List.of()), view.ring());
        HashRing second = new HashRing(2, List.of("1", "2"));
        view.learn(second);
        view.learn(new HashRing(2, List.of("3")));
        view.learn(new HashRing(1, List.of("4")));
        assertEquals(second, view.ring());

        HashRing first = new HashRing(1, List.of("1"));
        view.setRing(first);
        assertEquals(first, view.ring());
    }
}

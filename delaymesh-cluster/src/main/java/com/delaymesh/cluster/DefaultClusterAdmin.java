// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster;

import com.delaymesh.cluster.etcd.EtcdMirror;
import com.delaymesh.cluster.etcd.NodeRecord;
import com.delaymesh.cluster.etcd.TimeWheelRecord;
import com.delaymesh.common.ClusterAdmin;
import com.delaymesh.common.ClusterSnapshot;
import com.delaymesh.common.ClusterSnapshot.NodeView;
import com.delaymesh.common.ClusterSnapshot.TimeWheelView;
import com.delaymesh.common.NodeCountMismatchException;
import com.delaymesh.common.NodeEndpoint;
import com.delaymesh.common.NotControllerException;
import java.time.Clock;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;

/** Answers from the mirror, and hands everything else to the Controller of this node. */
final class DefaultClusterAdmin implements ClusterAdmin {
    private final EtcdMirror mirror;
    private final StateReader reader;
    private final DefaultClusterController controller;
    private final Clock clock;

    /** Empty while there is a connection. Guarded by this. */
    private OptionalLong disconnectedAt = OptionalLong.empty();

    DefaultClusterAdmin(
            EtcdMirror mirror,
            StateReader reader,
            DefaultClusterController controller,
            Clock clock) {
        this.mirror = mirror;
        this.reader = reader;
        this.controller = controller;
        this.clock = clock;
        // Nobody may ask for a snapshot when the connection is lost.
        mirror.addListener((snapshot, changedKeys, connected) -> disconnectedSince());
    }

    /**
     * Returns when the connection was lost, or empty if there is one. Reads the connection under
     * the lock: otherwise a thread could overwrite the time because of an earlier observation.
     */
    private synchronized OptionalLong disconnectedSince() {
        if (mirror.connected()) {
            disconnectedAt = OptionalLong.empty();
        } else if (disconnectedAt.isEmpty()) {
            disconnectedAt = OptionalLong.of(clock.millis());
        }
        return disconnectedAt;
    }

    @Override
    public ClusterSnapshot snapshot() {
        // First the connection: the content may be newer than reported, but never older.
        OptionalLong lostAt = disconnectedSince();
        long updatedAt = lostAt.orElseGet(clock::millis);
        ClusterState state = reader.current();
        Map<String, Integer> leaders = new HashMap<>();
        Map<String, Integer> followers = new HashMap<>();
        state.timeWheels()
                .values()
                .forEach(known -> {
                    leaders.merge(String.valueOf(known.value().leader()), 1, Integer::sum);
                    followers.merge(String.valueOf(known.value().follower()), 1, Integer::sum);
                });
        List<NodeView> nodes =
                state.nodes().entrySet().stream()
                        .map(node -> view(node.getKey(), node.getValue(), leaders, followers))
                        .toList();
        List<TimeWheelView> timeWheels =
                state.timeWheels().entrySet().stream()
                        .map(timeWheel -> view(timeWheel.getKey(), timeWheel.getValue().value()))
                        .toList();
        return new ClusterSnapshot(
                updatedAt,
                lostAt.isEmpty(),
                Optional.ofNullable(state.controller()).map(Versioned::value),
                nodes,
                timeWheels);
    }

    private static NodeView view(
            String nodeId,
            Versioned<NodeRecord> known,
            Map<String, Integer> leaders,
            Map<String, Integer> followers) {
        NodeRecord node = known.value();
        return new NodeView(
                new NodeEndpoint(nodeId, node.host(), node.grpcPort()),
                node.status().name().toLowerCase(Locale.ROOT),
                node.startedAt(),
                leaders.getOrDefault(nodeId, 0),
                followers.getOrDefault(nodeId, 0));
    }

    private static TimeWheelView view(String twId, TimeWheelRecord timeWheel) {
        return new TimeWheelView(
                twId,
                Optional.ofNullable(timeWheel.leader()),
                Optional.ofNullable(timeWheel.follower()),
                timeWheel.epoch(),
                timeWheel.status().name().toLowerCase(Locale.ROOT),
                timeWheel.lifecycle());
    }

    @Override
    public List<String> shrink(int expectedNodeCount)
            throws NotControllerException, NodeCountMismatchException {
        return controller.shrink(expectedNodeCount);
    }
}

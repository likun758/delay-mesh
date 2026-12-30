// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.common;

import java.util.List;
import java.util.Optional;

/**
 * What one node knows about the cluster.
 *
 * @param updatedAt when this was up to date, in Unix milliseconds: now, or when the connection to
 *     ETCD was lost
 * @param connected whether the node is connected to ETCD
 * @param controller the node ID of the Controller, empty if there is none
 * @param nodes all registered nodes, sorted by their ID
 * @param timeWheels all time wheels, sorted by their number
 */
public record ClusterSnapshot(
        long updatedAt,
        boolean connected,
        Optional<String> controller,
        List<NodeView> nodes,
        List<TimeWheelView> timeWheels) {
    public ClusterSnapshot {
        nodes = List.copyOf(nodes);
        timeWheels = List.copyOf(timeWheels);
    }

    /**
     * A registered node.
     *
     * @param status such as {@code ready}
     * @param startedAt when the process started, in Unix milliseconds
     * @param leaders how many time wheels it leads
     * @param followers how many time wheels it would take over
     */
    public record NodeView(
            NodeEndpoint endpoint, String status, long startedAt, int leaders, int followers) {}

    /**
     * A time wheel.
     *
     * @param leader the node ID of the Leader, empty if there is none
     * @param follower the node ID of the Follower, empty if there is none
     * @param status such as {@code running}
     */
    public record TimeWheelView(
            String twId,
            Optional<String> leader,
            Optional<String> follower,
            long epoch,
            String status,
            TimeWheelLifecycle lifecycle) {}
}

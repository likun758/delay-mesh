// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster;

import com.delaymesh.cluster.etcd.EtcdKeys;

/**
 * The settings of this node.
 *
 * @param clusterName separates clusters that use the same ETCD
 * @param nodeId identifies the node, also after a restart
 * @param advertisedHost where other nodes reach it
 * @param grpcPort the port for calls from other nodes
 * @param timeWheelsPerNode how many time wheels the first node creates, 1 to 64
 */
public record ClusterConfig(
        String clusterName,
        String nodeId,
        String advertisedHost,
        int grpcPort,
        int timeWheelsPerNode) {
    private static final int MAX_TIME_WHEELS = 64;
    private static final int MAX_PORT = 65_535;

    /**
     * Checks everything except for the name of the cluster, which the access to ETCD checks.
     *
     * @throws IllegalArgumentException if a setting is not valid
     */
    void requireValid() {
        EtcdKeys.node(nodeId);
        if (advertisedHost == null || advertisedHost.isBlank()) {
            throw new IllegalArgumentException("the advertised host is missing");
        }
        if (grpcPort < 1 || grpcPort > MAX_PORT) {
            throw new IllegalArgumentException("not a valid port: " + grpcPort);
        }
        if (timeWheelsPerNode < 1 || timeWheelsPerNode > MAX_TIME_WHEELS) {
            throw new IllegalArgumentException(
                    "a node has 1 to " + MAX_TIME_WHEELS + " time wheels: " + timeWheelsPerNode);
        }
    }
}

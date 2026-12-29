// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster;

import com.delaymesh.cluster.etcd.EtcdConfig;
import com.delaymesh.common.ClusterAdmin;
import com.delaymesh.common.ClusterView;
import com.delaymesh.common.LeadershipListener;
import com.delaymesh.observability.DelayMeshMetrics;
import com.delaymesh.spi.storage.StoragePlugin;
import java.time.Clock;
import java.util.List;

/** Creates and owns all objects of this module. They share one copy of the data in ETCD. */
public interface ClusterModule extends AutoCloseable {
    /**
     * Creates the objects, without connecting to ETCD.
     *
     * @param storage keeps a copy of the metadata of the time wheels. It is not closed
     * @param listeners are called in this order
     * @throws IllegalArgumentException if the configuration is not valid
     */
    static ClusterModule create(
            ClusterConfig config,
            EtcdConfig etcd,
            StoragePlugin storage,
            List<LeadershipListener> listeners,
            DelayMeshMetrics metrics,
            Clock clock) {
        return DefaultClusterModule.connect(config, etcd, storage, listeners, metrics, clock);
    }

    /** Returns what this node knows about the cluster. */
    ClusterView view();

    /** Returns the registration of this node, which has to be started first. */
    ClusterMembership membership();

    /** Returns the part of this node in the election of the Controller. */
    ClusterController controller();

    /** Returns what administrators can see and change. */
    ClusterAdmin admin();

    /**
     * Closes the Controller, the membership and the connections to ETCD. Takes up to 15 seconds.
     * May be called repeatedly.
     */
    @Override
    void close();
}

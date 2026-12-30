// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.router;

import com.delaymesh.common.AdminService;
import com.delaymesh.common.ClusterAdmin;
import com.delaymesh.common.ClusterView;
import com.delaymesh.common.MessageService;
import com.delaymesh.common.Router;
import com.delaymesh.common.SinkRegistry;
import com.delaymesh.common.TimeWheelRegistry;
import com.delaymesh.observability.DelayMeshMetrics;
import com.delaymesh.rpc.LeaderClients;
import com.delaymesh.rpc.LeaderOperations;
import com.delaymesh.spi.storage.StoragePlugin;
import java.time.Clock;

/** Creates and owns all objects of this module. */
public interface RouterModule extends AutoCloseable {
    /** Creates the objects. Nothing that is passed is closed by {@link #close}. */
    static RouterModule create(
            StoragePlugin storage,
            SinkRegistry sinks,
            ClusterView cluster,
            TimeWheelRegistry timeWheels,
            LeaderClients clients,
            DelayMeshMetrics metrics,
            Clock clock) {
        return new DefaultRouterModule(
                storage, sinks, cluster, timeWheels, clients, metrics, clock, System::nanoTime);
    }

    Router router();

    /** Returns the use cases. They run in the thread of the caller, and end within 10 seconds. */
    MessageService messageService();

    /**
     * Returns what administrators can do. Its calls run in the thread of the caller, or are awaited
     * by it. Those that read the storage end within about 5 seconds, the others within about 20.
     *
     * @param admin the view of the cluster and its Controller
     */
    AdminService adminService(ClusterAdmin admin);

    /** Returns what this node executes as a Leader, for itself and for other nodes. */
    LeaderOperations localOperations();

    /**
     * Gives up the cancellations in the background, and what administrators have requested. May be
     * called repeatedly.
     */
    @Override
    void close();
}

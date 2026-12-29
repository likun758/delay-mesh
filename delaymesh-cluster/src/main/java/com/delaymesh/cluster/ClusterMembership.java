// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster;

import com.delaymesh.cluster.etcd.NodeStatus;
import java.time.Duration;

/**
 * Registers this node, and tells the listeners which time wheels it leads.
 *
 * <p>Losing the connection to ETCD, or even the registration, does not stop any time wheel: only a
 * new Leader does.
 */
public interface ClusterMembership extends AutoCloseable {
    /**
     * Connects to ETCD and registers this node. Returns when that was successful, and waits as long
     * as ETCD is not available. Must be called only once.
     *
     * @throws IllegalStateException if another node with the same name does not go away within 30
     *     seconds, or if this is closed, also while waiting
     */
    void start();

    /**
     * Reports the status of this node to the cluster. It is written in the background, as soon as
     * ETCD is available. Has no effect once this node is draining.
     */
    void updateStatus(NodeStatus status);

    /**
     * Reports {@link NodeStatus#DRAINING}, which no later status replaces, and waits until other
     * nodes run all time wheels of this node. This node keeps working meanwhile. May be called
     * repeatedly.
     *
     * @return whether everything has been handed over. False immediately if no other node is ready
     *     or this node has not been registered yet, and also if ETCD could not be reached for 3
     *     seconds or the time is over
     */
    boolean drain(Duration timeout) throws InterruptedException;

    /** Returns whether ETCD can be reached at the moment. */
    boolean connected();

    /**
     * Tells the listeners that this node leads no time wheels any more, and removes the
     * registration. May be called repeatedly.
     */
    @Override
    void close();
}

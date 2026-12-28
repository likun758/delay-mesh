// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster;

/** Takes part in the election of the Controller, which distributes the time wheels. */
public interface ClusterController extends AutoCloseable {
    /**
     * Takes part in the election from now on. Must be called only once.
     *
     * @throws IllegalStateException if this node has not been registered yet, or if this is closed
     */
    void start();

    /** Returns whether this node is the Controller, as far as it knows. */
    boolean active();

    /** Gives up the role, so that another node can take over at once. May be called repeatedly. */
    @Override
    void close();
}

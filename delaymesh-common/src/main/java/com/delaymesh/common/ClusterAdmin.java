// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.common;

import java.util.List;

/** What an administrator can see and change in the cluster. Thread-safe. */
public interface ClusterAdmin {
    /** Returns what this node knows about the cluster. Works on every node. */
    ClusterSnapshot snapshot();

    /**
     * Takes surplus time wheels out of the hash ring, those with the fewest pending messages first.
     * They are deleted once nothing depends on them any more. At most 64 are chosen at once, so
     * that a large surplus needs several calls.
     *
     * <p>Only works on the Controller.
     *
     * @param expectedNodeCount how many nodes the cluster is supposed to have from now on. Has to
     *     be equal to the number of nodes that are ready, so that nothing is taken away because of
     *     a failure
     * @return the chosen time wheels, sorted by their number. Empty if there is no surplus
     * @throws NotControllerException if this node is not the Controller
     * @throws NodeCountMismatchException if the number is wrong, or if any node is not ready
     * @throws IllegalStateException if it fails or takes longer than 10 seconds. It may have been
     *     executed nevertheless. Repeating the call is always safe
     */
    List<String> shrink(int expectedNodeCount)
            throws NotControllerException, NodeCountMismatchException;
}

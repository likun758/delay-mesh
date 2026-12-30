// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.rpc;

import com.delaymesh.common.NodeCountMismatchException;
import com.delaymesh.common.NodeEndpoint;
import com.delaymesh.common.NotControllerException;
import java.util.List;

/**
 * Calls the Leaders and the Controller on other nodes. All calls to a node share one connection.
 */
public interface LeaderClients extends AutoCloseable {
    static LeaderClients create() {
        return new GrpcLeaderClients();
    }

    /**
     * Returns the operations of a node. The connection is made by the first call.
     *
     * <p>If the node had another address before, that connection is closed as soon as its running
     * calls have ended, and new calls through operations returned earlier fail.
     *
     * @throws LeaderCallException with {@code maybeExecuted()} false if the clients are closed or
     *     the host is not valid
     */
    LeaderOperations forNode(NodeEndpoint endpoint);

    /**
     * Lets the Controller take surplus time wheels out of the hash ring, see {@link
     * com.delaymesh.common.ClusterAdmin#shrink}.
     *
     * @throws NotControllerException if that node is not the Controller any more
     * @throws NodeCountMismatchException if the number is wrong
     * @throws LeaderCallException if the call fails, or if the Controller does not know whether it
     *     has succeeded
     */
    List<String> shrink(NodeEndpoint controller, int nodeCount)
            throws NotControllerException, NodeCountMismatchException;

    /** Waits for the running calls, then closes all connections. May be called repeatedly. */
    @Override
    void close();
}

// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.rpc;

import com.delaymesh.common.NodeEndpoint;

/** Calls the Leaders on other nodes. All calls to a node share one connection. */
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

    /** Waits for the running calls, then closes all connections. May be called repeatedly. */
    @Override
    void close();
}

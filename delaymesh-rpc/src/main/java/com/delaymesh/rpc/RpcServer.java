// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.rpc;

import com.delaymesh.common.ClusterAdmin;
import java.io.IOException;

/** Executes the operations that other nodes send to this one. */
public interface RpcServer extends AutoCloseable {
    /**
     * Creates a server that listens on all interfaces once it is started.
     *
     * @param port the port, or 0 to let the system choose one
     * @param operations executes the requests; called in virtual threads
     */
    static RpcServer create(int port, LeaderOperations operations) {
        return new GrpcRpcServer(port, operations, null);
    }

    /**
     * Creates a server that also accepts requests to the Controller.
     *
     * @param admin executes them; it rejects them while this node is not the Controller
     */
    static RpcServer create(int port, LeaderOperations operations, ClusterAdmin admin) {
        return new GrpcRpcServer(port, operations, admin);
    }

    /**
     * Starts to accept requests.
     *
     * @throws IOException if the port cannot be used
     */
    void start() throws IOException;

    /** Returns the port. If it was configured as 0, the actual one is known after the start. */
    int port();

    /**
     * Stops accepting requests, waits up to 5 seconds for the running operations, including those
     * whose caller has given up, and then stops by force. May be called repeatedly.
     */
    @Override
    void close();
}

// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.rpc;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.delaymesh.common.ClusterAdmin;
import com.delaymesh.common.ClusterSnapshot;
import com.delaymesh.common.NodeCountMismatchException;
import com.delaymesh.common.NodeEndpoint;
import com.delaymesh.common.NotControllerException;
import java.io.IOException;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** Requests to the Controller on another node. */
class ShrinkIT {
    private static final NodeEndpoint THIRD = new NodeEndpoint("node-3", "10.0.0.3", 9_080);

    /** What the Controller does with the number of nodes. */
    private interface Behavior {
        List<String> shrink(int nodeCount)
                throws NotControllerException, NodeCountMismatchException;
    }

    private volatile Behavior behavior = nodeCount -> List.of("5", "6");
    private RpcServer server;
    private LeaderClients clients;
    private NodeEndpoint node;

    @BeforeEach
    void start() throws IOException {
        ClusterAdmin admin =
                new ClusterAdmin() {
                    @Override
                    public ClusterSnapshot snapshot() {
                        throw new UnsupportedOperationException();
                    }

                    @Override
                    public List<String> shrink(int expectedNodeCount)
                            throws NotControllerException, NodeCountMismatchException {
                        return behavior.shrink(expectedNodeCount);
                    }
                };
        server = RpcServer.create(Ports.free(), new TestLeader(), admin);
        server.start();
        node = new NodeEndpoint("node-1", "127.0.0.1", server.port());
        clients = LeaderClients.create();
    }

    @AfterEach
    void stop() {
        clients.close();
        server.close();
    }

    private LeaderCallException fails() {
        return assertThrows(LeaderCallException.class, () -> clients.shrink(node, 3));
    }

    @Test
    void returnsTheTimeWheels() throws Exception {
        assertEquals(List.of("5", "6"), clients.shrink(node, 3));
        behavior = nodeCount -> List.of();
        assertEquals(List.of(), clients.shrink(node, 3));
    }

    @Test
    void passesTheNumbersOn() {
        behavior =
                nodeCount -> {
                    throw new NodeCountMismatchException(nodeCount + 1);
                };
        assertEquals(
                4,
                assertThrows(NodeCountMismatchException.class, () -> clients.shrink(node, 3))
                        .actual());
    }

    @Test
    void anotherNodeCanBeTheController() {
        behavior =
                nodeCount -> {
                    throw new NotControllerException(nodeCount == 3 ? THIRD : null);
                };
        assertEquals(
                Optional.of(THIRD),
                assertThrows(NotControllerException.class, () -> clients.shrink(node, 3))
                        .controller());
        assertEquals(
                Optional.empty(),
                assertThrows(NotControllerException.class, () -> clients.shrink(node, 4))
                        .controller());
    }

    @Test
    void aFailureMayHaveBeenExecuted() {
        behavior =
                nodeCount -> {
                    throw new IllegalStateException("ETCD does not answer");
                };
        assertTrue(fails().maybeExecuted());
        behavior =
                nodeCount -> {
                    throw new AssertionError("a defect");
                };
        assertTrue(fails().maybeExecuted());
    }

    /** The other operations have to end within 3 seconds, but the Controller may need 10. */
    @Test
    void waitsLongerThanForALeader() throws Exception {
        behavior =
                nodeCount -> {
                    try {
                        TimeUnit.SECONDS.sleep(5);
                    } catch (InterruptedException e) {
                        throw new IllegalStateException(e);
                    }
                    return List.of("7");
                };
        assertEquals(List.of("7"), clients.shrink(node, 3));
    }

    /** Such as one with an earlier version. */
    @Test
    void aServerCanLackTheController() throws IOException {
        try (RpcServer other = RpcServer.create(Ports.free(), new TestLeader())) {
            other.start();
            node = new NodeEndpoint("node-2", "127.0.0.1", other.port());
            assertTrue(fails().maybeExecuted());
        }
    }
}

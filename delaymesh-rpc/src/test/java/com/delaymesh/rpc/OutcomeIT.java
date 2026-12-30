// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.rpc;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.delaymesh.common.NodeEndpoint;
import com.delaymesh.rpc.proto.CreateReply;
import com.delaymesh.rpc.proto.CreateRequest;
import com.delaymesh.rpc.proto.LeaderServiceGrpc;
import com.delaymesh.spi.MessageRef;
import com.delaymesh.spi.storage.CreateCommand;
import io.grpc.Server;
import io.grpc.ServerBuilder;
import io.grpc.Status;
import io.grpc.stub.StreamObserver;
import java.io.IOException;
import java.io.PrintWriter;
import java.io.StringWriter;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;
import java.util.logging.SimpleFormatter;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** Whether a failed call may have been executed, with a real server and a proxy. */
class OutcomeIT {
    private final TestLeader leader = new TestLeader();
    private RpcServer server;
    private TcpProxy proxy;
    private LeaderClients clients;
    private LeaderOperations remote;

    @BeforeEach
    void start() throws IOException {
        server = RpcServer.create(Ports.free(), leader);
        server.start();
        proxy = new TcpProxy(server.port());
        clients = LeaderClients.create();
        remote = clients.forNode(node(proxy.port()));
    }

    @AfterEach
    void stop() throws IOException {
        server.close();
        clients.close();
        proxy.close();
    }

    private static NodeEndpoint node(int port) {
        return new NodeEndpoint("node-1", "127.0.0.1", port);
    }

    private static LeaderCallException fails(LeaderOperations operations) {
        return assertThrows(
                LeaderCallException.class, () -> operations.create(TestLeader.command(1)));
    }

    @Test
    void callsAreExecuted() {
        assertEquals(TestLeader.CREATED, remote.create(TestLeader.command(1)));
        assertEquals(TestLeader.NOT_FOUND, remote.cancel(MessageRef.of("7", 1)));
        assertEquals(TestLeader.NOT_FAILED, remote.redeliver(MessageRef.of("7", 1)));
        assertEquals(3, leader.executed());
    }

    /** A node with an earlier version, during a rolling upgrade. */
    @Test
    void anUnknownOperationMayHaveBeenExecuted() throws IOException {
        Server earlier =
                ServerBuilder.forPort(Ports.free())
                        .addService(new LeaderServiceGrpc.LeaderServiceImplBase() {})
                        .build()
                        .start();
        try {
            LeaderOperations operations = clients.forNode(node(earlier.getPort()));
            assertTrue(
                    assertThrows(
                                    LeaderCallException.class,
                                    () -> operations.redeliver(MessageRef.of("7", 1)))
                            .maybeExecuted());
        } finally {
            earlier.shutdownNow();
        }
    }

    @Test
    void aRefusedConnectionWasNotExecuted() throws IOException {
        int unused;
        try (ServerSocket socket = new ServerSocket(0, 1, InetAddress.getLoopbackAddress())) {
            unused = socket.getLocalPort();
        }
        assertFalse(fails(clients.forNode(node(unused))).maybeExecuted());
    }

    @Test
    void aConnectionWithoutAnswerWasNotExecuted() {
        proxy.dropRequests = true;
        proxy.dropResponses = true;
        assertFalse(fails(remote).maybeExecuted());
        assertEquals(0, leader.executed());
    }

    @Test
    void aBrokenConnectionMayHaveBeenExecuted() {
        CountDownLatch end = new CountDownLatch(1);
        leader.behavior =
                result -> {
                    proxy.closeConnections();
                    await(end);
                    return result;
                };
        assertTrue(fails(remote).maybeExecuted());
        end.countDown();
        assertEquals(1, leader.executed());
    }

    @Test
    void aLostRequestOrResponseMayHaveBeenExecuted() {
        remote.create(TestLeader.command(1));
        proxy.dropResponses = true;
        assertTrue(fails(remote).maybeExecuted());
        assertEquals(2, leader.executed());
        proxy.dropRequests = true;
        assertTrue(fails(remote).maybeExecuted());
        assertEquals(2, leader.executed());
    }

    @Test
    void aStatusAloneDoesNotTellThatACallWasNotExecuted() throws IOException {
        for (Status.Code code :
                List.of(
                        Status.Code.UNAVAILABLE,
                        Status.Code.INVALID_ARGUMENT,
                        Status.Code.RESOURCE_EXHAUSTED)) {
            Server other =
                    ServerBuilder.forPort(Ports.free())
                            .addService(
                                    new LeaderServiceGrpc.LeaderServiceImplBase() {
                                        @Override
                                        public void create(
                                                CreateRequest request,
                                                StreamObserver<CreateReply> observer) {
                                            observer.onError(
                                                    Status.fromCode(code).asRuntimeException());
                                        }
                                    })
                            .build()
                            .start();
            try {
                assertTrue(fails(clients.forNode(node(other.getPort()))).maybeExecuted());
            } finally {
                other.shutdownNow();
            }
        }
    }

    @Test
    void anUnexpectedExceptionMayHaveBeenExecuted() {
        leader.behavior =
                result -> {
                    throw new IllegalArgumentException("bug");
                };
        assertTrue(fails(remote).maybeExecuted());
    }

    @Test
    void whatCannotBeSentWasNotExecuted() {
        CreateCommand large = TestLeader.command(1, "{}", new byte[RpcLimits.MAX_MESSAGE_BYTES]);
        assertFalse(
                assertThrows(LeaderCallException.class, () -> remote.create(large))
                        .maybeExecuted());
        CreateCommand incomplete = TestLeader.command(1, "", new byte[0]);
        assertFalse(
                assertThrows(LeaderCallException.class, () -> remote.create(incomplete))
                        .maybeExecuted());
        assertEquals(0, leader.executed());
    }

    @Test
    void afterClosingTheClientsNothingIsExecuted() {
        clients.close();
        assertFalse(fails(remote).maybeExecuted());
        assertFalse(
                assertThrows(LeaderCallException.class, () -> clients.forNode(node(1)))
                        .maybeExecuted());
    }

    @Test
    void aCallIsNeverExecutedTwiceWhileConnectionsBreak() throws Exception {
        AtomicInteger operations = new AtomicInteger();
        leader.behavior =
                result -> {
                    // Breaks the connection of all running calls, at different points of them.
                    if (operations.incrementAndGet() % 50 == 0) {
                        proxy.closeConnections();
                    }
                    return result;
                };
        AtomicInteger ids = new AtomicInteger();
        AtomicInteger succeeded = new AtomicInteger();
        AtomicInteger unknown = new AtomicInteger();
        Queue<String> notExecuted = new ConcurrentLinkedQueue<>();
        Runnable caller =
                () -> {
                    // Calls fail at once while there is no connection, so they do not count.
                    while (succeeded.get() + unknown.get() < 1_000) {
                        CreateCommand command = TestLeader.command(ids.incrementAndGet());
                        try {
                            remote.create(command);
                            succeeded.incrementAndGet();
                        } catch (LeaderCallException e) {
                            if (e.maybeExecuted()) {
                                unknown.incrementAndGet();
                            } else {
                                notExecuted.add(command.ref().messageId());
                            }
                        }
                    }
                };
        try (ExecutorService executor = Executors.newFixedThreadPool(8)) {
            List<Future<?>> callers = new ArrayList<>();
            for (int i = 0; i < 8; i++) {
                callers.add(executor.submit(caller));
            }
            for (Future<?> running : callers) {
                running.get();
            }
        }
        // Waits for operations that have lost their caller.
        server.close();
        leader.executions.forEach((id, count) -> assertEquals(1, count.get(), id));
        notExecuted.forEach(id -> assertFalse(leader.executions.containsKey(id), id));
        assertTrue(succeeded.get() > 0);
        assertTrue(unknown.get() > 0);
    }

    @Test
    void secretsAreNeitherLoggedNorInExceptions() {
        String secret = "secret-Kp52";
        CreateCommand command =
                TestLeader.command(1, secret, secret.getBytes(StandardCharsets.UTF_8));
        leader.behavior =
                result -> {
                    throw new IllegalStateException(secret, new IOException(secret));
                };
        Queue<String> logs = new ConcurrentLinkedQueue<>();
        Handler handler =
                new Handler() {
                    @Override
                    public void publish(LogRecord record) {
                        logs.add(new SimpleFormatter().format(record));
                    }

                    @Override
                    public void flush() {}

                    @Override
                    public void close() {}
                };
        Logger root = Logger.getLogger("");
        Level level = root.getLevel();
        root.setLevel(Level.ALL);
        root.addHandler(handler);
        LeaderCallException failure;
        try {
            failure = assertThrows(LeaderCallException.class, () -> remote.create(command));
        } finally {
            root.removeHandler(handler);
            root.setLevel(level);
        }
        StringWriter trace = new StringWriter();
        failure.printStackTrace(new PrintWriter(trace, true));
        logs.add(trace.toString());
        assertTrue(
                logs.stream().anyMatch(log -> log.contains("java.lang.IllegalStateException")),
                "the failure is logged");
        logs.forEach(log -> assertFalse(log.contains(secret), log));
    }

    static void await(CountDownLatch latch) {
        try {
            latch.await();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("the operation was interrupted", e);
        }
    }
}

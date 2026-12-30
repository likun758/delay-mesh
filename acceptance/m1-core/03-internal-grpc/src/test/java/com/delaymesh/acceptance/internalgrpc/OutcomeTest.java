// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.internalgrpc;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.delaymesh.common.NodeEndpoint;
import com.delaymesh.rpc.LeaderCallException;
import com.delaymesh.rpc.LeaderClients;
import com.delaymesh.rpc.LeaderOperations;
import com.delaymesh.rpc.RpcServer;
import com.delaymesh.rpc.proto.CancelRequest;
import com.delaymesh.rpc.proto.CreateRequest;
import com.delaymesh.rpc.proto.LeaderServiceGrpc;
import com.delaymesh.spi.storage.CreateResult;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.Metadata;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import java.io.IOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DynamicTest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestFactory;

/** Checks 2 and 4: whether a call has been executed, certainly not, or possibly. */
class OutcomeTest {
    private static final Metadata.Key<String> NOT_EXECUTED =
            Metadata.Key.of("delaymesh-not-executed", Metadata.ASCII_STRING_MARSHALLER);

    private final Leader leader = new Leader();

    /** The messages that a caller believes were not executed. */
    private final Set<String> notExecuted = ConcurrentHashMap.newKeySet();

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
        return assertThrows(LeaderCallException.class, () -> operations.create(Leader.command(1)));
    }

    /** Runs the call and checks how long it takes. */
    private static LeaderCallException failsAfterTheDeadline(LeaderOperations operations) {
        long start = System.nanoTime();
        LeaderCallException failure = fails(operations);
        long millis = Duration.ofNanos(System.nanoTime() - start).toMillis();
        assertTrue(millis > 2_500 && millis < 4_500, () -> "failed after " + millis + " ms");
        return failure;
    }

    @Test
    void aRefusedConnectionWasNotExecuted() throws IOException {
        int unused;
        try (ServerSocket socket = new ServerSocket(0, 1, InetAddress.getLoopbackAddress())) {
            unused = socket.getLocalPort();
        }
        LeaderOperations nobody = clients.forNode(new NodeEndpoint("node-2", "127.0.0.1", unused));
        assertFalse(fails(nobody).maybeExecuted());
        assertFalse(fails(nobody).maybeExecuted());
    }

    /** The connection is accepted, but nobody answers, so that no request can be sent. */
    @Test
    void aConnectionThatIsNeverReadyWasNotExecuted() {
        proxy.dropRequests = true;
        proxy.dropResponses = true;
        assertFalse(fails(remote).maybeExecuted());
        assertEquals(0, leader.executed.get());
    }

    @Test
    void aConnectionThatBreaksDuringTheCallMayHaveBeenExecuted() {
        CountDownLatch end = new CountDownLatch(1);
        leader.create =
                command -> {
                    proxy.closeConnections();
                    await(end);
                    return new CreateResult(CreateResult.Type.CREATED, null);
                };
        assertTrue(fails(remote).maybeExecuted());
        end.countDown();
        assertEquals(1, leader.executed.get());
    }

    @Test
    void aLostResponseMayHaveBeenExecuted() {
        remote.create(Leader.command(9));
        proxy.dropResponses = true;
        assertTrue(failsAfterTheDeadline(remote).maybeExecuted());
        assertEquals(2, leader.executed.get());
    }

    @Test
    void aLostRequestMayHaveBeenExecuted() {
        remote.create(Leader.command(9));
        proxy.dropRequests = true;
        assertTrue(failsAfterTheDeadline(remote).maybeExecuted());
        assertEquals(1, leader.executed.get());
    }

    @Test
    void aTimeoutMayHaveBeenExecutedAndDoesNotInterruptTheLeader() throws InterruptedException {
        AtomicBoolean completed = new AtomicBoolean();
        CountDownLatch done = new CountDownLatch(1);
        leader.create =
                command -> {
                    try {
                        Leader.sleep(3_500);
                        completed.set(true);
                        return new CreateResult(CreateResult.Type.CREATED, null);
                    } finally {
                        done.countDown();
                    }
                };
        assertTrue(failsAfterTheDeadline(remote).maybeExecuted());
        done.await();
        assertTrue(completed.get(), "the operation was interrupted");
    }

    /** Also exceptions that look like a rejected request, and a missing result. */
    @TestFactory
    Stream<DynamicTest> anUnexpectedExceptionMayHaveBeenExecuted() {
        List<RuntimeException> exceptions = new ArrayList<>();
        exceptions.add(new IllegalStateException("bug"));
        exceptions.add(new IllegalArgumentException("bug"));
        exceptions.add(new RejectedExecutionException("bug"));
        exceptions.add(Status.INVALID_ARGUMENT.asRuntimeException());
        exceptions.add(Status.RESOURCE_EXHAUSTED.asRuntimeException());
        exceptions.add(null);
        return exceptions.stream()
                .map(exception ->
                        DynamicTest.dynamicTest(
                                exception == null ? "no result" : exception.toString(),
                                () -> {
                                    leader.create =
                                            command -> {
                                                if (exception == null) {
                                                    return null;
                                                }
                                                throw exception;
                                            };
                                    assertTrue(fails(remote).maybeExecuted());
                                }));
    }

    /**
     * Requests that wait in the buffers of the client are still sent when the connection works
     * again, even if their deadline has passed. Only a few of them are complete enough to be
     * executed. Whether there are any depends on the size of the requests and of the buffers.
     */
    @Test
    void aRequestThatIsStuckOnItsWayMayBeExecutedLater() throws Exception {
        try (ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
            List<Future<?>> connections = new ArrayList<>();
            for (int size = 400; size <= 1_100; size += 100) {
                int payload = size;
                connections.add(
                        executor.submit(() -> {
                            resumeAfterTheDeadline(payload);
                            return null;
                        }));
            }
            for (Future<?> connection : connections) {
                connection.get();
            }
        }
        for (String id : notExecuted) {
            assertFalse(leader.executions.containsKey(id), () -> id + " was executed");
        }
    }

    private void resumeAfterTheDeadline(int payload) throws Exception {
        try (TcpProxy slow = new TcpProxy(server.port());
                LeaderClients client = LeaderClients.create()) {
            LeaderOperations operations = client.forNode(node(slow.port()));
            operations.create(Leader.command(payload));
            slow.stalled = true;
            try (ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
                for (int i = 1; i <= 900; i++) {
                    long snowflake = payload * 1_000L + i;
                    executor.submit(() -> outcome(operations, snowflake, new byte[payload]));
                }
            }
            int before = leader.executed.get();
            // Slowly, or the server receives the cancellation together with the request.
            slow.pause = 40;
            slow.stalled = false;
            Waiting.until(
                    Duration.ofSeconds(10),
                    () -> leader.executed.get() > before,
                    "requests arrive");
            Leader.sleep(4_000);
        }
    }

    @Test
    void afterClosingTheClientsNothingIsExecuted() {
        clients.close();
        assertFalse(fails(remote).maybeExecuted());
        assertEquals(0, leader.executed.get());
    }

    @TestFactory
    Stream<DynamicTest> invalidRequestsAreRejectedBeforeTheyAreExecuted() {
        CreateRequest valid =
                CreateRequest.newBuilder()
                        .setMessageId("7-1")
                        .setSinkType("http")
                        .setSinkConfig("{}")
                        .setDestination("d")
                        .setCreatedAt(1)
                        .setDeliverAt(2)
                        .build();
        Map<String, CreateRequest> requests = new HashMap<>();
        requests.put("empty", CreateRequest.getDefaultInstance());
        requests.put("malformed message_id", valid.toBuilder().setMessageId("7").build());
        requests.put("no message_id", valid.toBuilder().clearMessageId().build());
        requests.put("no sink_type", valid.toBuilder().clearSinkType().build());
        requests.put("no sink_config", valid.toBuilder().clearSinkConfig().build());
        requests.put("no destination", valid.toBuilder().clearDestination().build());
        requests.put("no created_at", valid.toBuilder().clearCreatedAt().build());
        requests.put("no deliver_at", valid.toBuilder().clearDeliverAt().build());
        return Stream.concat(
                requests.entrySet().stream()
                        .map(e ->
                                DynamicTest.dynamicTest(
                                        "create: " + e.getKey(),
                                        () ->
                                                assertNotExecuted(
                                                        stub -> stub.create(e.getValue())))),
                Stream.of("", "7", "x-1")
                        .map(id ->
                                DynamicTest.dynamicTest(
                                        "cancel: '" + id + "'",
                                        () ->
                                                assertNotExecuted(stub ->
                                                        stub.cancel(
                                                                CancelRequest.newBuilder()
                                                                        .setMessageId(id)
                                                                        .build())))));
    }

    private interface Call {
        Object run(LeaderServiceGrpc.LeaderServiceBlockingStub stub);
    }

    private void assertNotExecuted(Call call) {
        ManagedChannel channel =
                ManagedChannelBuilder.forAddress("127.0.0.1", server.port()).usePlaintext().build();
        try {
            StatusRuntimeException failure =
                    assertThrows(
                            StatusRuntimeException.class,
                            () -> call.run(LeaderServiceGrpc.newBlockingStub(channel)));
            assertEquals("1", failure.getTrailers().get(NOT_EXECUTED));
            assertEquals(0, leader.executed.get());
        } finally {
            channel.shutdownNow();
        }
    }

    /** The strongest check: what the caller believes agrees with what the Leader has done. */
    @Test
    void aCallIsNeverExecutedTwiceWhileConnectionsBreak() throws Exception {
        int calls = 1000;
        leader.create =
                command -> {
                    Leader.sleep(command.ref().messageId().hashCode() & 3);
                    return new CreateResult(CreateResult.Type.CREATED, null);
                };
        AtomicBoolean finished = new AtomicBoolean();
        Thread breaker =
                Thread.ofVirtual()
                        .start(() -> {
                            Random random = new Random(7);
                            while (!finished.get()) {
                                Leader.sleep(5 + random.nextInt(60));
                                proxy.closeConnections();
                            }
                        });
        Map<String, Integer> outcomes = new HashMap<>();
        try (ExecutorService executor = Executors.newFixedThreadPool(8)) {
            List<Future<String>> results = new ArrayList<>();
            for (int i = 0; i < calls; i++) {
                long snowflake = i + 1;
                results.add(executor.submit(() -> outcome(remote, snowflake, new byte[10])));
            }
            for (Future<String> result : results) {
                outcomes.merge(result.get(), 1, Integer::sum);
            }
        }
        finished.set(true);
        breaker.join();
        // An operation may still be starting when the caller already knows that it has failed.
        Leader.sleep(200);
        for (int i = 1; i <= calls; i++) {
            int executions = leader.executions.getOrDefault("7-" + i, 0);
            assertTrue(executions <= 1, "message " + i + " was executed " + executions + " times");
            if (notExecuted.contains("7-" + i)) {
                assertEquals(0, executions, "message " + i + " was reported as not executed");
            }
        }
        assertTrue(outcomes.getOrDefault("executed", 0) > 100, outcomes::toString);
        assertTrue(outcomes.getOrDefault("unknown", 0) > 0, outcomes::toString);
    }

    private String outcome(LeaderOperations operations, long snowflake, byte[] payload) {
        try {
            operations.create(Leader.command(snowflake, "{}", payload));
            return "executed";
        } catch (LeaderCallException e) {
            if (e.maybeExecuted()) {
                return "unknown";
            }
            notExecuted.add("7-" + snowflake);
            // Gives the client the time to connect again.
            Leader.sleep(20);
            return "not executed";
        }
    }

    static void await(CountDownLatch latch) {
        try {
            latch.await();
        } catch (InterruptedException e) {
            throw new IllegalStateException(e);
        }
    }
}

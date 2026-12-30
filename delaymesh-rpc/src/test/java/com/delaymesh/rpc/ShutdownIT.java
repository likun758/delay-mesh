// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.rpc;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.delaymesh.common.NodeEndpoint;
import com.delaymesh.spi.storage.CreateCommand;
import io.grpc.Status;
import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** Stopping waits for running operations, but not forever, and leaves no threads behind. */
class ShutdownIT {
    private final TestLeader leader = new TestLeader();
    private final CountDownLatch started = new CountDownLatch(1);
    private final CountDownLatch end = new CountDownLatch(1);
    private final CompletableFuture<Boolean> interrupted = new CompletableFuture<>();
    private RpcServer server;
    private LeaderClients clients;
    private LeaderOperations remote;

    @BeforeEach
    void start() throws IOException {
        leader.behavior =
                result -> {
                    started.countDown();
                    try {
                        end.await();
                        interrupted.complete(false);
                    } catch (InterruptedException e) {
                        interrupted.complete(true);
                    }
                    return result;
                };
        server = RpcServer.create(Ports.free(), leader);
        server.start();
        clients = LeaderClients.create();
        remote = clients.forNode(new NodeEndpoint("node-1", "127.0.0.1", server.port()));
    }

    @AfterEach
    void stop() {
        end.countDown();
        server.close();
        clients.close();
    }

    @Test
    void waitsForAnOperationWhoseCallerHasGivenUp() throws Exception {
        LeaderCallException timeout =
                assertThrows(LeaderCallException.class, () -> remote.create(TestLeader.command(1)));
        assertTrue(timeout.maybeExecuted());
        CompletableFuture<Void> closing = CompletableFuture.runAsync(server::close);
        assertThrows(TimeoutException.class, () -> closing.get(500, TimeUnit.MILLISECONDS));
        assertFalse(
                assertThrows(LeaderCallException.class, () -> remote.create(TestLeader.command(2)))
                        .maybeExecuted());
        end.countDown();
        closing.get(3, TimeUnit.SECONDS);
        assertFalse(interrupted.get(1, TimeUnit.SECONDS));
        assertEquals(1, leader.executed());
    }

    @Test
    void stopsByForceAndLeavesNoThreads() throws Exception {
        CompletableFuture<LeaderCallException> running =
                CompletableFuture.supplyAsync(() ->
                        assertThrows(
                                LeaderCallException.class,
                                () -> remote.create(TestLeader.command(1))));
        started.await();
        List<Thread> threads =
                Thread.getAllStackTraces().keySet().stream()
                        .filter(thread -> thread.getName().startsWith("delaymesh-rpc-"))
                        .toList();
        assertFalse(threads.isEmpty());
        long start = System.nanoTime();
        server.close();
        long millis = Duration.ofNanos(System.nanoTime() - start).toMillis();
        assertTrue(millis > 4_500 && millis < 8_000, () -> "closing took " + millis + " ms");
        assertTrue(running.get(1, TimeUnit.SECONDS).maybeExecuted());
        assertTrue(interrupted.get(1, TimeUnit.SECONDS));
        clients.close();
        for (Thread thread : threads) {
            assertTrue(thread.join(Duration.ofSeconds(5)), () -> thread.getName() + " still runs");
        }
    }

    @Test
    void aPortInUseIsReportedAndClosingIsStillPossible() {
        RpcServer second = RpcServer.create(server.port(), leader);
        assertThrows(IOException.class, second::start);
        second.close();
        second.close();
    }

    /** Many rounds, because gRPC must be interrupted while it starts the calls. */
    @Test
    void interruptingTheCloseOfTheClientsLeavesNoCallerWaiting() throws Exception {
        leader.behavior = result -> result;
        for (int round = 0; round < 100; round++) {
            LeaderClients interrupted = LeaderClients.create();
            LeaderOperations operations =
                    interrupted.forNode(new NodeEndpoint("node-1", "localhost", server.port()));
            CountDownLatch calling = new CountDownLatch(64);
            List<Thread> callers = new ArrayList<>();
            for (int i = 1; i <= 64; i++) {
                CreateCommand command = TestLeader.command(i);
                callers.add(
                        Thread.ofPlatform()
                                .daemon()
                                .start(() -> {
                                    calling.countDown();
                                    try {
                                        operations.create(command);
                                    } catch (LeaderCallException e) {
                                        // Either outcome is fine, as long as the call ends.
                                    }
                                }));
            }
            calling.await();
            Thread.currentThread().interrupt();
            long start = System.nanoTime();
            interrupted.close();
            long millis = Duration.ofNanos(System.nanoTime() - start).toMillis();
            assertTrue(Thread.interrupted(), "the interrupt is lost");
            assertTrue(millis < 4_000, () -> "closing took " + millis + " ms");
            for (Thread caller : callers) {
                assertTrue(caller.join(Duration.ofSeconds(5)), "a caller still waits");
            }
        }
    }

    @Test
    void anInterruptedCallerDoesNotWaitForTheReply() throws Exception {
        CompletableFuture<Boolean> flag = new CompletableFuture<>();
        CompletableFuture<LeaderCallException> failure = new CompletableFuture<>();
        Thread caller =
                Thread.ofVirtual()
                        .start(() -> {
                            try {
                                remote.create(TestLeader.command(1));
                            } catch (LeaderCallException e) {
                                failure.complete(e);
                            }
                            flag.complete(Thread.currentThread().isInterrupted());
                        });
        started.await();
        caller.interrupt();
        LeaderCallException e = failure.get(20, TimeUnit.SECONDS);
        assertEquals(Status.Code.CANCELLED, Status.fromThrowable(e.getCause()).getCode());
        assertTrue(e.maybeExecuted());
        assertTrue(flag.get(1, TimeUnit.SECONDS), "the interrupt is lost");
    }

    @Test
    void interruptingTheCloseOfTheServerStopsItByForce() throws Exception {
        CompletableFuture<LeaderCallException> running =
                CompletableFuture.supplyAsync(() ->
                        assertThrows(
                                LeaderCallException.class,
                                () -> remote.create(TestLeader.command(1))));
        started.await();
        Thread.currentThread().interrupt();
        server.close();
        assertTrue(Thread.interrupted(), "the interrupt is lost");
        assertTrue(running.get(2, TimeUnit.SECONDS).maybeExecuted());
        assertTrue(interrupted.get(1, TimeUnit.SECONDS));
    }
}

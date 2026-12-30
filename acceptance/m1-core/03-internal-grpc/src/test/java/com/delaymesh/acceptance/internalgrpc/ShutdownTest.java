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
import com.delaymesh.spi.storage.CreateResult;
import java.io.IOException;
import java.net.Inet4Address;
import java.net.InetAddress;
import java.net.NetworkInterface;
import java.time.Duration;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Isolated;

/** Check 6: stopping waits for running requests and leaves no threads behind. */
@Isolated("looks at all threads of the process")
class ShutdownTest {
    private static final String PREFIX = "delaymesh-rpc-";

    /** Threads that the JDK and Netty start when they need them. */
    private static final List<String> OTHER_THREADS =
            List.of(
                    "ForkJoinPool",
                    "VirtualThread",
                    "CompletableFuture",
                    "Common-Cleaner",
                    "globalEventExecutor");

    private final Leader leader = new Leader();

    private static LeaderOperations remote(LeaderClients clients, RpcServer server) {
        return clients.forNode(new NodeEndpoint("node-1", "127.0.0.1", server.port()));
    }

    private static Duration timeToClose(RpcServer server) {
        long start = System.nanoTime();
        server.close();
        return Duration.ofNanos(System.nanoTime() - start);
    }

    @Test
    void waitsForRunningRequestsButAcceptsNoNewOnes() throws Exception {
        CountDownLatch started = new CountDownLatch(1);
        leader.create =
                command -> {
                    started.countDown();
                    Leader.sleep(1_500);
                    return new CreateResult(CreateResult.Type.CREATED, null);
                };
        RpcServer server = RpcServer.create(Ports.free(), leader);
        server.start();
        try (LeaderClients clients = LeaderClients.create()) {
            LeaderOperations remote = remote(clients, server);
            CompletableFuture<CreateResult> running =
                    CompletableFuture.supplyAsync(() -> remote.create(Leader.command(1)));
            started.await();
            CompletableFuture<Duration> closing =
                    CompletableFuture.supplyAsync(() -> timeToClose(server));
            Leader.sleep(500);
            LeaderCallException rejected =
                    assertThrows(LeaderCallException.class, () -> remote.create(Leader.command(2)));
            assertFalse(rejected.maybeExecuted());
            assertEquals(CreateResult.Type.CREATED, running.get(3, TimeUnit.SECONDS).type());
            assertTrue(closing.get(3, TimeUnit.SECONDS).toMillis() < 3_000);
            assertEquals(1, leader.executed.get());
            server.close();
        }
    }

    @Test
    void doesNotWaitForeverAndLeavesNoThreads() throws Exception {
        CountDownLatch started = new CountDownLatch(1);
        CountDownLatch end = new CountDownLatch(1);
        leader.create =
                command -> {
                    started.countDown();
                    try {
                        end.await();
                    } catch (InterruptedException e) {
                        // Stopping by force may interrupt the operation.
                        Thread.currentThread().interrupt();
                    }
                    return new CreateResult(CreateResult.Type.CREATED, null);
                };
        Set<Thread> before = Thread.getAllStackTraces().keySet();
        RpcServer server = RpcServer.create(Ports.free(), leader);
        server.start();
        LeaderClients clients = LeaderClients.create();
        LeaderOperations remote = remote(clients, server);
        CompletableFuture<Void> running =
                CompletableFuture.runAsync(() ->
                        assertThrows(
                                LeaderCallException.class, () -> remote.create(Leader.command(1))));
        started.await();
        assertFalse(threads(PREFIX).isEmpty(), "threads have other names");
        assertEquals(
                List.of(),
                Thread.getAllStackTraces().keySet().stream()
                        .filter(thread -> !before.contains(thread))
                        .map(Thread::getName)
                        .filter(name -> !name.startsWith(PREFIX))
                        .filter(name -> OTHER_THREADS.stream().noneMatch(name::startsWith))
                        .toList(),
                "threads with other names");
        Duration closing = timeToClose(server);
        assertTrue(
                closing.toMillis() > 4_000 && closing.toMillis() < 8_000,
                () -> "closing took " + closing);
        running.get(3, TimeUnit.SECONDS);
        end.countDown();
        clients.close();
        clients.close();
        Waiting.until(
                Duration.ofSeconds(5), () -> threads(PREFIX).isEmpty(), "all threads have ended");
    }

    /** The other nodes do not connect to the loopback address. */
    @Test
    void listensOnAllInterfaces() throws IOException {
        try (RpcServer server = RpcServer.create(Ports.free(), leader);
                LeaderClients clients = LeaderClients.create()) {
            server.start();
            for (NetworkInterface network :
                    Collections.list(NetworkInterface.getNetworkInterfaces())) {
                // The address of a VPN is often not reachable from the same machine.
                if (network.isUp() && !network.isPointToPoint()) {
                    for (InetAddress address : Collections.list(network.getInetAddresses())) {
                        if (address instanceof Inet4Address) {
                            String host = address.getHostAddress();
                            clients.forNode(new NodeEndpoint(host, host, server.port()))
                                    .create(Leader.command(1));
                        }
                    }
                }
            }
        }
    }

    private static List<String> threads(String prefix) {
        return Thread.getAllStackTraces().keySet().stream()
                .map(Thread::getName)
                .filter(name -> name.startsWith(prefix))
                .toList();
    }

    @Test
    void reportsAPortThatIsInUse() throws IOException {
        RpcServer first = RpcServer.create(Ports.free(), leader);
        first.start();
        try (RpcServer second = RpcServer.create(first.port(), leader)) {
            assertThrows(IOException.class, second::start);
        } finally {
            first.close();
        }
    }
}

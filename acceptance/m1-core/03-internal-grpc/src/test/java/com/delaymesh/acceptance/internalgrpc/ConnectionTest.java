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
import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Execution;
import org.junit.jupiter.api.parallel.ExecutionMode;

/** Check 5: when connections are reused, replaced and given up. The slow tests run together. */
@Execution(ExecutionMode.CONCURRENT)
class ConnectionTest {

    private static RpcServer server(int port, Leader leader) throws IOException {
        RpcServer server = RpcServer.create(port, leader);
        server.start();
        return server;
    }

    private static NodeEndpoint node(int port) {
        return new NodeEndpoint("node-1", "127.0.0.1", port);
    }

    @Test
    void aNodeHasOneConnection() throws IOException {
        try (RpcServer server = server(Ports.free(), new Leader());
                TcpProxy proxy = new TcpProxy(server.port());
                LeaderClients clients = LeaderClients.create()) {
            for (int i = 1; i <= 50; i++) {
                clients.forNode(node(proxy.port())).create(Leader.command(i));
            }
            assertEquals(1, proxy.accepted());
        }
    }

    @Test
    void aNewAddressReplacesTheOldOneWithoutBreakingItsCalls() throws Exception {
        Leader former = new Leader();
        Leader current = new Leader();
        CountDownLatch started = new CountDownLatch(1);
        CountDownLatch end = new CountDownLatch(1);
        former.create =
                command -> {
                    started.countDown();
                    try {
                        end.await();
                    } catch (InterruptedException e) {
                        throw new IllegalStateException(e);
                    }
                    return new CreateResult(CreateResult.Type.CREATED, null);
                };
        try (RpcServer first = server(Ports.free(), former);
                RpcServer second = server(Ports.free(), current);
                TcpProxy proxy = new TcpProxy(first.port());
                LeaderClients clients = LeaderClients.create()) {
            LeaderOperations old = clients.forNode(node(proxy.port()));
            CompletableFuture<CreateResult> running =
                    CompletableFuture.supplyAsync(() -> old.create(Leader.command(1)));
            started.await();
            clients.forNode(node(second.port())).create(Leader.command(2));
            assertEquals(1, current.executed.get());
            assertEquals(1, former.executed.get());
            assertEquals(1, proxy.open(), "the old connection was closed during a call");

            LeaderCallException replaced =
                    assertThrows(LeaderCallException.class, () -> old.create(Leader.command(3)));
            assertFalse(replaced.maybeExecuted());
            assertEquals(1, former.executed.get());

            end.countDown();
            assertEquals(CreateResult.Type.CREATED, running.get(3, TimeUnit.SECONDS).type());
            Waiting.until(
                    Duration.ofSeconds(5), () -> proxy.open() == 0, "the old connection is closed");
        }
    }

    @Test
    void aNodeThatComesBackIsReachedAgainSoon() throws IOException {
        Leader leader = new Leader();
        RpcServer first = server(Ports.free(), leader);
        int port = first.port();
        try (LeaderClients clients = LeaderClients.create()) {
            LeaderOperations remote = clients.forNode(node(port));
            remote.create(Leader.command(1));
            first.close();
            // The client may need a moment to notice it. Until then, the result is unknown.
            Leader.sleep(200);
            // Long enough for the default backoff to exceed the limit below.
            long end = System.nanoTime() + Duration.ofSeconds(20).toNanos();
            while (System.nanoTime() < end) {
                assertFalse(
                        assertThrows(
                                        LeaderCallException.class,
                                        () -> remote.create(Leader.command(2)))
                                .maybeExecuted());
                Leader.sleep(100);
            }
            try (RpcServer second = server(port, leader)) {
                assertEquals(port, second.port());
                Waiting.until(Duration.ofSeconds(3), () -> succeeds(remote), "a call succeeds");
            }
        }
    }

    private static boolean succeeds(LeaderOperations remote) {
        try {
            remote.create(Leader.command(3));
            return true;
        } catch (LeaderCallException e) {
            return false;
        }
    }

    /** Fails if the server considers the pings of the client as an attack. */
    @Test
    void anIdleConnectionStaysOpen() throws IOException {
        try (RpcServer server = server(Ports.free(), new Leader());
                TcpProxy proxy = new TcpProxy(server.port());
                LeaderClients clients = LeaderClients.create()) {
            LeaderOperations remote = clients.forNode(node(proxy.port()));
            remote.create(Leader.command(1));
            Leader.sleep(35_000);
            assertEquals(1, proxy.open());
            remote.create(Leader.command(2));
            assertEquals(1, proxy.accepted());
        }
    }

    @Test
    void anIdleConnectionWithoutAnswersIsClosedAndReplaced() throws IOException {
        try (RpcServer server = server(Ports.free(), new Leader());
                TcpProxy proxy = new TcpProxy(server.port());
                LeaderClients clients = LeaderClients.create()) {
            LeaderOperations remote = clients.forNode(node(proxy.port()));
            remote.create(Leader.command(1));
            proxy.freezeConnections();
            assertEquals(1, proxy.frozen());
            Waiting.until(
                    Duration.ofSeconds(20), () -> proxy.frozen() == 0, "the connection is closed");
            Waiting.until(Duration.ofSeconds(3), () -> succeeds(remote), "a call succeeds");
            assertTrue(proxy.accepted() > 1);
        }
    }
}

// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.rpc;

import com.delaymesh.common.ClusterAdmin;
import io.grpc.Server;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import io.grpc.netty.shaded.io.netty.channel.EventLoopGroup;
import io.grpc.netty.shaded.io.netty.channel.socket.nio.NioServerSocketChannel;
import java.io.IOException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/** Receives requests with gRPC, and executes each one in a virtual thread. */
final class GrpcRpcServer implements RpcServer {
    private static final int MAX_CONCURRENT_REQUESTS = 2_000;

    private final EventLoopGroup eventLoops =
            RpcThreads.eventLoops("server-io", Runtime.getRuntime().availableProcessors());
    private final ExecutorService executor = RpcThreads.virtualThreads("server");
    private final RequestGate gate = new RequestGate(MAX_CONCURRENT_REQUESTS);
    private final AtomicBoolean closed = new AtomicBoolean();
    private final Server server;
    private volatile int port;

    /**
     * @param admin null to accept no requests to the Controller
     */
    GrpcRpcServer(int port, LeaderOperations operations, ClusterAdmin admin) {
        this.port = port;
        RequestHandler handler = new RequestHandler(gate);
        NettyServerBuilder builder =
                NettyServerBuilder.forPort(port)
                        .bossEventLoopGroup(eventLoops)
                        .workerEventLoopGroup(eventLoops)
                        .channelType(NioServerSocketChannel.class)
                        .executor(executor)
                        .permitKeepAliveTime(
                                RpcLimits.MIN_KEEP_ALIVE_INTERVAL.toSeconds(), TimeUnit.SECONDS)
                        .permitKeepAliveWithoutCalls(true)
                        .maxInboundMessageSize(RpcLimits.MAX_MESSAGE_BYTES)
                        .intercept(new RequestTracing.Receiver())
                        .addService(new LeaderService(operations, handler));
        if (admin != null) {
            builder.addService(new ControllerService(admin, handler));
        }
        this.server = builder.build();
    }

    @Override
    public void start() throws IOException {
        server.start();
        port = server.getPort();
    }

    @Override
    public int port() {
        return port;
    }

    @Override
    public void close() {
        if (closed.getAndSet(true)) {
            return;
        }
        long end = System.nanoTime() + RpcLimits.CLOSE_TIMEOUT.toNanos();
        // First the gate, so that requests on their way are rejected as not executed.
        gate.close();
        server.shutdown();
        try {
            // gRPC does not wait for operations whose caller has given up, so the gate does.
            gate.awaitEmpty(end - System.nanoTime());
            server.awaitTermination(end - System.nanoTime(), TimeUnit.NANOSECONDS);
        } catch (InterruptedException e) {
            // Do not wait any longer for the operations.
            Thread.currentThread().interrupt();
        }
        server.shutdownNow();
        // The connections need the event loops until they are closed.
        Uninterruptible.await(
                RpcLimits.FORCED_CLOSE_SECONDS,
                TimeUnit.SECONDS,
                nanos -> server.awaitTermination(nanos, TimeUnit.NANOSECONDS));
        executor.shutdownNow();
        RpcThreads.stop(eventLoops);
    }
}

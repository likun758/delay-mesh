// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.rpc;

import com.delaymesh.common.NodeCountMismatchException;
import com.delaymesh.common.NodeEndpoint;
import com.delaymesh.common.NotControllerException;
import io.grpc.ConnectivityState;
import io.grpc.ManagedChannel;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;
import io.grpc.netty.shaded.io.netty.channel.ChannelOption;
import io.grpc.netty.shaded.io.netty.channel.EventLoopGroup;
import io.grpc.netty.shaded.io.netty.channel.socket.nio.NioSocketChannel;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.TimeUnit;

/** Keeps one connection for each node. */
final class GrpcLeaderClients implements LeaderClients {
    private static final int IO_THREADS = 2;
    private static final int CONNECT_TIMEOUT_MILLIS = 1_000;

    /**
     * At most 1 second may pass between two attempts. This is less, because an attempt takes time
     * as well, and because all calls fail until a connection that broke while it was made is back.
     */
    private static final long RECONNECT_INTERVAL_MILLIS = 250;

    private static final long IDLE_TIMEOUT_MINUTES = 30;

    private final EventLoopGroup eventLoops = RpcThreads.eventLoops("client-io", IO_THREADS);
    private final ExecutorService executor = RpcThreads.virtualThreads("client");

    /** Counts the calls without limiting them, so that closing can wait for them. */
    private final RequestGate calls = new RequestGate(Integer.MAX_VALUE);

    // Guarded by this. Closing connections happens outside of the lock.
    private final Map<String, RemoteLeader> leaders = new HashMap<>();
    private final List<ManagedChannel> replaced = new ArrayList<>();
    private boolean closed;

    GrpcLeaderClients() {
        // Does not block: connections are made by the same event loops.
        eventLoops.scheduleWithFixedDelay(
                this::reconnect,
                RECONNECT_INTERVAL_MILLIS,
                RECONNECT_INTERVAL_MILLIS,
                TimeUnit.MILLISECONDS);
    }

    @Override
    public LeaderOperations forNode(NodeEndpoint endpoint) {
        return leaderAt(endpoint);
    }

    @Override
    public List<String> shrink(NodeEndpoint controller, int nodeCount)
            throws NotControllerException, NodeCountMismatchException {
        return leaderAt(controller).shrink(nodeCount);
    }

    private RemoteLeader leaderAt(NodeEndpoint endpoint) {
        RemoteLeader former;
        RemoteLeader leader;
        synchronized (this) {
            if (closed) {
                throw new LeaderCallException(
                        false, new IllegalStateException("the clients are closed"));
            }
            former = leaders.get(endpoint.nodeId());
            if (former != null && former.endpoint().equals(endpoint)) {
                return former;
            }
            leader = new RemoteLeader(endpoint, newChannel(endpoint), calls);
            leaders.put(endpoint.nodeId(), leader);
            if (former != null) {
                replaced.removeIf(ManagedChannel::isTerminated);
                replaced.add(former.channel());
            }
        }
        if (former != null) {
            // Its running calls continue.
            former.channel().shutdown();
        }
        return leader;
    }

    private ManagedChannel newChannel(NodeEndpoint endpoint) {
        try {
            return buildChannel(endpoint);
        } catch (IllegalArgumentException e) {
            // gRPC does not accept the host.
            throw new LeaderCallException(false, e);
        }
    }

    private ManagedChannel buildChannel(NodeEndpoint endpoint) {
        return NettyChannelBuilder.forAddress(endpoint.host(), endpoint.grpcPort())
                .usePlaintext()
                // The proxy settings of the JVM are meant for connections to the outside.
                .proxyDetector(address -> null)
                .eventLoopGroup(eventLoops)
                .channelType(NioSocketChannel.class)
                .executor(executor)
                .offloadExecutor(executor)
                .intercept(new RequestTracing.Sender())
                .withOption(ChannelOption.CONNECT_TIMEOUT_MILLIS, CONNECT_TIMEOUT_MILLIS)
                .keepAliveTime(RpcLimits.KEEP_ALIVE_INTERVAL.toSeconds(), TimeUnit.SECONDS)
                .keepAliveTimeout(RpcLimits.KEEP_ALIVE_TIMEOUT.toSeconds(), TimeUnit.SECONDS)
                .keepAliveWithoutCalls(true)
                .idleTimeout(IDLE_TIMEOUT_MINUTES, TimeUnit.MINUTES)
                .maxInboundMessageSize(RpcLimits.MAX_MESSAGE_BYTES)
                // Only the router repeats a call. gRPC could execute it twice.
                .disableRetry()
                .disableServiceConfigLookUp()
                .build();
    }

    /** Shortens the backoff of gRPC, which grows to 2 minutes and cannot be configured. */
    private void reconnect() {
        List<ManagedChannel> channels;
        synchronized (this) {
            channels = leaders.values().stream().map(RemoteLeader::channel).toList();
        }
        for (ManagedChannel channel : channels) {
            if (channel.getState(false) == ConnectivityState.TRANSIENT_FAILURE) {
                channel.resetConnectBackoff();
            }
        }
    }

    @Override
    public void close() {
        List<ManagedChannel> channels;
        synchronized (this) {
            if (closed) {
                return;
            }
            closed = true;
            channels = new ArrayList<>(replaced);
            leaders.values().forEach(leader -> channels.add(leader.channel()));
        }
        calls.close();
        channels.forEach(ManagedChannel::shutdown);
        boolean ended = false;
        try {
            ended = calls.awaitEmpty(RpcLimits.CLOSE_TIMEOUT.toNanos());
        } catch (InterruptedException e) {
            // Do not wait any longer for replies.
            Thread.currentThread().interrupt();
        }
        channels.forEach(ManagedChannel::shutdownNow);
        // Without event loops gRPC cannot end a call, and its caller would wait for its limit.
        if (!ended) {
            Uninterruptible.await(
                    RpcLimits.FORCED_CLOSE_SECONDS, TimeUnit.SECONDS, calls::awaitEmpty);
        }
        Uninterruptible.await(
                RpcLimits.FORCED_CLOSE_SECONDS,
                TimeUnit.SECONDS,
                nanos -> awaitTermination(channels, nanos));
        executor.shutdown();
        RpcThreads.stop(eventLoops);
    }

    private static boolean awaitTermination(List<ManagedChannel> channels, long nanos)
            throws InterruptedException {
        long end = System.nanoTime() + nanos;
        for (ManagedChannel channel : channels) {
            if (!channel.awaitTermination(end - System.nanoTime(), TimeUnit.NANOSECONDS)) {
                return false;
            }
        }
        return true;
    }
}

// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.rpc;

import io.grpc.netty.shaded.io.netty.channel.EventLoopGroup;
import io.grpc.netty.shaded.io.netty.channel.MultiThreadIoEventLoopGroup;
import io.grpc.netty.shaded.io.netty.channel.nio.NioIoHandler;
import io.grpc.netty.shaded.io.netty.util.concurrent.DefaultThreadFactory;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

/**
 * Creates the threads of this module. The shared ones of gRPC are not used, because they have other
 * names and stay for a while after everything is closed.
 */
final class RpcThreads {
    private static final String PREFIX = "delaymesh-rpc-";

    private RpcThreads() {}

    /** Creates the threads that do the network I/O. They start when they are needed. */
    static EventLoopGroup eventLoops(String name, int threads) {
        return new MultiThreadIoEventLoopGroup(
                threads, new DefaultThreadFactory(PREFIX + name, true), NioIoHandler.newFactory());
    }

    static ExecutorService virtualThreads(String name) {
        return Executors.newThreadPerTaskExecutor(
                Thread.ofVirtual().name(PREFIX + name + "-", 0).factory());
    }

    /** Ends the threads without the pause that Netty makes by default. */
    static void stop(EventLoopGroup eventLoops) {
        eventLoops.shutdownGracefully(0, 2, TimeUnit.SECONDS);
    }
}

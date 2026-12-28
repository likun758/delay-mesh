// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.storage.redis;

import io.lettuce.core.AbstractRedisClient;
import io.lettuce.core.ClientOptions;
import io.lettuce.core.MaintNotificationsConfig;
import io.lettuce.core.RedisURI;
import io.lettuce.core.SocketOptions;
import io.lettuce.core.TimeoutOptions;
import io.lettuce.core.metrics.CommandLatencyRecorder;
import io.lettuce.core.protocol.ProtocolVersion;
import io.lettuce.core.resource.ClientResources;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

/** What the Lettuce clients for all modes have in common. */
final class LettuceClients {
    private static final int THREADS = 2;

    /** More commands than there are callers waiting for them. Further ones are rejected. */
    private static final int MAX_WAITING_COMMANDS = 16_384;

    /** For each of the two steps of closing a client. */
    private static final long CLOSE_MILLIS = 1_000;

    private LettuceClients() {}

    /** Creates the threads. The plugin does not share them, so that it can end them. */
    static ClientResources newResources() {
        return ClientResources.builder()
                .ioThreadPoolSize(THREADS)
                .computationThreadPoolSize(THREADS)
                .reconnectDelay(new ReconnectDelay())
                .commandLatencyRecorder(CommandLatencyRecorder.disabled())
                .build();
    }

    static void configure(ClientOptions.Builder options) {
        options.autoReconnect(true)
                // A command whose connection breaks fails and is never sent again. Otherwise a
                // script could run twice, or after its caller was told that it has failed.
                .disconnectedBehavior(ClientOptions.DisconnectedBehavior.REJECT_COMMANDS)
                .replayFilter(command -> true)
                .requestQueueSize(MAX_WAITING_COMMANDS)
                // Only RedisLink limits the time, because it resets the connection afterwards.
                .timeoutOptions(TimeoutOptions.builder().timeoutCommands(false).build())
                .maintNotificationsConfig(MaintNotificationsConfig.disabled())
                .socketOptions(
                        SocketOptions.builder().connectTimeout(RedisConnector.TIMEOUT).build())
                // For version 3, Lettuce sends the password with HELLO, which Redis 5 does not
                // know and repeats in its error.
                .protocolVersion(ProtocolVersion.RESP2);
    }

    /** Adds what is needed to connect to Redis itself, but not to a Sentinel. */
    static RedisURI build(RedisURI.Builder uri, RedisSettings settings) {
        char[] password = settings.password().toCharArray();
        if (!settings.username().isEmpty()) {
            uri.withAuthentication(settings.username(), password);
        } else if (password.length > 0) {
            uri.withPassword(password);
        }
        return uri.withTimeout(RedisConnector.TIMEOUT).build();
    }

    /**
     * Closes the connections of a client and ends its threads, even if the caller is interrupted.
     */
    static void close(AbstractRedisClient client, ClientResources resources) {
        CountDownLatch connections = new CountDownLatch(1);
        client.shutdownAsync(0, CLOSE_MILLIS, TimeUnit.MILLISECONDS)
                .whenComplete((done, failure) -> connections.countDown());
        boolean interrupted = await(connections);
        CountDownLatch threads = new CountDownLatch(1);
        resources
                .shutdown(0, CLOSE_MILLIS, TimeUnit.MILLISECONDS)
                .addListener(done -> threads.countDown());
        interrupted |= await(threads);
        if (interrupted) {
            Thread.currentThread().interrupt();
        }
    }

    /** Returns whether waiting was cut short by an interrupt. */
    private static boolean await(CountDownLatch end) {
        try {
            // A little longer than the client itself waits before it gives up.
            end.await(CLOSE_MILLIS + CLOSE_MILLIS / 2, TimeUnit.MILLISECONDS);
            return false;
        } catch (InterruptedException e) {
            return true;
        }
    }
}

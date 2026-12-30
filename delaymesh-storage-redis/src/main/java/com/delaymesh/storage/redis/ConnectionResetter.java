// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.storage.redis;

import io.lettuce.core.RedisChannelHandler;
import io.lettuce.core.api.StatefulConnection;
import io.lettuce.core.cluster.SlotHash;
import io.lettuce.core.cluster.api.StatefulRedisClusterConnection;
import io.lettuce.core.cluster.models.partitions.RedisClusterNode;
import io.lettuce.core.protocol.DefaultEndpoint;
import java.time.Duration;
import java.util.Map;
import java.util.Optional;
import java.util.WeakHashMap;
import java.util.concurrent.CompletableFuture;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Closes connections that are open but useless, so that Lettuce connects again. It finds the
 * current master when it does so. Commands without a reply fail.
 *
 * <p>A firewall can drop the data of a connection without telling either side. The operating system
 * notices this only after a long time, while a new connection would work.
 */
final class ConnectionResetter {
    private static final Logger log = LoggerFactory.getLogger(ConnectionResetter.class);

    private static final long MIN_INTERVAL_NANOS = Duration.ofMillis(500).toNanos();

    /** By the connection to a single server. Those that are not used any more disappear. */
    private final Map<Object, Health> healths = new WeakHashMap<>();

    private static final class Health {
        private int timeouts;
        private Long lastReset;
    }

    /**
     * Resets the connection if this was the last of the allowed timeouts in a row.
     *
     * @param request one that the connection has not answered in time
     */
    void onTimeout(
            StatefulConnection<String, String> connection,
            RedisRequest<?> request,
            int allowedTimeouts) {
        serverConnection(connection, request)
                .ifPresent(server -> {
                    if (isDue(server, allowedTimeouts)) {
                        log.debug("Connecting to Redis again, because it does not answer");
                        close(server);
                    }
                });
    }

    /** The connection has answered. */
    void onAnswer(StatefulConnection<String, String> connection, RedisRequest<?> request) {
        serverConnection(connection, request)
                .ifPresent(server -> {
                    synchronized (healths) {
                        Health health = healths.get(server);
                        if (health != null) {
                            health.timeouts = 0;
                        }
                    }
                });
    }

    /** Resets the connection, because the server is not a master any more. */
    void onReplica(StatefulConnection<String, String> connection, RedisRequest<?> request) {
        serverConnection(connection, request)
                .ifPresent(server -> {
                    if (isDue(server, 1)) {
                        log.debug("Connecting to Redis again, because this server is not a master");
                        close(server);
                    }
                });
    }

    private boolean isDue(Object server, int allowedTimeouts) {
        long now = System.nanoTime();
        synchronized (healths) {
            Health health = healths.computeIfAbsent(server, key -> new Health());
            health.timeouts++;
            if (health.timeouts < allowedTimeouts
                    || health.lastReset != null && now - health.lastReset < MIN_INTERVAL_NANOS) {
                return false;
            }
            health.timeouts = 0;
            health.lastReset = now;
            return true;
        }
    }

    /**
     * Returns the connection to the single server that a request was sent to. In a cluster, the
     * others work and must not be affected. Empty if there is no connection to it yet.
     */
    private static Optional<RedisChannelHandler<?, ?>> serverConnection(
            StatefulConnection<String, String> connection, RedisRequest<?> request) {
        if (!(connection instanceof StatefulRedisClusterConnection<String, String> cluster)) {
            return Optional.of((RedisChannelHandler<?, ?>) connection);
        }
        int slot = SlotHash.getSlot(request.getArgs().getFirstEncodedKey());
        RedisClusterNode master = cluster.getPartitions().getMasterBySlot(slot);
        if (master == null) {
            return Optional.empty();
        }
        CompletableFuture<?> server =
                cluster.getConnectionAsync(master.getUri().getHost(), master.getUri().getPort());
        return server.isDone() && !server.isCompletedExceptionally()
                ? Optional.of((RedisChannelHandler<?, ?>) server.join())
                : Optional.empty();
    }

    private static void close(RedisChannelHandler<?, ?> server) {
        ((DefaultEndpoint) server.getChannelWriter()).disconnect();
    }
}

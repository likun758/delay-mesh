// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.storage.redis;

import io.lettuce.core.RedisConnectionException;
import io.lettuce.core.RedisURI;
import io.lettuce.core.api.StatefulRedisConnection;
import io.lettuce.core.cluster.ClusterClientOptions;
import io.lettuce.core.cluster.ClusterTopologyRefreshOptions;
import io.lettuce.core.cluster.RedisClusterClient;
import io.lettuce.core.cluster.api.StatefulRedisClusterConnection;
import io.lettuce.core.cluster.event.ClusterTopologyChangedEvent;
import io.lettuce.core.cluster.models.partitions.RedisClusterNode;
import io.lettuce.core.codec.StringCodec;
import io.lettuce.core.resource.ClientResources;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Connects to all masters of a Redis Cluster.
 *
 * <p>Lettuce would connect to a master only when the first command needs it, and reject this
 * command, because commands do not wait for a connection. So the connections are opened in advance,
 * and again after the topology has changed.
 */
final class ClusterConnector implements RedisConnector {
    private static final Logger log = LoggerFactory.getLogger(ClusterConnector.class);

    /** Those of a {@link RedisSession}. */
    private static final int CONNECTIONS = 3;

    private static final Duration REFRESH_PERIOD = Duration.ofSeconds(30);

    /**
     * Between two refreshes because of a redirection or a broken connection, which Lettuce starts.
     */
    private static final Duration MIN_REFRESH_INTERVAL = Duration.ofSeconds(1);

    private final ClientResources resources = LettuceClients.newResources();
    private final RedisClusterClient client;

    /** Those of the current session: the main one, and those for scans and queries. */
    private volatile List<StatefulRedisClusterConnection<String, String>> connections = List.of();

    ClusterConnector(RedisSettings settings) {
        List<RedisURI> uris =
                settings.nodes().stream()
                        .map(node -> RedisURI.builder().withHost(node.host()).withPort(node.port()))
                        .map(uri -> LettuceClients.build(uri, settings))
                        .toList();
        client = RedisClusterClient.create(resources, uris);
        ClusterClientOptions.Builder options =
                ClusterClientOptions.builder()
                        .topologyRefreshOptions(
                                ClusterTopologyRefreshOptions.builder()
                                        .enablePeriodicRefresh(REFRESH_PERIOD)
                                        .adaptiveRefreshTriggersTimeout(MIN_REFRESH_INTERVAL)
                                        .refreshTriggersReconnectAttempts(1)
                                        .build());
        LettuceClients.configure(options);
        client.setOptions(options.build());
        resources
                .eventBus()
                .subscribe(ClusterTopologyChangedEvent.class, event -> connectMastersAgain());
    }

    @Override
    public RedisSession connect() {
        // The servers may have changed since an earlier attempt.
        client.refreshPartitions();
        List<StatefulRedisClusterConnection<String, String>> opened = new ArrayList<>();
        try {
            for (int i = 0; i < CONNECTIONS; i++) {
                opened.add(client.connect(StringCodec.UTF8));
            }
            connections = List.copyOf(opened);
            StatefulRedisClusterConnection<String, String> main = opened.get(0);
            StatefulRedisClusterConnection<String, String> scan = opened.get(1);
            StatefulRedisClusterConnection<String, String> queries = opened.get(2);
            awaitAll(connectMasters(scan));
            awaitAll(connectMasters(queries));
            List<StatefulRedisConnection<String, String>> masters = awaitAll(connectMasters(main));
            if (masters.isEmpty()) {
                throw new RedisConnectionException("no master of the cluster can be reached");
            }
            return new RedisSession(main, scan, queries, masters);
        } catch (RuntimeException e) {
            connections = List.of();
            opened.forEach(StatefulRedisClusterConnection::closeAsync);
            throw e;
        }
    }

    private void connectMastersAgain() {
        connections.forEach(ClusterConnector::connectMasters);
    }

    /**
     * Starts to connect to the masters that are not connected yet. The result of a master that
     * cannot be reached is null: the others are still useful, and the next command for this one
     * tries again.
     */
    private static List<CompletableFuture<StatefulRedisConnection<String, String>>> connectMasters(
            StatefulRedisClusterConnection<String, String> connection) {
        List<CompletableFuture<StatefulRedisConnection<String, String>>> masters =
                new ArrayList<>();
        for (RedisClusterNode node : connection.getPartitions()) {
            if (node.getRole().isUpstream() && !node.hasNoSlots()) {
                RedisURI uri = node.getUri();
                masters.add(
                        connection
                                .getConnectionAsync(uri.getHost(), uri.getPort())
                                .exceptionally(e -> {
                                    log.debug("Cannot connect to a master of the cluster", e);
                                    return null;
                                }));
            }
        }
        return masters;
    }

    /** Ends in time, because Lettuce limits the time to connect. */
    private static List<StatefulRedisConnection<String, String>> awaitAll(
            List<CompletableFuture<StatefulRedisConnection<String, String>>> connections) {
        return connections.stream().map(CompletableFuture::join).filter(Objects::nonNull).toList();
    }

    @Override
    public void close() {
        LettuceClients.close(client, resources);
    }
}

// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.storage.redis;

import io.lettuce.core.ClientOptions;
import io.lettuce.core.RedisClient;
import io.lettuce.core.RedisURI;
import io.lettuce.core.api.StatefulRedisConnection;
import io.lettuce.core.codec.StringCodec;
import io.lettuce.core.resource.ClientResources;
import java.util.List;

/**
 * Connects to one server, or to the master that Sentinels name. Lettuce asks a Sentinel each time
 * it connects.
 */
final class SingleMasterConnector implements RedisConnector {
    private final ClientResources resources = LettuceClients.newResources();
    private final RedisClient client = RedisClient.create(resources);
    private final RedisURI uri;

    SingleMasterConnector(RedisSettings settings) {
        ClientOptions.Builder options = ClientOptions.builder();
        LettuceClients.configure(options);
        client.setOptions(options.build());
        uri = LettuceClients.build(address(settings), settings);
    }

    private static RedisURI.Builder address(RedisSettings settings) {
        RedisURI.Builder uri = RedisURI.builder();
        if (settings.mode() == RedisMode.STANDALONE) {
            RedisSettings.Node node = settings.nodes().getFirst();
            return uri.withHost(node.host()).withPort(node.port());
        }
        for (RedisSettings.Node node : settings.nodes()) {
            uri.withSentinel(
                    RedisURI.builder()
                            .withHost(node.host())
                            .withPort(node.port())
                            .withTimeout(TIMEOUT)
                            .build());
        }
        return uri.withSentinelMasterId(settings.sentinelMaster());
    }

    @Override
    public RedisSession connect() {
        StatefulRedisConnection<String, String> main = client.connect(StringCodec.UTF8, uri);
        try {
            return new RedisSession(main, client.connect(StringCodec.UTF8, uri), List.of(main));
        } catch (RuntimeException e) {
            main.closeAsync();
            throw e;
        }
    }

    @Override
    public void close() {
        LettuceClients.close(client, resources);
    }
}

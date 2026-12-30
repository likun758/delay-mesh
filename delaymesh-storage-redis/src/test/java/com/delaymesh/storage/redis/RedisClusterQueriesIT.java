// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.storage.redis;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;

/**
 * The queries with a cluster, where the index and the states of messages are in different slots.
 */
class RedisClusterQueriesIT extends RedisQueriesContract {
    private static RedisServers servers;

    @BeforeAll
    static void start() {
        servers = RedisServers.cluster(0);
    }

    @AfterAll
    static void stop() {
        servers.close();
    }

    @Override
    RedisServers servers() {
        return servers;
    }
}

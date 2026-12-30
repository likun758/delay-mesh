// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.storage.redis;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;

/** The queries with the oldest version of Redis. */
class RedisOldestQueriesIT extends RedisQueriesContract {
    private static RedisServers servers;

    @BeforeAll
    static void start() {
        servers = RedisServers.standalone(RedisServers.OLDEST);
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

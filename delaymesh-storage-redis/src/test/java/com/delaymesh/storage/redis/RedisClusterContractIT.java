// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.storage.redis;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;

/** The storage contract with a cluster with three masters. */
class RedisClusterContractIT extends RedisContract {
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

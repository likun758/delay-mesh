// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.storage.redis;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;

/**
 * The storage contract with the oldest supported version. It is configured to replicate scripts and
 * not their writes, so that it rejects writes after some of the reads.
 */
class RedisOldestContractIT extends RedisContract {
    private static RedisServers servers;

    @BeforeAll
    static void start() {
        servers = RedisServers.standalone(RedisServers.OLDEST, "--lua-replicate-commands no");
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

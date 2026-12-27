// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.storage.redis;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;

/** The storage contract with the latest version. */
class RedisLatestContractIT extends RedisContract {
    private static RedisServers servers;

    @BeforeAll
    static void start() {
        servers = RedisServers.standalone(RedisServers.LATEST);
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

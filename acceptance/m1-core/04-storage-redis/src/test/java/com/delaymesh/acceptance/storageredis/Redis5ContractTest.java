// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.storageredis;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;

/** Checks 1 and 10 with the oldest supported version. */
class Redis5ContractTest extends RedisContract {
    private static RedisServers servers;

    @BeforeAll
    static void start() {
        servers = RedisServers.standalone("redis:5.0");
    }

    @AfterAll
    static void stop() {
        assertNoFullScans(servers);
        servers.close();
    }

    @Override
    RedisServers servers() {
        return servers;
    }
}

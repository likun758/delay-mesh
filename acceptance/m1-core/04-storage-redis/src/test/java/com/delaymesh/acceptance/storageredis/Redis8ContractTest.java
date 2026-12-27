// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.storageredis;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;

/** Checks 1 and 10 with the latest version. */
class Redis8ContractTest extends RedisContract {
    private static RedisServers servers;

    @BeforeAll
    static void start() {
        servers = RedisServers.standalone("redis:8.12.2");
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

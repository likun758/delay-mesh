// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.storageredis;

import com.delaymesh.spi.storage.StoragePlugin;
import com.delaymesh.testsupport.MinimalPathContract;
import java.util.Map;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Nested;

/** Check 2: Redis stores the messages of the minimal path, in all three modes. */
class RedisMinimalPathTest {
    private static RedisServers standalone;
    private static RedisServers sentinel;
    private static RedisServers cluster;

    @BeforeAll
    static void start() {
        standalone = RedisServers.standalone("redis:8.12.2");
        sentinel = RedisServers.sentinel("redis:8.12.2");
        cluster = RedisServers.cluster("redis:8.12.2");
    }

    @AfterAll
    static void stop() {
        standalone.close();
        sentinel.close();
        cluster.close();
    }

    @Nested
    class Standalone extends Path {
        Standalone() {
            super(standalone);
        }
    }

    @Nested
    class Sentinel extends Path {
        Sentinel() {
            super(sentinel);
        }
    }

    @Nested
    class Cluster extends Path {
        Cluster() {
            super(cluster);
        }
    }

    abstract static class Path extends MinimalPathContract {
        private final RedisServers servers;

        Path(RedisServers servers) {
            this.servers = servers;
        }

        @Override
        protected StoragePlugin createStorage() {
            return RedisServers.newPlugin();
        }

        @Override
        protected Map<String, String> config() {
            return servers.config();
        }
    }
}

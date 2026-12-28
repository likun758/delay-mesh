// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.storage.redis;

import com.delaymesh.spi.storage.StoragePlugin;
import com.delaymesh.testsupport.MinimalPathContract;
import java.util.Map;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Nested;

/** The path of a message with this storage, in all modes. */
class RedisMinimalPathIT {
    abstract static class Contract extends MinimalPathContract {
        abstract RedisServers servers();

        @Override
        protected StoragePlugin createStorage() {
            return new RedisStoragePlugin();
        }

        @Override
        protected Map<String, String> config() {
            return servers().config();
        }
    }

    @Nested
    class Standalone extends Contract {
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

    @Nested
    class Sentinel extends Contract {
        private static RedisServers servers;

        @BeforeAll
        static void start() {
            servers = RedisServers.sentinel();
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

    @Nested
    class Cluster extends Contract {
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
}

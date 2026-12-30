// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.storage.redis;

import com.delaymesh.spi.storage.StoragePlugin;
import com.delaymesh.testsupport.MessageQueriesContract;
import java.util.Map;

/** The contract of the queries with a real Redis. */
abstract class RedisQueriesContract extends MessageQueriesContract {
    abstract RedisServers servers();

    @Override
    protected StoragePlugin createPlugin() {
        return new RedisStoragePlugin();
    }

    @Override
    protected Map<String, String> config() {
        return servers().config();
    }
}

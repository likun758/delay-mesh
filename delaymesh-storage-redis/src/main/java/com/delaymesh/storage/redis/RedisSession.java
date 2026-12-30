// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.storage.redis;

import io.lettuce.core.api.StatefulConnection;
import io.lettuce.core.api.StatefulRedisConnection;
import java.util.List;

/**
 * Connections that belong together. Lettuce connects them again when they break.
 *
 * @param main for all operations except scans and queries
 * @param scan for reading a lot, so that this does not hold up the others
 * @param queries for the index of the list and the queries of administrators, which must not hold
 *     up deliveries
 * @param masters connections to the single servers, which belong to {@code main}
 */
record RedisSession(
        StatefulConnection<String, String> main,
        StatefulConnection<String, String> scan,
        StatefulConnection<String, String> queries,
        List<StatefulRedisConnection<String, String>> masters)
        implements AutoCloseable {

    @Override
    public void close() {
        main.closeAsync();
        scan.closeAsync();
        queries.closeAsync();
    }
}

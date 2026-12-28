// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.storage.redis;

import java.time.Duration;

/** Connects to Redis, hiding how it is deployed. */
interface RedisConnector {
    /** Limits the time to connect and to wait for the reply of a command. */
    Duration TIMEOUT = Duration.ofSeconds(1);

    /**
     * Opens connections to the current masters.
     *
     * @throws io.lettuce.core.RedisException if that is not possible
     */
    RedisSession connect();

    /** Closes all connections and ends all threads, within about 3 seconds. */
    void close();
}

// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.storage.redis;

import io.lettuce.core.RedisCommandExecutionException;
import io.lettuce.core.RedisException;
import io.lettuce.core.api.StatefulRedisConnection;
import io.lettuce.core.api.sync.RedisCommands;
import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** What has to be done with each master before it is used. */
final class ServerCheck {
    private static final Logger log = LoggerFactory.getLogger(ServerCheck.class);

    private static final int MIN_MAJOR_VERSION = 5;
    private static final Pattern VERSION = Pattern.compile("redis_version:(([0-9]+)[^\\s]*)");
    private static final String POLICY = "maxmemory-policy";

    /**
     * Checks the version, warns about a dangerous configuration and loads the scripts.
     *
     * @throws UnsupportedRedisException if a server is too old
     * @throws RedisException if a server cannot be checked
     */
    void run(List<StatefulRedisConnection<String, String>> masters) {
        for (StatefulRedisConnection<String, String> master : masters) {
            RedisCommands<String, String> redis = master.sync();
            requireSupportedVersion(redis.info("server"));
            checkEvictionPolicy(redis);
            for (RedisScript script : RedisScript.values()) {
                redis.scriptLoad(script.text());
            }
        }
    }

    static void requireSupportedVersion(String info) {
        Matcher version = VERSION.matcher(info);
        if (!version.find()) {
            throw new RedisException("Redis does not tell its version");
        }
        if (Integer.parseInt(version.group(2)) < MIN_MAJOR_VERSION) {
            throw new UnsupportedRedisException(
                    "Redis 5.0 or newer is required, but this is " + version.group(1));
        }
    }

    private static void checkEvictionPolicy(RedisCommands<String, String> redis) {
        String policy;
        try {
            policy = redis.configGet(POLICY).get(POLICY);
        } catch (RedisCommandExecutionException e) {
            policy = null; // Some providers do not allow CONFIG.
        }
        if (policy == null) {
            log.info("Cannot check {} of Redis. It has to be noeviction", POLICY);
        } else if (!policy.equals("noeviction")) {
            log.warn(
                    "{} of Redis is {}: it deletes messages when its memory is full. Set it to"
                            + " noeviction",
                    POLICY,
                    policy);
        }
    }
}

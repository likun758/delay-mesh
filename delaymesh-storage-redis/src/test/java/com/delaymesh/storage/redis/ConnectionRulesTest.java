// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.storage.redis;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;

import io.lettuce.core.RedisException;
import java.util.List;
import java.util.stream.LongStream;
import org.junit.jupiter.api.Test;

class ConnectionRulesTest {
    @Test
    void triesAgainMoreAndMoreSlowly() {
        ReconnectDelay delay = new ReconnectDelay();
        assertEquals(
                List.of(100L, 200L, 400L, 800L, 1_000L, 1_000L),
                LongStream.of(1, 2, 3, 4, 5, Long.MAX_VALUE)
                        .mapToObj(attempt -> delay.createDelay(attempt).toMillis())
                        .toList());
    }

    @Test
    void requiresVersion5() {
        assertDoesNotThrow(() -> ServerCheck.requireSupportedVersion(info("5.0.14")));
        assertDoesNotThrow(() -> ServerCheck.requireSupportedVersion(info("10.0.0")));
        assertThrows(
                UnsupportedRedisException.class,
                () -> ServerCheck.requireSupportedVersion(info("4.0.14")));
        assertThrows(RedisException.class, () -> ServerCheck.requireSupportedVersion("# Server"));
    }

    private static String info(String version) {
        return "# Server\r\nredis_version:" + version + "\r\nredis_git_sha1:00000000\r\n";
    }

    @Test
    void doesNotShowTheContentOfReplies() {
        ScriptReply reply = new ScriptReply(List.of("CLAIMED", List.of("a", "1"), "secret"));
        assertFalse(reply.toString().contains("secret"));
        assertEquals("1", reply.hash(1).get("a"));
    }
}

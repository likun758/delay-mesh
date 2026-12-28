// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.storage.redis;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

class RedisSettingsTest {
    @Test
    void hasDefaults() {
        assertEquals(
                new RedisSettings(
                        RedisMode.STANDALONE,
                        List.of(new RedisSettings.Node("redis", 6379)),
                        "",
                        "",
                        "mymaster",
                        604_800_000),
                RedisSettings.parse(Map.of("nodes", "redis:6379", "username", " ")));
    }

    @Test
    void readsAllSettings() {
        assertEquals(
                new RedisSettings(
                        RedisMode.SENTINEL,
                        List.of(
                                new RedisSettings.Node("a", 1),
                                new RedisSettings.Node("b.example", 65_535)),
                        "user",
                        "secret",
                        "orders",
                        1),
                RedisSettings.parse(
                        Map.of(
                                "mode", "sentinel",
                                "nodes", "a:1, b.example:65535",
                                "username", "user",
                                "password", "secret",
                                "sentinel-master", "orders",
                                "status-retention", "1")));
    }

    @ParameterizedTest
    @CsvSource({
        "mode, primary",
        "mode, CLUSTER",
        "nodes, ''",
        "nodes, redis",
        "nodes, :6379",
        "nodes, redis:0",
        "nodes, redis:65536",
        "nodes, redis:99999999999",
        "nodes, redis:port",
        "nodes, 'redis:6379,'",
        "nodes, 'redis:6379,other:6379'",
        "status-retention, 0",
        "status-retention, -1",
        "status-retention, 31536000001",
        "status-retention, 7days"
    })
    void namesAnInvalidSettingButNotItsValue(String name, String value) {
        Map<String, String> config = new HashMap<>(Map.of("nodes", "redis:6379"));
        config.put(name, value);
        IllegalArgumentException e =
                assertThrows(IllegalArgumentException.class, () -> RedisSettings.parse(config));
        assertTrue(e.getMessage().startsWith(name + " must be"), e::getMessage);
        assertTrue(value.isEmpty() || !e.getMessage().contains(value), e::getMessage);
        assertEquals(null, e.getCause());
    }

    @Test
    void acceptsARetentionOfAYear() {
        Map<String, String> config =
                Map.of("nodes", "redis:6379", "status-retention", "31536000000");
        assertEquals(31_536_000_000L, RedisSettings.parse(config).statusRetention());
    }

    @Test
    void doesNotShowThePassword() {
        RedisSettings settings =
                RedisSettings.parse(Map.of("nodes", "redis:6379", "password", "secret"));
        assertFalse(settings.toString().contains("secret"));
    }
}

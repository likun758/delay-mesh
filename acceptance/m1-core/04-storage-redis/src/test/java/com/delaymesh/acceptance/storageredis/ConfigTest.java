// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.storageredis;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.delaymesh.spi.storage.StoragePlugin;
import java.time.Clock;
import java.util.HashMap;
import java.util.Map;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

/** Section 4.1: invalid settings are reported by name, without their value. */
class ConfigTest {
    @ParameterizedTest
    @CsvSource(
            nullValues = "null",
            value = {
                "mode,standalone9",
                "nodes,null",
                "nodes,''",
                "nodes,secret-host",
                "nodes,secret-host:x",
                "nodes,secret-host:0",
                "nodes,secret-host:70000",
                "nodes,'secret-host:1,secret-host:2'",
                "status-retention,0",
                "status-retention,-1",
                "status-retention,7days"
            })
    void rejectsInvalidSettings(String name, String value) {
        Map<String, String> config = new HashMap<>(Map.of("nodes", "127.0.0.1:1"));
        if (value == null) {
            config.remove(name);
        } else {
            config.put(name, value);
        }
        try (StoragePlugin plugin = RedisServers.newPlugin()) {
            IllegalArgumentException e =
                    assertThrows(
                            IllegalArgumentException.class,
                            () -> plugin.init(new Context("c", config, Clock.systemUTC())));
            assertTrue(e.getMessage().contains(name), e::getMessage);
            if (value != null && value.length() > 2) {
                assertFalse(e.toString().contains(value), e::getMessage);
            }
        }
    }
}

// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.server;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.delaymesh.spi.InvalidConfigException;
import java.math.BigDecimal;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

class SinkConfigReaderTest {
    enum Mode {
        FAST
    }

    record Config(
            String targetUrl,
            Integer maxRetries,
            Long timeout,
            Boolean active,
            BigDecimal ratio,
            Mode mode,
            List<String> names,
            Map<String, String> headers) {}

    @Test
    void convertsTheNamesOfFields() throws InvalidConfigException {
        Config config =
                SinkConfigReader.read(
                        """
                        {"target_url": "", "max_retries": 3, "timeout": 5, "active": true,
                         "ratio": 1.50, "mode": "FAST", "names": [], "headers": {"X-a": "b"}}
                        """,
                        Config.class);
        assertEquals(
                new Config(
                        "",
                        3,
                        5L,
                        true,
                        new BigDecimal("1.50"),
                        Mode.FAST,
                        List.of(),
                        Map.of("X-a", "b")),
                config);
    }

    @Test
    void fieldsMayBeMissing() throws InvalidConfigException {
        Config config = SinkConfigReader.read("{\"timeout\":null}", Config.class);
        assertNull(config.targetUrl());
        assertNull(config.timeout());
        assertNull(config.maxRetries());
    }

    @ParameterizedTest
    @CsvSource(
            delimiter = '|',
            quoteCharacter = '~',
            value = {
                "{'target_url':42}|sink_config.target_url",
                "{'target_url':true}|sink_config.target_url",
                "{'max_retries':'42'}|sink_config.max_retries",
                "{'max_retries':''}|sink_config.max_retries",
                "{'max_retries':42.0}|sink_config.max_retries",
                "{'max_retries':99999999942}|sink_config.max_retries",
                "{'max_retries':true}|sink_config.max_retries",
                "{'timeout':'42'}|sink_config.timeout",
                "{'timeout':''}|sink_config.timeout",
                "{'timeout':99999999999999999942}|sink_config.timeout",
                "{'active':'true'}|sink_config.active",
                "{'active':42}|sink_config.active",
                "{'active':''}|sink_config.active",
                "{'ratio':'42'}|sink_config.ratio",
                "{'mode':0}|sink_config.mode",
                "{'mode':'s42'}|sink_config.mode",
                "{'names':'s42'}|sink_config.names",
                "{'names':[42]}|sink_config.names",
                "{'headers':{'s42':42}}|sink_config.headers",
                "{'headers':''}|sink_config.headers",
                "{'targetUrl':'s42'}|unknown field",
                "{'s42':1}|unknown field",
                "{'timeout':42,'timeout':42}|duplicate",
                "{'timeout':42|not valid JSON",
                "{} 42|sink_config",
                "42|sink_config",
                "null|object",
            })
    void adaptsNothing(String json, String expected) {
        InvalidConfigException e =
                assertThrows(
                        InvalidConfigException.class,
                        () -> SinkConfigReader.read(json.replace('\'', '"'), Config.class));
        assertEquals(true, e.getMessage().contains(expected), e.getMessage());
        assertFalse(e.getMessage().contains("42"), e.getMessage());
        assertNull(e.getCause());
    }
}

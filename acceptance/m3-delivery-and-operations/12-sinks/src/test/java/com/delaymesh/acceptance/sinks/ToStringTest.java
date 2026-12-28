// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.sinks;

import static org.junit.jupiter.api.Assertions.assertFalse;

import com.delaymesh.sink.http.HttpSinkConfig;
import com.delaymesh.sink.kafka.KafkaSinkConfig;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

/** Check 11 for the configurations. */
class ToStringTest {
    @Test
    void showsNothingThatIsSecret() {
        for (Object config :
                List.of(
                        new HttpSinkConfig(
                                "http://example.com/secret", null, Map.of("X-A", "secret"), null),
                        new KafkaSinkConfig("a:1", "b", "secret", Map.of("X-A", "secret")))) {
            assertFalse(config.toString().contains("secret"), config::toString);
        }
    }
}

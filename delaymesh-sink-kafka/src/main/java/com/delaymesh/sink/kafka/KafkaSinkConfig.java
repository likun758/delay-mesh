// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.sink.kafka;

import com.delaymesh.spi.SinkConfig;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * The {@code sink_config} of messages that are written to Kafka.
 *
 * @param bootstrapServers one or more {@code host:port}, separated by commas
 * @param topic the topic to write to
 * @param key the key of the record. Null means the {@code message_id}
 * @param headers additional headers, nullable
 */
public record KafkaSinkConfig(
        String bootstrapServers, String topic, String key, Map<String, String> headers)
        implements SinkConfig {
    public KafkaSinkConfig {
        // Not Map.copyOf, which would throw for a null that validate() has to report.
        headers =
                headers == null ? null : Collections.unmodifiableMap(new LinkedHashMap<>(headers));
    }

    /** Shows no field: all of them come from the caller, and may contain secrets. */
    @Override
    public String toString() {
        return "KafkaSinkConfig";
    }
}

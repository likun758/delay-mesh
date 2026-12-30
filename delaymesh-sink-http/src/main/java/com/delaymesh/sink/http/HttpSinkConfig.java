// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.sink.http;

import com.delaymesh.spi.SinkConfig;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * The {@code sink_config} of messages that are delivered with HTTP.
 *
 * @param url where to send the message, with {@code http} or {@code https}
 * @param method {@code POST}, {@code PUT} or {@code PATCH}. Null means {@code POST}
 * @param headers additional headers, nullable
 * @param timeoutMs the limit for the whole request, from 100 to 30,000. Null means 5,000
 */
public record HttpSinkConfig(
        String url, String method, Map<String, String> headers, Integer timeoutMs)
        implements SinkConfig {
    public HttpSinkConfig {
        // Not Map.copyOf, which would throw for a null that validate() has to report.
        headers =
                headers == null ? null : Collections.unmodifiableMap(new LinkedHashMap<>(headers));
    }

    /** Shows no field: all of them come from the caller, and may contain secrets. */
    @Override
    public String toString() {
        return "HttpSinkConfig";
    }
}

// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.common;

import com.delaymesh.spi.InvalidConfigException;

/** Finds the sink of a message. Thread-safe. */
public interface SinkRegistry {
    /**
     * Finds the sink, converts the JSON strictly to its configuration type and validates it.
     *
     * @throws UnsupportedSinkException if there is no sink of this type
     * @throws InvalidConfigException if the configuration is invalid
     */
    PreparedSink prepare(String sinkType, String sinkConfig) throws InvalidConfigException;
}

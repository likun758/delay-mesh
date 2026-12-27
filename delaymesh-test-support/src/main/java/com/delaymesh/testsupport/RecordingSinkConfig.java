// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.testsupport;

import com.delaymesh.spi.SinkConfig;

/**
 * Decides what a {@link RecordingSink} returns.
 *
 * @param destination the downstream, must not be blank
 * @param failTimes the deliveries whose {@code attempt} is not greater than this fail and can be
 *     retried; nullable, 0 by default
 * @param permanentFailure whether every delivery fails permanently; nullable, false by default
 * @param responseMillis how long to wait before returning the result, at most 30,000; nullable, 0
 *     by default
 */
public record RecordingSinkConfig(
        String destination, Integer failTimes, Boolean permanentFailure, Integer responseMillis)
        implements SinkConfig {}

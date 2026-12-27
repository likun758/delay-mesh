// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.spi;

/**
 * Marks the type that a {@link Sink} converts the {@code sink_config} of a message to.
 *
 * <p>Implementations are immutable. If they hold secrets, {@code toString()} must not show them.
 */
public interface SinkConfig {}

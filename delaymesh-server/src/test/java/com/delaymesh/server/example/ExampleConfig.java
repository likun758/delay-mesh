// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.server.example;

import com.delaymesh.spi.SinkConfig;

/** The configuration of the example plugin. */
public record ExampleConfig(String targetName) implements SinkConfig {}

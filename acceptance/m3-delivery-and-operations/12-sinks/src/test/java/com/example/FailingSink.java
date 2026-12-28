// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.example;

import com.delaymesh.spi.PluginContext;

/** Cannot be started. */
public class FailingSink extends FileSink {
    @Override
    public void init(PluginContext context) {
        throw new IllegalStateException("a setting is missing");
    }
}

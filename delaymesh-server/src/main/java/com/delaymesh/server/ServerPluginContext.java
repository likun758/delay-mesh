// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.server;

import com.delaymesh.spi.PluginContext;
import java.time.Clock;
import java.util.Map;

/** What a plugin gets when it is started. */
record ServerPluginContext(String clusterName, Map<String, String> config, Clock clock)
        implements PluginContext {
    ServerPluginContext {
        config = Map.copyOf(config);
    }

    /** Leaves out the values, because there may be passwords among them. */
    @Override
    public String toString() {
        return "ServerPluginContext[config=" + config.keySet() + "]";
    }
}

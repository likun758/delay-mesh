// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.storageredis;

import com.delaymesh.spi.PluginContext;
import java.time.Clock;
import java.util.Map;

record Context(String clusterName, Map<String, String> config, Clock clock)
        implements PluginContext {

    /** Leaves out the settings, which contain a password. */
    @Override
    public String toString() {
        return "Context[" + clusterName + "]";
    }
}

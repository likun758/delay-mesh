// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.spi;

import java.time.Clock;
import java.util.Map;

/** What a plugin gets from DelayMesh when it is initialized. Implementations are thread-safe. */
public interface PluginContext {
    /** Returns the name of the cluster, which separates the data of clusters that share a store. */
    String clusterName();

    /** Returns the settings of this plugin. They may contain passwords and must not be logged. */
    Map<String, String> config();

    /**
     * Returns the clock. It is the only source of the current time that a plugin may use, so that
     * tests can replace it.
     */
    Clock clock();
}

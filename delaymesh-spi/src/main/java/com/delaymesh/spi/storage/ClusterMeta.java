// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.spi.storage;

import java.util.List;

/**
 * The time wheels of a cluster.
 *
 * @param timeWheels all time wheels in no particular order; copied and immutable
 * @param nextTwId the number of the next time wheel. Numbers are never used twice
 */
public record ClusterMeta(List<TimeWheelMeta> timeWheels, long nextTwId) {
    public ClusterMeta {
        timeWheels = List.copyOf(timeWheels);
    }
}

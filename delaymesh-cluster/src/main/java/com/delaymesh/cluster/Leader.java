// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster;

import com.delaymesh.cluster.etcd.TimeWheelRecord;

/** A process that is or was the Leader of a time wheel. After a restart, it is another one. */
record Leader(String nodeId, String instanceId) {
    /** Returns null if the time wheel has no Leader. */
    static Leader of(TimeWheelRecord timeWheel) {
        return timeWheel.leader() == null
                ? null
                : new Leader(timeWheel.leader(), timeWheel.leaderInstance());
    }

    boolean isRegisteredIn(ClusterState state) {
        return state.isRegistered(nodeId, instanceId);
    }
}

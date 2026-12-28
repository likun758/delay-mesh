// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster;

import com.delaymesh.cluster.etcd.EtcdMirror;
import com.delaymesh.cluster.etcd.EtcdSnapshot;

/** Parses the content of the mirror, but only once after each change. Thread-safe. */
final class StateReader {
    private final EtcdMirror mirror;
    private volatile ClusterState latest;

    StateReader(EtcdMirror mirror) {
        this.mirror = mirror;
        this.latest = new ClusterState(mirror.current());
    }

    /** Returns the latest state. While there is no connection, it is the last known one. */
    ClusterState current() {
        EtcdSnapshot snapshot = mirror.current();
        ClusterState state = latest;
        if (state.snapshot() != snapshot) {
            state = new ClusterState(snapshot);
            latest = state;
        }
        return state;
    }
}

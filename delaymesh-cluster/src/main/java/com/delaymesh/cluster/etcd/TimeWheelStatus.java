// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster.etcd;

/** Whether a time wheel is scheduled at the moment. */
public enum TimeWheelStatus {
    RUNNING,
    /** The new Leader is known, but has not started yet. */
    SWITCHING,
    /** No node is available. */
    UNASSIGNED
}

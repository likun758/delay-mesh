// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster.etcd;

/** Whether a node can be the Leader of time wheels. */
public enum NodeStatus {
    STARTING,
    READY,
    NOT_READY,
    /** The node hands over its time wheels before it stops. */
    DRAINING
}

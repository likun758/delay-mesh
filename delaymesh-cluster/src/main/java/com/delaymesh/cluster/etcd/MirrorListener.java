// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster.etcd;

import java.util.Set;

/** Is told about changes of an {@link EtcdMirror}. */
public interface MirrorListener {
    /**
     * Something has changed. Several changes are combined if the listener is slower than they are.
     *
     * @param current the latest content
     * @param changedKeys all keys that have changed since the last call, including deleted ones. If
     *     it is empty, only the state of the connection has changed
     * @param connected whether the content follows ETCD at the moment
     */
    void onUpdate(EtcdSnapshot current, Set<String> changedKeys, boolean connected);
}

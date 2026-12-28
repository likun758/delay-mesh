// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster;

import com.delaymesh.cluster.etcd.EtcdKeys;
import java.security.SecureRandom;
import java.util.HexFormat;

/**
 * Who this process is in ETCD.
 *
 * @param instanceId differs from that of every other process, even with the same name
 */
record LocalIdentity(String nodeId, String instanceId) {
    static LocalIdentity create(String nodeId) {
        long random = new SecureRandom().nextLong();
        return new LocalIdentity(nodeId, HexFormat.of().toHexDigits(random));
    }

    /** Returns the key of the registration. */
    String key() {
        return EtcdKeys.node(nodeId);
    }

    /** Returns whether this process is registered, and not another one with the same name. */
    boolean isRegisteredIn(ClusterState state) {
        return state.isRegistered(nodeId, instanceId);
    }
}

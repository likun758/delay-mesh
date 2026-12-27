// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster.etcd;

import java.util.Map;

/**
 * The data of the cluster at one revision.
 *
 * @param revision the revision of ETCD
 * @param entries the entries by their key
 */
public record EtcdSnapshot(long revision, Map<String, EtcdEntry> entries) {
    public EtcdSnapshot {
        entries = Map.copyOf(entries);
    }
}

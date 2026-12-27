// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster.etcd;

/**
 * A key and its value.
 *
 * @param key the key without the prefix of the cluster
 * @param value the value
 * @param createRevision the revision that created the key. It changes when a key is deleted and
 *     created again
 * @param modRevision the revision of the last change
 */
public record EtcdEntry(String key, String value, long createRevision, long modRevision) {
    /** Without the value, which must not be logged. */
    @Override
    public String toString() {
        return "EtcdEntry[key="
                + key
                + ", createRevision="
                + createRevision
                + ", modRevision="
                + modRevision
                + "]";
    }
}

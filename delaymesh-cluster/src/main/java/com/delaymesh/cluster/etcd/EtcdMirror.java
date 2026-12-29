// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster.etcd;

/**
 * A complete copy of the data of the cluster in memory, which follows the changes in ETCD.
 *
 * <p>While there is no connection it keeps its last content: that ETCD cannot be reached does not
 * mean that anything was deleted. Entries that cannot be parsed are left out, or keep their last
 * valid content with its revision, so that a write that relies on them fails.
 */
public interface EtcdMirror extends AutoCloseable {
    /** Creates a mirror. The store has to be closed by the caller, after the mirror. */
    static EtcdMirror create(EtcdStore store) {
        return new WatchingMirror(store);
    }

    /**
     * Starts to follow ETCD, and returns when everything has been loaded for the first time. Waits
     * as long as ETCD is not available. May be called repeatedly.
     *
     * @throws IllegalStateException if the mirror is closed, also while waiting
     */
    void start();

    /** Returns the latest content. Before the first load, it is empty and has revision 0. */
    EtcdSnapshot current();

    /** Returns whether the content follows ETCD at the moment. */
    boolean connected();

    /**
     * Returns how often the content has begun to follow ETCD, including the first time. This also
     * tells about an interruption that was too short for the listeners to notice. Who reads the
     * content first and this number afterwards never sees a change that followed an interruption
     * without noticing the interruption.
     */
    long connections();

    /**
     * Adds a listener. It is called immediately with all existing keys, and then after every
     * change, always in a thread of its own.
     *
     * @throws IllegalStateException if the mirror is closed
     */
    void addListener(MirrorListener listener);

    /** Stops following ETCD and calling the listeners. May be called repeatedly. */
    @Override
    void close();
}

// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster.etcd;

import java.time.Duration;

/** Holds a lease and renews it every 2 seconds, in a thread of its own. */
public interface LeaseKeeper extends AutoCloseable {
    /**
     * Creates a keeper without a lease.
     *
     * @param store is used for nothing else, so that other operations cannot delay a renewal. It
     *     has to be closed by the caller, after the keeper
     * @param ttl how long the lease lasts without being renewed. Longer than 2 seconds
     * @param onLost is called at most once for each lease, when ETCD says that it does not exist
     *     any more. A lost connection is no reason, because the lease may still exist. It may call
     *     {@link #acquire}
     */
    static LeaseKeeper create(EtcdStore store, Duration ttl, Runnable onLost) {
        return new RenewingLeaseKeeper(store, ttl, onLost);
    }

    /**
     * Creates a lease and starts to renew it.
     *
     * @throws EtcdException if ETCD is not available. The caller may try again
     * @throws IllegalStateException if there is a lease already, or if the keeper is closed
     */
    long acquire();

    /**
     * Stops renewing and revokes the lease. If that fails, the lease expires by itself. May be
     * called repeatedly.
     */
    @Override
    void close();
}

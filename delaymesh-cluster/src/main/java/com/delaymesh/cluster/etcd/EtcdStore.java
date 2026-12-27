// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster.etcd;

import java.time.Duration;
import java.util.List;

/**
 * Access to the data of one cluster in ETCD. All keys are relative to the prefix of the cluster.
 *
 * <p>There is no way to write without a condition, because that would overwrite what another node
 * has written meanwhile. After {@link #close}, all other methods throw {@link
 * IllegalStateException}.
 */
public interface EtcdStore extends AutoCloseable {
    /**
     * Creates a store with a client of its own. Does not wait for the connection: if ETCD cannot be
     * reached, the operations report it.
     *
     * @throws IllegalArgumentException if the name of the cluster is not valid
     */
    static EtcdStore create(EtcdConfig config, String clusterName) {
        return new JetcdStore(config, clusterName);
    }

    /**
     * Reads all keys of the cluster at one revision.
     *
     * @throws EtcdException if it fails
     */
    EtcdSnapshot readAll();

    /**
     * Executes all writes if all conditions hold.
     *
     * <p>It is never repeated automatically: if the first attempt had been executed, the second one
     * would return false.
     *
     * @return whether the conditions held. If not, nothing has changed
     * @throws IllegalArgumentException if there is no condition, or more than 128 conditions or
     *     writes
     * @throws EtcdUnavailableException if nothing was written
     * @throws EtcdTimeoutException if it is not known whether it was executed
     */
    boolean commit(List<Condition> conditions, List<Write> writes);

    /**
     * Creates a lease.
     *
     * @param ttl how long it lasts without being renewed, rounded up to seconds
     * @throws EtcdException if it fails
     */
    long grantLease(Duration ttl);

    /**
     * Renews a lease.
     *
     * @return false if the lease does not exist any more
     * @throws EtcdException if it is not known whether the lease exists
     */
    boolean keepAlive(long leaseId);

    /**
     * Ends a lease and deletes its keys.
     *
     * @throws EtcdException if it fails, or if the lease does not exist
     */
    void revoke(long leaseId);

    /**
     * Reports all changes from a revision on, including this one.
     *
     * <p>A lost connection ends the watch, see {@link WatchHandler#onEnded}. So does an ETCD that
     * has not even reached the revision before, because it was restored from a backup.
     *
     * @return stops the watch. The handler is not called any more after that, nor after the store
     *     has been closed
     * @throws EtcdException if there is no connection to use
     */
    AutoCloseable watch(long fromRevision, WatchHandler handler);

    /** Closes the connections. May be called repeatedly. */
    @Override
    void close();
}

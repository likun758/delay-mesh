// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster;

import com.delaymesh.cluster.etcd.EtcdException;
import com.delaymesh.spi.storage.StaleEpochException;
import com.delaymesh.spi.storage.StorageException;
import io.grpc.Status;
import org.slf4j.event.Level;

/** Tells failures of ETCD and of the storage from others. */
final class DependencyFailures {

    private DependencyFailures() {}

    /** Returns whether ETCD does not work. */
    static boolean isOfEtcd(Throwable failure) {
        return failure instanceof EtcdException && !isAnswerOfEtcd(failure);
    }

    /** Returns whether ETCD has answered that something does not exist, such as a lease. */
    static boolean isAnswerOfEtcd(Throwable failure) {
        return failure instanceof EtcdException
                && Status.fromThrowable(failure).getCode() == Status.Code.NOT_FOUND;
    }

    /**
     * Returns the level at which something is logged that failed. If a dependency is the reason,
     * this is DEBUG: that it does not work is logged once for all requests, and the log must not
     * grow with the number of time wheels or of attempts.
     *
     * @param otherwise the level for all other reasons
     */
    static Level levelOf(Throwable failure, Level otherwise) {
        for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
            if (cause instanceof EtcdException
                    || (cause instanceof StorageException
                            && !(cause instanceof StaleEpochException))) {
                return Level.DEBUG;
            }
        }
        return otherwise;
    }
}

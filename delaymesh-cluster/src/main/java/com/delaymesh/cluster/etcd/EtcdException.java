// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster.etcd;

/**
 * An operation of ETCD has failed. The subclass tells whether it may have been executed.
 *
 * <p>Messages of these exceptions contain neither values nor passwords.
 */
public abstract class EtcdException extends RuntimeException {
    /** Creates the exception. The cause is nullable. */
    protected EtcdException(String message, Throwable cause) {
        super(message, cause);
    }
}

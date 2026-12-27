// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster.etcd;

/** ETCD has rejected the operation, or it was not even sent. It was certainly not executed. */
public class EtcdUnavailableException extends EtcdException {
    /** Creates the exception. The cause is nullable. */
    public EtcdUnavailableException(String message, Throwable cause) {
        super(message, cause);
    }
}

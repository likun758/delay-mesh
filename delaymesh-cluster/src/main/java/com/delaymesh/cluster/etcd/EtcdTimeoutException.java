// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster.etcd;

/** The result of the operation is not known. It may or may not have been executed. */
public class EtcdTimeoutException extends EtcdException {
    /** Creates the exception. The cause is nullable. */
    public EtcdTimeoutException(String message, Throwable cause) {
        super(message, cause);
    }
}

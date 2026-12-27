// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster.etcd;

/** Marks the failure of a call that was never handed to a connection. */
final class NotSentException extends Exception {
    /**
     * @param cause why the call failed, nullable
     */
    NotSentException(Throwable cause) {
        super("the request was not sent", cause);
    }
}

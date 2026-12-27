// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.common;

/**
 * A request has failed. The message is returned to the caller as it is, so it must not contain
 * internal details, payloads or sink configurations.
 */
public class DelayMeshException extends RuntimeException {
    private final ErrorCode code;

    public DelayMeshException(ErrorCode code, String message) {
        super(message);
        this.code = code;
    }

    public ErrorCode code() {
        return code;
    }
}

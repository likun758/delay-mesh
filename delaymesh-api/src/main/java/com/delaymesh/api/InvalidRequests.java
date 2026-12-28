// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.api;

import com.delaymesh.common.DelayMeshException;
import com.delaymesh.common.ErrorCode;

/** Creates the exceptions for invalid requests. No message contains a value of the caller. */
final class InvalidRequests {
    private InvalidRequests() {}

    static DelayMeshException invalid(String message) {
        return new DelayMeshException(ErrorCode.INVALID_ARGUMENT, message);
    }

    static DelayMeshException tooLarge(String message) {
        return new DelayMeshException(ErrorCode.PAYLOAD_TOO_LARGE, message);
    }
}

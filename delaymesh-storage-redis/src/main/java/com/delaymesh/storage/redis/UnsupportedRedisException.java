// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.storage.redis;

/** Redis is too old. Trying again does not help. */
final class UnsupportedRedisException extends RuntimeException {
    UnsupportedRedisException(String message) {
        super(message);
    }
}

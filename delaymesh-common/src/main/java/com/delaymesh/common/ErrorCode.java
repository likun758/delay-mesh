// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.common;

/** The error codes of the public API. The API module maps them to HTTP statuses. */
public enum ErrorCode {
    INVALID_ARGUMENT,
    INVALID_DELIVER_AT,
    INVALID_SINK_CONFIG,
    SINK_TARGET_NOT_ALLOWED,
    INVALID_CURSOR,
    UNAUTHORIZED,
    MESSAGE_NOT_FOUND,
    MESSAGE_STATE_CONFLICT,
    NODE_COUNT_MISMATCH,
    PAYLOAD_TOO_LARGE,
    IDEMPOTENCY_KEY_REUSED,
    STORAGE_UNAVAILABLE,
    LEADER_UNAVAILABLE,
    NODE_NOT_READY,
    CAPACITY_EXCEEDED,
    INTERNAL_ERROR
}

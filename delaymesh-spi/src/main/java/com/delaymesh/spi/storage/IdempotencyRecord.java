// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.spi.storage;

/**
 * The message that belongs to an idempotency key.
 *
 * @param keyHash the SHA-256 of the key
 * @param messageId the ID of the message, which may not have been created yet
 * @param deliverAt when the message is due, in Unix milliseconds
 * @param fingerprint the SHA-256 of the request, to detect that a key is used for another request
 */
public record IdempotencyRecord(
        String keyHash, String messageId, long deliverAt, String fingerprint) {}

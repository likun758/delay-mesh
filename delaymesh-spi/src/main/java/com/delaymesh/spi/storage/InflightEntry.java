// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.spi.storage;

import com.delaymesh.spi.MessageRef;

/**
 * A message that is being delivered.
 *
 * @param ref the message
 * @param attemptId the current delivery
 * @param attemptEpoch the epoch in which the message was claimed
 * @param leaseUntil when the lease expires, in Unix milliseconds
 */
public record InflightEntry(MessageRef ref, String attemptId, long attemptEpoch, long leaseUntil) {}

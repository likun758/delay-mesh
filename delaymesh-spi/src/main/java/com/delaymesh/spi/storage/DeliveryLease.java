// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.spi.storage;

/**
 * The right to deliver a message for a limited time.
 *
 * @param attemptId identifies the delivery and is never used again
 * @param leaseUntil when the lease expires, in Unix milliseconds; at this time it has expired
 */
public record DeliveryLease(String attemptId, long leaseUntil) {}

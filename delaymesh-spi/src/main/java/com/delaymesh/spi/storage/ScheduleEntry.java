// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.spi.storage;

/**
 * When a pending message is due.
 *
 * @param messageId the ID of the message
 * @param nextAttemptAt when it is due, in Unix milliseconds
 */
public record ScheduleEntry(String messageId, long nextAttemptAt) {}

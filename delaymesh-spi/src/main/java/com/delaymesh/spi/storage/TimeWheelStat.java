// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.spi.storage;

/**
 * The counts of a time wheel.
 *
 * @param pending the number of pending messages
 * @param inflight the number of messages that are being delivered
 * @param latestStateExpiry when the last state expires, in Unix milliseconds; 0 if there is none
 */
public record TimeWheelStat(long pending, long inflight, long latestStateExpiry) {}

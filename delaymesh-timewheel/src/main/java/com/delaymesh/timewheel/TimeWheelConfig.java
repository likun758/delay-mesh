// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.timewheel;

/**
 * The limits of the time wheels. They only decide what {@code hasCapacity()} reports, and never
 * keep a message from being scheduled that has already been stored.
 *
 * @param maxEntriesPerNode the number of messages in memory, of all time wheels of this node
 * @param maxPendingPerWheel the number of pending messages of one time wheel, in memory or not
 */
public record TimeWheelConfig(long maxEntriesPerNode, long maxPendingPerWheel) {}

// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.spi.storage;

/**
 * A range of time. It is empty if the end is not after the start.
 *
 * @param fromInclusive the start in Unix milliseconds
 * @param toExclusive the end in Unix milliseconds, which is not part of the range
 */
public record TimeRange(long fromInclusive, long toExclusive) {}

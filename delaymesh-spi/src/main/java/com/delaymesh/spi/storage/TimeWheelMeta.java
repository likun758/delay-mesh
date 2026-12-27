// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.spi.storage;

/**
 * The metadata of a time wheel, which never changes.
 *
 * @param twId the number of the time wheel
 * @param hashTag decides where a partitioned storage keeps the data of the time wheel
 */
public record TimeWheelMeta(String twId, String hashTag) {}

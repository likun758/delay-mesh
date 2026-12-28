// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.delivery;

/**
 * The limits of the delivery, both between 1 and 100,000.
 *
 * @param maxInflight how many messages a node delivers at the same time
 * @param maxInflightPerDestination how many of them may go to the same downstream. It may be
 *     greater than {@code maxInflight}, and has no effect then
 */
public record DeliveryConfig(int maxInflight, int maxInflightPerDestination) {}

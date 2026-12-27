// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.common;

import java.util.List;

/**
 * The time wheels that accept new messages. The router derives the virtual nodes from it.
 *
 * @param version grows with every change
 * @param twIds the active time wheels; copied and immutable
 */
public record HashRing(long version, List<String> twIds) {
    public HashRing {
        twIds = List.copyOf(twIds);
    }
}

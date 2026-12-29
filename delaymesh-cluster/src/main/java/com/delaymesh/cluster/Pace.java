// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster;

import java.util.Map;
import java.util.Set;

/**
 * What limits how fast the distribution of the time wheels may change. Immutable. The times are
 * milliseconds of the same clock.
 *
 * @param waiting whether nodes are expected to register again in a moment
 * @param unseen the keys that the Controller has written, but whose result the state does not show
 * @param stableSince since when the nodes are the same, or {@code now} if nothing may be balanced
 *     for another reason
 * @param lastMovedAt when the last planned handover of each time wheel began, if this is known
 */
record Pace(
        boolean waiting,
        Set<String> unseen,
        long now,
        long stableSince,
        Map<String, Long> lastMovedAt) {
    Pace {
        unseen = Set.copyOf(unseen);
        lastMovedAt = Map.copyOf(lastMovedAt);
    }
}

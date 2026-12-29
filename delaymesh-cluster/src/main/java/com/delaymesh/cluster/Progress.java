// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster;

import java.util.Map;
import java.util.Set;

/**
 * What has happened until now, as far as it matters for the next decisions of the Controller and
 * the state does not show it. Immutable.
 *
 * @param switchovers the changes of the Leader that are not complete, by time wheel
 * @param overdue the time wheels whose new Leader has not taken over in time
 * @param unseen the time wheels that have been written, but the mirror does not show it yet
 * @param awaited the nodes that are not registered, but may be back in a moment
 * @param nanoTime the current time, only to be compared with {@link Switchover#startedAt}
 */
record Progress(
        Map<String, Switchover> switchovers,
        Set<String> overdue,
        Set<String> unseen,
        Set<String> awaited,
        long nanoTime) {
    Progress {
        switchovers = Map.copyOf(switchovers);
        overdue = Set.copyOf(overdue);
        unseen = Set.copyOf(unseen);
        awaited = Set.copyOf(awaited);
    }
}

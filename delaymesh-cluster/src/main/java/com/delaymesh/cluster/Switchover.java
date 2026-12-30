// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster;

import java.util.HashSet;
import java.util.OptionalLong;
import java.util.Set;

/**
 * What the Controller remembers about a change of the Leader until the time wheel is running again.
 * It may take several attempts with different nodes. Immutable.
 *
 * @param epoch the epoch of the latest attempt
 * @param leader the node that has been chosen in the latest attempt
 * @param former who was the Leader before the first attempt. Null if there was none, or if another
 *     Controller has made the first attempt
 * @param failed the instance IDs of those that have not taken over in time
 * @param startedAt when the first attempt was written, in nanoseconds of {@link System#nanoTime}.
 *     Empty if it is not known, or if the time wheel has never had a Leader
 * @param balancing whether the first attempt was only made to balance the nodes
 */
record Switchover(
        long epoch,
        String leader,
        Leader former,
        Set<String> failed,
        OptionalLong startedAt,
        boolean balancing) {
    Switchover {
        failed = Set.copyOf(failed);
    }

    /** Creates one that is necessary, and not only made to balance the nodes. */
    Switchover(
            long epoch, String leader, Leader former, Set<String> failed, OptionalLong startedAt) {
        this(epoch, leader, former, failed, startedAt, false);
    }

    /** Returns one that another Controller has begun. */
    static Switchover found(long epoch, String leader) {
        return new Switchover(epoch, leader, null, Set.of(), OptionalLong.empty());
    }

    /** Returns the next attempt. */
    Switchover next(String node, Set<String> failedSoFar) {
        return new Switchover(epoch + 1, node, former, failedSoFar, startedAt, balancing);
    }

    /** Returns those that have failed, and one more. */
    Set<String> failedWith(String instanceId) {
        Set<String> all = new HashSet<>(failed);
        all.add(instanceId);
        return all;
    }
}

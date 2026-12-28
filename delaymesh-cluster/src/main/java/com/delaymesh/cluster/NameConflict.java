// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster;

import java.time.Clock;
import java.time.Duration;

/**
 * Measures how long another process has been using the name of this node. The time without a
 * connection to ETCD does not count.
 */
final class NameConflict {
    private static final Duration LIMIT = Duration.ofSeconds(30);

    private final Clock clock;
    private Duration total = Duration.ZERO;

    /** When the conflict was seen most recently, null while the time does not count. */
    private Long lastSeen;

    NameConflict(Clock clock) {
        this.clock = clock;
    }

    /** Records that the conflict exists now, and returns whether it has lasted too long. */
    boolean lastsTooLong() {
        long now = clock.millis();
        if (lastSeen != null) {
            total = total.plusMillis(Math.max(0, now - lastSeen));
        }
        lastSeen = now;
        return total.compareTo(LIMIT) > 0;
    }

    /** Stops counting until the conflict is seen again. */
    void pause() {
        lastSeen = null;
    }
}

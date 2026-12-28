// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.router;

import java.time.Clock;
import java.time.Duration;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/** Remembers for a while which time wheels were full, so that new messages skip them. */
final class FullTimeWheels {
    private static final long MEMORY_MILLIS = Duration.ofSeconds(10).toMillis();

    private final Clock clock;
    private final Map<String, Long> markedAt = new ConcurrentHashMap<>();

    FullTimeWheels(Clock clock) {
        this.clock = clock;
    }

    void mark(String twId) {
        markedAt.put(twId, clock.millis());
    }

    /** Returns the time wheels that have been marked in the last 10 seconds. */
    Set<String> current() {
        long now = clock.millis();
        // Also those of the future: the clock has gone back.
        markedAt.values().removeIf(time -> time > now || now - time >= MEMORY_MILLIS);
        return Set.copyOf(markedAt.keySet());
    }
}

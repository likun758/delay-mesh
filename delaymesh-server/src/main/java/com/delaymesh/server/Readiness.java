// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.server;

import com.delaymesh.common.HashRing;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Supplier;

/** Knows why the node cannot process requests. Thread-safe. */
final class Readiness {
    /** The reasons, as they appear in the response. */
    enum Reason {
        /** The node has never been registered, or there are no time wheels yet. */
        NOT_JOINED,
        REDIS_UNAVAILABLE,
        SHUTTING_DOWN
    }

    private volatile Supplier<HashRing> ring = () -> new HashRing(0, List.of());
    private volatile boolean joined;
    private volatile boolean storageAvailable;
    private volatile boolean shuttingDown;

    void setRing(Supplier<HashRing> current) {
        ring = current;
    }

    /** The node has been registered and accepts requests. Losing ETCD later changes nothing. */
    void setJoined() {
        joined = true;
    }

    void setStorageAvailable(boolean available) {
        storageAvailable = available;
    }

    void setShuttingDown() {
        shuttingDown = true;
    }

    boolean isShuttingDown() {
        return shuttingDown;
    }

    /** Returns nothing if the node is ready. */
    List<Reason> reasons() {
        List<Reason> reasons = new ArrayList<>();
        if (!joined || ring.get().twIds().isEmpty()) {
            reasons.add(Reason.NOT_JOINED);
        }
        if (!storageAvailable) {
            reasons.add(Reason.REDIS_UNAVAILABLE);
        }
        if (shuttingDown) {
            reasons.add(Reason.SHUTTING_DOWN);
        }
        return reasons;
    }
}

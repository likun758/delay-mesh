// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster;

import com.delaymesh.common.Leadership;
import com.delaymesh.common.LeadershipListener;
import com.delaymesh.common.SwitchReason;
import java.util.List;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.event.Level;

/** Calls all listeners in their order. */
final class RoleListeners {
    private static final Logger LOG = LoggerFactory.getLogger(RoleListeners.class);

    private final List<LeadershipListener> listeners;
    private volatile boolean stopped;

    RoleListeners(List<LeadershipListener> listeners) {
        this.listeners = List.copyOf(listeners);
    }

    /**
     * Lets all listeners take over a time wheel. If one of them fails, all of them are told to undo
     * it.
     *
     * @return whether all have taken over
     */
    boolean acquired(Leadership leadership, SwitchReason reason) {
        try {
            for (LeadershipListener listener : listeners) {
                if (stopped) {
                    return false;
                }
                listener.onAcquired(leadership, reason);
            }
            return true;
        } catch (RuntimeException | Error e) {
            LOG.atLevel(DependencyFailures.levelOf(e, Level.WARN))
                    .log(
                            "Time wheel {}: taking over in epoch {} has failed",
                            leadership.twId(),
                            leadership.epoch(),
                            e);
            lost(leadership.twId(), leadership.epoch());
            return false;
        }
    }

    /** Tells all listeners that this node is no longer the Leader, even if one of them fails. */
    void lost(String twId, long epoch) {
        for (LeadershipListener listener : listeners) {
            if (stopped) {
                return;
            }
            try {
                listener.onLost(twId, epoch);
            } catch (RuntimeException | Error e) {
                LOG.error("Time wheel {}: a listener has failed to stop it", twId, e);
            }
        }
    }

    /** Makes no more calls. Those that are running go on. */
    void stop() {
        stopped = true;
    }
}

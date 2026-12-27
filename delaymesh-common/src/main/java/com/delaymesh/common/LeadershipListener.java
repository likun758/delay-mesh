// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.common;

/**
 * Is told when this node becomes the Leader of a time wheel, and when it no longer is.
 *
 * <p>The calls for one time wheel are made one after the other, those for different time wheels
 * possibly at the same time.
 */
public interface LeadershipListener {
    /**
     * This node has become the Leader. An exception means that it could not take over; {@link
     * #onLost} is then called for all listeners, to undo what has been done.
     */
    void onAcquired(Leadership leadership, SwitchReason reason);

    /**
     * This node is no longer the Leader. May be called repeatedly, and must be ignored if {@code
     * epoch} is smaller than the one that has been taken over.
     */
    void onLost(String twId, long epoch);
}

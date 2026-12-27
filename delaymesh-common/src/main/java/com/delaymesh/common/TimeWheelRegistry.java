// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.common;

import java.util.Collection;
import java.util.Optional;

/** The time wheels whose Leader is this node. Thread-safe. */
public interface TimeWheelRegistry {
    /** Returns a time wheel, or empty if this node is not its Leader. Never creates one. */
    Optional<TimeWheel> find(String twId);

    Collection<TimeWheel> all();

    /**
     * Stops and removes a time wheel after the storage has rejected its epoch. Does nothing if the
     * time wheel has another epoch by now.
     */
    void fence(String twId, long epoch);
}

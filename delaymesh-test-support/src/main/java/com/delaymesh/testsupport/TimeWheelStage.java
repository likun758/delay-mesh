// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.testsupport;

import com.delaymesh.common.LeadershipListener;
import com.delaymesh.common.TimeWheelRegistry;

/** The part of the {@link MinimalPathContract} that triggers messages when they are due. */
public interface TimeWheelStage extends AutoCloseable {
    TimeWheelRegistry registry();

    LeadershipListener listener();

    /**
     * Triggers all messages that are due at the current time, including those that still have to be
     * loaded. Returns when no background work is left.
     */
    void runUntilIdle();

    /** Stops all time wheels. */
    @Override
    void close();
}

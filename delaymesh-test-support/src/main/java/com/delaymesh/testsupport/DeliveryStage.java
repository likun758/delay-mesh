// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.testsupport;

import com.delaymesh.common.DueMessageHandler;
import com.delaymesh.common.LeadershipListener;

/** The part of the {@link MinimalPathContract} that delivers messages and records the results. */
public interface DeliveryStage extends AutoCloseable {
    DueMessageHandler handler();

    LeadershipListener listener();

    /** Finishes the deliveries of all messages that the handler has accepted. */
    void runUntilIdle();

    /** Stops accepting messages. */
    @Override
    void close();
}

// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.common;

import com.delaymesh.spi.storage.ScheduleEntry;

/**
 * Triggers the messages of one time wheel when they are due, on the node that is its Leader.
 *
 * <p>Thread-safe, except that the caller must not run {@link #start} and {@link #stop} at the same
 * time.
 */
public interface TimeWheel {
    String id();

    /** Returns the epoch in which this node took over. Writes to the storage use this one. */
    long epoch();

    /**
     * Returns whether the limits of the node and of the time wheel leave room for more messages.
     * Only checked before a new message is created.
     */
    boolean hasCapacity();

    /**
     * Schedules a message, replacing its previous entry.
     *
     * @return {@code false} if the message is due after the horizon that has been loaded, or if the
     *     time wheel has stopped
     */
    boolean add(ScheduleEntry entry);

    /** Removes a message. Does nothing if it is not scheduled. */
    void remove(String messageId);

    void start();

    /**
     * Stops the time wheel. After it returns, no further message is triggered. One that is being
     * triggered at this moment may still reach the handler, because the time wheel may be stopped
     * by its own handler and cannot wait for it.
     */
    void stop();
}

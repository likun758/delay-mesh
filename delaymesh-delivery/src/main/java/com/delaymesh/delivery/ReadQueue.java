// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.delivery;

import java.util.ArrayDeque;
import java.util.Queue;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Predicate;

/**
 * The messages whose state has to be read. Not longer than {@link DueMessages} plus what has been
 * removed there and not been skipped yet. {@link #offer} is called by the timers of the time
 * wheels, so it neither waits nor can be interrupted. Thread-safe.
 */
final class ReadQueue {
    private final Lock lock = new ReentrantLock();
    private final Condition changed = lock.newCondition();

    // Guarded by the lock.
    private final Queue<DueMessage> messages = new ArrayDeque<>();
    private boolean closed;

    /** Adds a message. Returns false if the queue is closed. */
    boolean offer(DueMessage message) {
        lock.lock();
        try {
            if (closed) {
                return false;
            }
            messages.add(message);
            changed.signal();
            return true;
        } finally {
            lock.unlock();
        }
    }

    /** Waits for the next message. Returns null when the queue is closed. */
    DueMessage take() {
        lock.lock();
        try {
            while (messages.isEmpty() && !closed) {
                changed.awaitUninterruptibly();
            }
            return messages.poll();
        } finally {
            lock.unlock();
        }
    }

    void removeIf(Predicate<DueMessage> condition) {
        lock.lock();
        try {
            messages.removeIf(condition);
        } finally {
            lock.unlock();
        }
    }

    /** Removes everything and ends all waiting. */
    void close() {
        lock.lock();
        try {
            closed = true;
            messages.clear();
            changed.signalAll();
        } finally {
            lock.unlock();
        }
    }
}

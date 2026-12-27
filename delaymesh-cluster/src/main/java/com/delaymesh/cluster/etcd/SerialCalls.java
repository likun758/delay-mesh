// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster.etcd;

import java.util.ArrayDeque;
import java.util.Deque;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Makes the calls to one receiver, one after the other, in a thread of its own. */
final class SerialCalls {
    private static final Logger LOG = LoggerFactory.getLogger(SerialCalls.class);

    private final int capacity;
    private final Thread thread;

    // Guarded by this.
    private final Deque<Runnable> waiting = new ArrayDeque<>();
    private boolean closed;

    /**
     * @param capacity how many calls may wait
     */
    SerialCalls(String name, int capacity) {
        this.capacity = capacity;
        this.thread = EtcdThreads.start(name, this::run);
    }

    /** Adds a call. Returns false if too many are waiting, or if no more calls are accepted. */
    synchronized boolean offer(Runnable call) {
        if (closed || waiting.size() >= capacity) {
            return false;
        }
        waiting.add(call);
        notifyAll();
        return true;
    }

    /** Drops all waiting calls, and accepts no more after this one. */
    synchronized void finishWith(Runnable last) {
        if (!closed) {
            waiting.clear();
            waiting.add(last);
            closed = true;
            notifyAll();
        }
    }

    /** Drops all waiting calls, and accepts no more. */
    synchronized void stop() {
        waiting.clear();
        closed = true;
        notifyAll();
    }

    /** Waits for the running call, unless this is called by it. To be used after a stop. */
    void awaitEnd(Closing closing) {
        closing.awaitEnd(thread);
    }

    private void run() {
        for (Runnable call = next(); call != null; call = next()) {
            try {
                call.run();
            } catch (Throwable e) {
                // Whatever it is, the receiver must get the calls that follow.
                LOG.error("A listener has failed", e);
            }
        }
    }

    /** Returns null if there will be no more calls. */
    private synchronized Runnable next() {
        while (waiting.isEmpty() && !closed) {
            try {
                wait();
            } catch (InterruptedException e) {
                // Only a receiver can have interrupted its own thread. The calls have to go on.
                LOG.warn("A listener has interrupted its thread", e);
            }
        }
        return waiting.poll();
    }
}

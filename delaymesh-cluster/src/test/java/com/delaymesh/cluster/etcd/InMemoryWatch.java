// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster.etcd;

import java.util.concurrent.atomic.AtomicInteger;

/** A watch of an {@link InMemoryEtcd}. */
final class InMemoryWatch {
    private final WatchHandler handler;
    private final SerialCalls calls = new SerialCalls("test-watch", EtcdLimits.MAX_WAITING_CHANGES);

    private final AtomicInteger waiting = new AtomicInteger();
    private volatile boolean ended;

    InMemoryWatch(WatchHandler handler) {
        this.handler = handler;
    }

    void add(InMemoryEtcd.Change change) {
        waiting.incrementAndGet();
        boolean added = calls.offer(() -> deliver(change));
        if (!added) {
            end();
        }
    }

    private void deliver(InMemoryEtcd.Change change) {
        try {
            handler.onChanges(change.revision(), change.puts(), change.deletes());
        } finally {
            waiting.decrementAndGet();
        }
    }

    /** Returns whether nothing is left to be delivered. */
    boolean isUpToDate() {
        return ended || waiting.get() == 0;
    }

    void end() {
        ended = true;
        calls.finishWith(handler::onEnded);
    }

    void stop() {
        calls.stop();
        calls.awaitEnd(new Closing());
    }
}

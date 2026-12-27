// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster.etcd;

/** A watch of an {@link InMemoryEtcd}. */
final class InMemoryWatch {
    private final WatchHandler handler;
    private final SerialCalls calls = new SerialCalls("test-watch", EtcdLimits.MAX_WAITING_CHANGES);

    InMemoryWatch(WatchHandler handler) {
        this.handler = handler;
    }

    void add(InMemoryEtcd.Change change) {
        boolean added =
                calls.offer(() ->
                        handler.onChanges(change.revision(), change.puts(), change.deletes()));
        if (!added) {
            end();
        }
    }

    void end() {
        calls.finishWith(handler::onEnded);
    }

    void stop() {
        calls.stop();
        calls.awaitEnd(new Closing());
    }
}

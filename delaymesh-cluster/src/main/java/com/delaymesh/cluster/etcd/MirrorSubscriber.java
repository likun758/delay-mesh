// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster.etcd;

import java.util.HashSet;
import java.util.Set;

/** Calls one listener of a mirror. Combines the changes that happen during a call. */
final class MirrorSubscriber {
    private final MirrorListener listener;
    private final SerialCalls calls = new SerialCalls("mirror-listener", 1);

    // Guarded by this.
    private Set<String> changedKeys = new HashSet<>();
    private MirrorState latest;

    MirrorSubscriber(MirrorListener listener) {
        this.listener = listener;
    }

    synchronized void publish(MirrorState state, Set<String> keys) {
        latest = state;
        changedKeys.addAll(keys);
        // If a call is waiting already, it will take this state as well.
        calls.offer(this::notifyListener);
    }

    private void notifyListener() {
        MirrorState state;
        Set<String> keys;
        synchronized (this) {
            state = latest;
            keys = changedKeys;
            changedKeys = new HashSet<>();
        }
        listener.onUpdate(state.snapshot(), Set.copyOf(keys), state.connected());
    }

    void stop() {
        calls.stop();
    }

    void awaitEnd(Closing closing) {
        calls.awaitEnd(closing);
    }
}

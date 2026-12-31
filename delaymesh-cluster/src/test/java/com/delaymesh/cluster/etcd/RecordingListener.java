// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster.etcd;

import static org.junit.jupiter.api.Assertions.assertNotNull;

import java.util.Set;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.function.Predicate;

/** Records the notifications of a mirror. */
class RecordingListener implements MirrorListener {
    record Update(EtcdSnapshot current, Set<String> changedKeys, boolean connected) {
        String value(String key) {
            return current.entries().get(key).value();
        }
    }

    private final BlockingQueue<Update> updates = new LinkedBlockingQueue<>();

    @Override
    public void onUpdate(EtcdSnapshot current, Set<String> changedKeys, boolean connected) {
        updates.add(new Update(current, changedKeys, connected));
    }

    Update next() throws InterruptedException {
        Update update = updates.poll(15, TimeUnit.SECONDS);
        assertNotNull(update, "the listener was not called");
        return update;
    }

    /** Skips other notifications. */
    Update next(Predicate<Update> expected) throws InterruptedException {
        Update update = next();
        while (!expected.test(update)) {
            update = next();
        }
        return update;
    }

    /** Forgets all notifications so far. */
    void clear() {
        updates.clear();
    }

    boolean isEmpty() {
        return updates.isEmpty();
    }
}

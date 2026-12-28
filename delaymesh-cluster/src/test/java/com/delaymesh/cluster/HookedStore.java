// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster;

import com.delaymesh.cluster.etcd.Condition;
import com.delaymesh.cluster.etcd.DelegatingStore;
import com.delaymesh.cluster.etcd.EtcdStore;
import com.delaymesh.cluster.etcd.EtcdTimeoutException;
import com.delaymesh.cluster.etcd.Write;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;

/** Runs code of a test before and after each transaction. */
final class HookedStore extends DelegatingStore {
    /** Gets the keys that are about to be written. */
    volatile Consumer<List<String>> before = keys -> {};

    /** Gets the keys of a transaction whose conditions held. */
    volatile Consumer<List<String>> after = keys -> {};

    HookedStore(EtcdStore store) {
        super(store);
    }

    @Override
    public boolean commit(List<Condition> conditions, List<Write> writes) {
        List<String> keys =
                writes.stream()
                        .map(write ->
                                switch (write) {
                                    case Write.Put put -> put.key();
                                    case Write.Delete delete -> delete.key();
                                })
                        .toList();
        before.accept(keys);
        boolean done = super.commit(conditions, writes);
        if (done) {
            after.accept(keys);
        }
        return done;
    }

    /** Fails the first time that a key with a prefix is written. */
    static Consumer<List<String>> failOnce(String prefix, AtomicBoolean failed) {
        return keys -> {
            if (keys.stream().anyMatch(key -> key.startsWith(prefix))
                    && failed.compareAndSet(false, true)) {
                throw new EtcdTimeoutException("a failure of the test", null);
            }
        };
    }
}

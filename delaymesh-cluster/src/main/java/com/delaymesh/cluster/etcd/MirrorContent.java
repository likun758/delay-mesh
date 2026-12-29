// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster.etcd;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** The content of a mirror. Leaves out what cannot be parsed, and tells the listeners. */
final class MirrorContent {
    private static final Logger LOG = LoggerFactory.getLogger(MirrorContent.class);

    private volatile MirrorState state = new MirrorState(new EtcdSnapshot(0, Map.of()), false, 0);

    // Guarded by this.
    private final List<MirrorSubscriber> subscribers = new ArrayList<>();
    private boolean closed;

    MirrorState state() {
        return state;
    }

    /** Replaces everything after it has been read again. */
    synchronized void replace(EtcdSnapshot read) {
        Map<String, EtcdEntry> before = state.snapshot().entries();
        Map<String, EtcdEntry> after = new HashMap<>();
        for (EtcdEntry entry : read.entries().values()) {
            EtcdEntry usable = isValid(entry) ? entry : before.get(entry.key());
            if (usable != null) {
                after.put(usable.key(), usable);
            }
        }
        Set<String> changedKeys = new HashSet<>(before.keySet());
        changedKeys.addAll(after.keySet());
        // Compares the revisions as well: a key may have been created again with the same value.
        changedKeys.removeIf(key -> Objects.equals(before.get(key), after.get(key)));
        update(
                new MirrorState(
                        new EtcdSnapshot(read.revision(), after), true, state.connections() + 1),
                changedKeys);
    }

    /** Applies the changes of one revision. */
    synchronized void apply(long revision, List<EtcdEntry> puts, List<String> deletes) {
        Map<String, EtcdEntry> entries = new HashMap<>(state.snapshot().entries());
        Set<String> changedKeys = new HashSet<>();
        for (EtcdEntry entry : puts) {
            if (isValid(entry)) {
                entries.put(entry.key(), entry);
                changedKeys.add(entry.key());
            }
        }
        for (String key : deletes) {
            if (entries.remove(key) != null) {
                changedKeys.add(key);
            }
        }
        update(
                new MirrorState(new EtcdSnapshot(revision, entries), true, state.connections()),
                changedKeys);
    }

    /** Keeps the content, but marks it as possibly old. */
    synchronized void disconnect() {
        update(new MirrorState(state.snapshot(), false, state.connections()), Set.of());
    }

    private void update(MirrorState next, Set<String> changedKeys) {
        if (closed) {
            return;
        }
        boolean visible = !changedKeys.isEmpty() || next.connected() != state.connected();
        state = next;
        if (visible) {
            subscribers.forEach(subscriber -> subscriber.publish(next, changedKeys));
        }
    }

    private static boolean isValid(EtcdEntry entry) {
        try {
            EntryFormat.check(entry);
            return true;
        } catch (IllegalArgumentException e) {
            LOG.error(
                    "The value of {} in ETCD is ignored and has to be repaired: {}",
                    entry.key(),
                    e.getMessage());
            return false;
        }
    }

    synchronized void add(MirrorListener listener) {
        if (closed) {
            throw new IllegalStateException("the mirror is closed");
        }
        MirrorSubscriber subscriber = new MirrorSubscriber(listener);
        subscribers.add(subscriber);
        subscriber.publish(state, state.snapshot().entries().keySet());
    }

    void close(Closing closing) {
        List<MirrorSubscriber> stopped;
        synchronized (this) {
            closed = true;
            state = new MirrorState(state.snapshot(), false, state.connections());
            stopped = List.copyOf(subscribers);
            subscribers.clear();
        }
        stopped.forEach(MirrorSubscriber::stop);
        stopped.forEach(subscriber -> subscriber.awaitEnd(closing));
    }
}

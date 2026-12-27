// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.etcdmetadata;

import com.delaymesh.cluster.etcd.EtcdSnapshot;
import com.delaymesh.cluster.etcd.MirrorListener;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.CopyOnWriteArrayList;

/** Records the notifications of a mirror. */
class RecordingListener implements MirrorListener {
    record Update(EtcdSnapshot current, Set<String> changedKeys, boolean connected) {}

    final List<Update> updates = new CopyOnWriteArrayList<>();

    @Override
    public void onUpdate(EtcdSnapshot current, Set<String> changedKeys, boolean connected) {
        updates.add(new Update(current, Set.copyOf(changedKeys), connected));
    }

    Update last() {
        return updates.getLast();
    }

    /** Returns the values of a snapshot. */
    static Map<String, String> values(EtcdSnapshot snapshot) {
        Map<String, String> values = new TreeMap<>();
        snapshot.entries().forEach((key, entry) -> values.put(key, entry.value()));
        return values;
    }
}

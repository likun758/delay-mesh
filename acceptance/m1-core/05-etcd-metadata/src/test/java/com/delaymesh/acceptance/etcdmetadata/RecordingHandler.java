// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.etcdmetadata;

import com.delaymesh.cluster.etcd.EtcdEntry;
import com.delaymesh.cluster.etcd.WatchHandler;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;

/** Records the calls of a watch. */
class RecordingHandler implements WatchHandler {
    record Change(long revision, List<EtcdEntry> puts, List<String> deletes) {}

    final List<Change> changes = new CopyOnWriteArrayList<>();
    final AtomicInteger ended = new AtomicInteger();

    @Override
    public void onChanges(long revision, List<EtcdEntry> puts, List<String> deletes) {
        changes.add(new Change(revision, List.copyOf(puts), List.copyOf(deletes)));
    }

    @Override
    public void onEnded() {
        ended.incrementAndGet();
    }
}

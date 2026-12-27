// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster.etcd;

import static org.junit.jupiter.api.Assertions.assertNotNull;

import java.util.List;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

/** Records the calls of a watch. */
class RecordingWatchHandler implements WatchHandler {
    /** One call. The end of the watch has revision -1. */
    record Call(long revision, List<EtcdEntry> puts, List<String> deletes) {
        static final Call END = new Call(-1, List.of(), List.of());
    }

    final BlockingQueue<Call> calls = new LinkedBlockingQueue<>();

    @Override
    public void onChanges(long revision, List<EtcdEntry> puts, List<String> deletes) {
        calls.add(new Call(revision, puts, deletes));
    }

    @Override
    public void onEnded() {
        calls.add(Call.END);
    }

    Call next() throws InterruptedException {
        Call call = calls.poll(10, TimeUnit.SECONDS);
        assertNotNull(call, "the handler was not called");
        return call;
    }
}

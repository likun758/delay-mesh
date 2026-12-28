// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster;

import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.ThreadPoolExecutor;

/** Creates the threads of this package. */
final class ClusterThreads {
    private ClusterThreads() {}

    /**
     * Creates a pool that silently drops everything after its shutdown, except for what has been
     * submitted before without a delay.
     */
    static ScheduledThreadPoolExecutor pool(String name, int threads) {
        ScheduledThreadPoolExecutor pool =
                new ScheduledThreadPoolExecutor(
                        threads,
                        Thread.ofPlatform()
                                .daemon()
                                .name("delaymesh-cluster-" + name + "-", 0)
                                .factory(),
                        new ThreadPoolExecutor.DiscardPolicy());
        pool.setExecuteExistingDelayedTasksAfterShutdownPolicy(false);
        pool.setRemoveOnCancelPolicy(true);
        return pool;
    }
}

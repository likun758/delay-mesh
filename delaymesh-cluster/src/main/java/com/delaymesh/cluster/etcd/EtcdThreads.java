// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster.etcd;

import java.util.concurrent.ThreadFactory;

/**
 * Creates the threads of this package. They are platform threads: a virtual one could be held up by
 * others that block the threads they share, and with it the renewal of the lease.
 */
final class EtcdThreads {
    private static final String PREFIX = "delaymesh-etcd-";

    private EtcdThreads() {}

    static ThreadFactory factory(String name) {
        return Thread.ofPlatform().daemon().name(PREFIX + name + "-", 0).factory();
    }

    static Thread start(String name, Runnable task) {
        return Thread.ofPlatform().daemon().name(PREFIX + name).start(task);
    }
}

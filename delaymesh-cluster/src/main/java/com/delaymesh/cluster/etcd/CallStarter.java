// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster.etcd;

import io.grpc.Context;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

/**
 * The threads that start the calls. The callers do not do it themselves, because the thread that
 * starts the first call of a client also looks up the host names.
 */
final class CallStarter extends ThreadPoolExecutor {
    private static final int THREADS = 2;
    private static final int MAX_WAITING = 1_000;

    CallStarter() {
        super(
                THREADS,
                THREADS,
                0,
                TimeUnit.SECONDS,
                new LinkedBlockingQueue<>(MAX_WAITING),
                EtcdThreads.factory("start"));
    }

    /** Passes on the deadline of the caller. jetcd uses these threads for its own steps, too. */
    @Override
    public void execute(Runnable command) {
        super.execute(Context.current().wrap(command));
    }
}

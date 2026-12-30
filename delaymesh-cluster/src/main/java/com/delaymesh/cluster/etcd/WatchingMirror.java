// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster.etcd;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Reads everything and then watches the changes that follow. Whenever the watch ends, it starts
 * from the beginning.
 */
final class WatchingMirror implements EtcdMirror {
    private static final Logger LOG = LoggerFactory.getLogger(WatchingMirror.class);

    /**
     * The store waits as well between two connections, and starts to count a little later. Asking
     * it too early would waste an attempt.
     */
    private static final Duration MARGIN = Duration.ofMillis(50);

    private final EtcdStore store;
    private final MirrorContent content = new MirrorContent();
    private final CompletableFuture<Void> loaded = new CompletableFuture<>();
    private final CountDownLatch closing = new CountDownLatch(1);

    /** Null before the start. Guarded by this. */
    private Thread follower;

    WatchingMirror(EtcdStore store) {
        this.store = store;
    }

    @Override
    public void start() {
        synchronized (this) {
            requireOpen();
            if (follower == null) {
                follower = EtcdThreads.start("mirror", this::follow);
            }
        }
        try {
            loaded.get();
        } catch (ExecutionException e) {
            throw new IllegalStateException("the mirror was closed while it was starting", e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("interrupted while the mirror was starting", e);
        }
    }

    private void requireOpen() {
        if (isClosed()) {
            throw new IllegalStateException("the mirror is closed");
        }
    }

    private boolean isClosed() {
        return closing.getCount() == 0;
    }

    private void follow() {
        int failures = 0;
        try {
            while (!isClosed()) {
                long start = System.nanoTime();
                failures = followOnce() ? 0 : failures + 1;
                if (failures > 0) {
                    Duration delay = EtcdLimits.reconnectDelay(failures).plus(MARGIN);
                    // From the start: an attempt may already have taken as long as the delay.
                    long left = delay.toNanos() - (System.nanoTime() - start);
                    closing.await(left, TimeUnit.NANOSECONDS);
                }
            }
        } catch (InterruptedException e) {
            // Only close() interrupts this thread, and its last action is to end.
            LOG.debug("The mirror has been closed");
        }
    }

    /**
     * Follows ETCD until the connection is lost.
     *
     * @return whether it worked for a while. If not, there should be a pause before the next time
     */
    private boolean followOnce() throws InterruptedException {
        try {
            EtcdSnapshot read = store.readAll();
            content.replace(read);
            loaded.complete(null);
            long start = System.nanoTime();
            watchFrom(read.revision() + 1);
            return System.nanoTime() - start >= EtcdLimits.MAX_RECONNECT_DELAY.toNanos();
        } catch (EtcdException e) {
            if (!isClosed()) {
                LOG.debug("ETCD cannot be read and will be tried again: {}", e.getMessage());
            }
        } catch (RuntimeException | Error e) {
            // Nobody would notice if this thread ended.
            if (!isClosed()) {
                LOG.error("Following ETCD has failed and will be tried again", e);
            }
        } finally {
            content.disconnect();
        }
        return false;
    }

    /** Applies the changes until the watch ends. */
    private void watchFrom(long revision) throws InterruptedException {
        CountDownLatch ended = new CountDownLatch(1);
        AutoCloseable watch =
                store.watch(
                        revision,
                        new WatchHandler() {
                            @Override
                            public void onChanges(
                                    long revision, List<EtcdEntry> puts, List<String> deletes) {
                                content.apply(revision, puts, deletes);
                            }

                            @Override
                            public void onEnded() {
                                ended.countDown();
                            }
                        });
        try {
            ended.await();
        } finally {
            close(watch);
        }
    }

    private static void close(AutoCloseable watch) {
        try {
            watch.close();
        } catch (Exception e) {
            LOG.debug("A watch cannot be closed", e);
        }
    }

    @Override
    public EtcdSnapshot current() {
        return content.state().snapshot();
    }

    @Override
    public boolean connected() {
        return content.state().connected();
    }

    @Override
    public long connections() {
        return content.state().connections();
    }

    @Override
    public void addListener(MirrorListener listener) {
        content.add(listener);
    }

    @Override
    public void close() {
        Closing limit = new Closing();
        Thread running;
        synchronized (this) {
            closing.countDown();
            running = follower;
        }
        loaded.completeExceptionally(new IllegalStateException("the mirror is closed"));
        if (running != null) {
            running.interrupt();
        }
        content.close(limit);
        if (running != null) {
            limit.awaitEnd(running);
        }
    }
}

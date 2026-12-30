// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster.etcd;

import io.etcd.jetcd.ByteSequence;
import io.etcd.jetcd.KeyValue;
import io.etcd.jetcd.Watch;
import io.etcd.jetcd.common.exception.EtcdExceptionFactory;
import io.etcd.jetcd.kv.GetResponse;
import io.etcd.jetcd.options.WatchOption;
import io.etcd.jetcd.watch.WatchEvent;
import io.etcd.jetcd.watch.WatchResponse;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * One watch on one connection. It ends with the first error.
 *
 * <p>jetcd would continue by itself, but possibly from a later revision than the last one it has
 * reported.
 */
final class EtcdWatch implements AutoCloseable, Watch.Listener {
    private static final Logger LOG = LoggerFactory.getLogger(EtcdWatch.class);

    private final String prefix;
    private final long fromRevision;
    private final WatchHandler handler;
    private final ScheduledExecutorService timer;
    private final Consumer<EtcdWatch> onClosed;
    private final SerialCalls calls = new SerialCalls("watch", EtcdLimits.MAX_WAITING_CHANGES);

    // Guarded by this.
    private Watch.Watcher watcher;
    private ScheduledFuture<?> probes;
    private boolean finished;

    /**
     * @param prefix is removed from the keys
     * @param timer starts the reads that check the connection
     * @param onClosed is called when the handler will not be called any more
     */
    EtcdWatch(
            String prefix,
            long fromRevision,
            WatchHandler handler,
            ScheduledExecutorService timer,
            Consumer<EtcdWatch> onClosed) {
        this.prefix = prefix;
        this.fromRevision = fromRevision;
        this.handler = handler;
        this.timer = timer;
        this.onClosed = onClosed;
    }

    static EtcdEntry toEntry(String prefix, KeyValue read) {
        return new EtcdEntry(
                Bytes.toString(read.getKey()).substring(prefix.length()),
                Bytes.toString(read.getValue()),
                read.getCreateRevision(),
                read.getModRevision());
    }

    void start(EtcdConnection connection, ByteSequence key) {
        WatchOption option =
                WatchOption.builder()
                        .isPrefix(true)
                        .withRevision(fromRevision)
                        // A server that is separated from the others gets no changes.
                        .withRequireLeader(true)
                        .build();
        Watch.Watcher started = connection.client().getWatchClient().watch(key, option, this);
        ScheduledFuture<?> scheduled =
                timer.scheduleAtFixedRate(
                        () -> probe(connection, key),
                        0,
                        EtcdLimits.PROBE_INTERVAL.toMillis(),
                        TimeUnit.MILLISECONDS);
        boolean late;
        synchronized (this) {
            watcher = started;
            probes = scheduled;
            late = finished;
        }
        if (late) {
            release();
        }
        connection.broken().thenAccept(reason -> end("the connection does not work"));
    }

    /** gRPC does not notice when the server stops answering, so this asks it something. */
    private void probe(EtcdConnection connection, ByteSequence key) {
        connection
                .client()
                .getKVClient()
                .get(key)
                .whenComplete((response, failure) -> onProbe(response, failure));
    }

    private void onProbe(GetResponse response, Throwable failure) {
        if (failure != null) {
            end(Failures.toException("checking the connection", failure).getMessage());
        } else if (response.getHeader().getRevision() < fromRevision - 1) {
            // The watch would silently wait until ETCD gets to the revision.
            end("ETCD has gone back to an earlier revision");
        }
    }

    @Override
    public void onNext(WatchResponse response) {
        List<WatchEvent> events = response.getEvents();
        int start = 0;
        for (int i = 1; i <= events.size(); i++) {
            if (i == events.size() || revision(events.get(i)) != revision(events.get(start))) {
                add(events.subList(start, i));
                start = i;
            }
        }
    }

    private static long revision(WatchEvent event) {
        return event.getKeyValue().getModRevision();
    }

    /** Adds the changes of one revision. */
    private void add(List<WatchEvent> events) {
        List<EtcdEntry> puts = new ArrayList<>();
        List<String> deletes = new ArrayList<>();
        for (WatchEvent event : events) {
            EtcdEntry entry = toEntry(prefix, event.getKeyValue());
            if (event.getEventType() == WatchEvent.EventType.DELETE) {
                deletes.add(entry.key());
            } else {
                puts.add(entry);
            }
        }
        long revision = revision(events.getFirst());
        boolean added = calls.offer(() -> report(revision, puts, deletes));
        if (!added) {
            end("too many changes are waiting");
        }
    }

    private void report(long revision, List<EtcdEntry> puts, List<String> deletes) {
        try {
            handler.onChanges(revision, puts, deletes);
        } catch (Throwable e) {
            LOG.error("The handler of a watch has failed", e);
            // It has missed a change.
            end("the handler has failed");
        }
    }

    @Override
    public void onError(Throwable failure) {
        end(EtcdExceptionFactory.toEtcdException(failure).getMessage());
    }

    @Override
    public void onCompleted() {
        end("ETCD has ended it");
    }

    private void end(String reason) {
        if (finish()) {
            LOG.debug("A watch has ended: {}", reason);
            calls.finishWith(this::reportEnd);
        }
    }

    private void reportEnd() {
        try {
            handler.onEnded();
        } finally {
            onClosed.accept(this);
        }
    }

    /** Returns false if it has been finished before. */
    private boolean finish() {
        synchronized (this) {
            if (finished) {
                return false;
            }
            finished = true;
        }
        release();
        return true;
    }

    private void release() {
        Watch.Watcher started;
        synchronized (this) {
            started = watcher;
            if (probes != null) {
                probes.cancel(false);
            }
        }
        if (started != null) {
            // Not here, because this may be a callback of jetcd that still uses the watcher.
            timer.execute(started::close);
        }
    }

    /** Lets the handler get no more calls, but does not wait for a running one. */
    void stop() {
        finish();
        calls.stop();
        onClosed.accept(this);
    }

    void awaitEnd(Closing closing) {
        calls.awaitEnd(closing);
    }

    @Override
    public void close() {
        stop();
        awaitEnd(new Closing());
    }
}

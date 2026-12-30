// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.server;

import io.opentelemetry.context.Context;
import io.opentelemetry.sdk.trace.ReadWriteSpan;
import io.opentelemetry.sdk.trace.ReadableSpan;
import io.opentelemetry.sdk.trace.SpanProcessor;
import io.opentelemetry.sdk.trace.data.SpanData;
import io.opentelemetry.sdk.trace.export.SpanExporter;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.Queue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.LongAdder;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.LongSupplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Exports the spans in batches, in a thread of its own. Nobody waits for it: a span that finds no
 * room is dropped, and so is a batch whose export fails or takes too long. Unlike the processor of
 * OpenTelemetry, this one tells how many spans were dropped, and also logs it from time to time.
 * Thread-safe.
 */
final class BackgroundExport implements SpanProcessor {

    /** How many spans can wait for their export. */
    static final int MAX_WAITING = 2_048;

    static final Duration TIMEOUT = Duration.ofSeconds(3);

    private static final Logger LOG = LoggerFactory.getLogger(BackgroundExport.class);
    private static final int MAX_BATCH = 512;

    /** How long a span waits for others that are sent together with it. */
    private static final long MAX_DELAY_NANOS = Duration.ofSeconds(1).toNanos();

    /** At most one warning in this time. */
    private static final long WARNING_INTERVAL = Duration.ofMinutes(1).toNanos();

    private final SpanExporter exporter;
    private final LongSupplier nanoTime;
    private final LongAdder dropped = new LongAdder();

    private final ReentrantLock lock = new ReentrantLock();
    private final Condition mayBegin = lock.newCondition();
    private final Condition batchEnded = lock.newCondition();

    // Guarded by the lock.
    private final Queue<ReadableSpan> waiting = new ArrayDeque<>();

    /** How many spans have been accepted, and how many of them have been exported or dropped. */
    private long accepted;

    private long ended;

    /** So many of the accepted spans are exported without waiting for others. */
    private long urgent;

    // Only used by the thread.
    private boolean everWarned;
    private long warnedAt;
    private long droppedBefore;

    /** Starts the thread, which never ends, but does not keep the process alive. */
    BackgroundExport(SpanExporter exporter) {
        this(exporter, System::nanoTime);
    }

    /**
     * @param nanoTime decides when a warning is logged again
     */
    BackgroundExport(SpanExporter exporter, LongSupplier nanoTime) {
        this.exporter = exporter;
        this.nanoTime = nanoTime;
        Thread.ofPlatform().daemon().name("dm-server-span-export").start(this::run);
    }

    /** Returns the number of spans that were dropped so far. */
    long dropped() {
        return dropped.sum();
    }

    @Override
    public void onStart(Context parent, ReadWriteSpan span) {}

    @Override
    public boolean isStartRequired() {
        return false;
    }

    @Override
    public boolean isEndRequired() {
        return true;
    }

    @Override
    public void onEnd(ReadableSpan span) {
        if (span.getSpanContext().isSampled() && !accept(span)) {
            dropped.increment();
        }
    }

    private boolean accept(ReadableSpan span) {
        lock.lock();
        try {
            if (waiting.size() == MAX_WAITING) {
                return false;
            }
            waiting.add(span);
            accepted++;
            if (waiting.size() == 1 || waiting.size() == MAX_BATCH) {
                mayBegin.signal();
            }
            return true;
        } finally {
            lock.unlock();
        }
    }

    /** Exports all spans that have ended so far, and waits for it until the limit. */
    void flush(Duration limit) throws InterruptedException {
        long left = limit.toNanos();
        lock.lockInterruptibly();
        try {
            long target = accepted;
            urgent = target;
            mayBegin.signal();
            while (ended < target && left > 0) {
                left = batchEnded.awaitNanos(left);
            }
        } finally {
            lock.unlock();
        }
    }

    private void run() {
        try {
            while (true) {
                List<ReadableSpan> batch = nextBatch();
                if (!export(batch)) {
                    dropped.add(batch.size());
                }
                warnIfDropped();
                end(batch.size());
            }
        } catch (InterruptedException e) {
            // Nobody has a reason to do this.
            LOG.error("The export of traces has ended", e);
        }
    }

    /** Only with the number: the reason could contain the address or the response. */
    private void warnIfDropped() {
        long count = dropped() - droppedBefore;
        long now = nanoTime.getAsLong();
        if (count == 0 || (everWarned && now - warnedAt < WARNING_INTERVAL)) {
            return;
        }
        LOG.warn("{} spans have not been exported and are lost", count);
        everWarned = true;
        warnedAt = now;
        droppedBefore += count;
    }

    private List<ReadableSpan> nextBatch() throws InterruptedException {
        lock.lockInterruptibly();
        try {
            while (waiting.isEmpty()) {
                mayBegin.await();
            }
            long left = MAX_DELAY_NANOS;
            while (waiting.size() < MAX_BATCH && urgent <= ended && left > 0) {
                left = mayBegin.awaitNanos(left);
            }
            List<ReadableSpan> batch = new ArrayList<>();
            while (batch.size() < MAX_BATCH && !waiting.isEmpty()) {
                batch.add(waiting.remove());
            }
            return batch;
        } finally {
            lock.unlock();
        }
    }

    /** Returns whether it was successful in time. */
    private boolean export(List<ReadableSpan> batch) {
        try {
            List<SpanData> spans = batch.stream().map(ReadableSpan::toSpanData).toList();
            return exporter.export(spans)
                    .join(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS)
                    .isSuccess();
        } catch (RuntimeException | Error e) {
            // The thread has to go on.
            LOG.debug("Exporting traces has failed: {}", e.getClass().getName());
            return false;
        }
    }

    private void end(int count) {
        lock.lock();
        try {
            ended += count;
            batchEnded.signalAll();
        } finally {
            lock.unlock();
        }
    }
}

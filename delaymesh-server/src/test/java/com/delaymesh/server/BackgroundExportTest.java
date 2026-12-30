// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.server;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import ch.qos.logback.classic.Level;
import io.opentelemetry.api.trace.Tracer;
import io.opentelemetry.sdk.common.CompletableResultCode;
import io.opentelemetry.sdk.trace.SdkTracerProvider;
import io.opentelemetry.sdk.trace.data.SpanData;
import io.opentelemetry.sdk.trace.export.SpanExporter;
import io.opentelemetry.sdk.trace.samplers.Sampler;
import java.time.Duration;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Supplier;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(30)
class BackgroundExportTest {
    private static final Duration LONG = Duration.ofSeconds(20);

    private final FakeExporter exporter = new FakeExporter();
    private final BackgroundExport export = new BackgroundExport(exporter);
    private final Tracer tracer =
            SdkTracerProvider.builder().addSpanProcessor(export).build().get("test");

    /** Answers as the test wants. By default, everything is successful. */
    private static final class FakeExporter implements SpanExporter {
        final BlockingQueue<List<String>> batches = new LinkedBlockingQueue<>();
        volatile Supplier<CompletableResultCode> answer = CompletableResultCode::ofSuccess;

        @Override
        public CompletableResultCode export(Collection<SpanData> spans) {
            batches.add(spans.stream().map(SpanData::getName).toList());
            return answer.get();
        }

        @Override
        public CompletableResultCode flush() {
            return CompletableResultCode.ofSuccess();
        }

        @Override
        public CompletableResultCode shutdown() {
            return CompletableResultCode.ofSuccess();
        }
    }

    private void end(int count) {
        for (int i = 0; i < count; i++) {
            tracer.spanBuilder("span").startSpan().end();
        }
    }

    @Test
    void exportsInBatchesByItself() throws InterruptedException {
        end(600);

        int exported = 0;
        while (exported < 600) {
            int size = exporter.batches.take().size();
            assertTrue(size <= 512, "" + size);
            exported += size;
        }
        assertEquals(600, exported);
        assertEquals(0, export.dropped());
    }

    @Test
    void ignoresWhatIsNotSampled() throws InterruptedException {
        SdkTracerProvider.builder()
                .setSampler(Sampler.alwaysOff())
                .addSpanProcessor(export)
                .build()
                .get("test")
                .spanBuilder("not sampled")
                .startSpan()
                .end();
        end(1);
        export.flush(LONG);

        assertEquals(List.of("span"), exporter.batches.take());
        assertTrue(exporter.batches.isEmpty());
    }

    @Test
    void countsWhatFindsNoRoomAndWaitsForNothing() throws InterruptedException {
        CompletableResultCode pending = new CompletableResultCode();
        exporter.answer = () -> pending;
        end(1);
        exporter.batches.take();
        long begin = System.nanoTime();
        end(BackgroundExport.MAX_WAITING + 10);

        assertTrue(System.nanoTime() - begin < Duration.ofSeconds(2).toNanos());
        assertEquals(10, export.dropped());

        exporter.answer = CompletableResultCode::ofSuccess;
        pending.succeed();
        export.flush(LONG);
        assertEquals(10, export.dropped());
    }

    @Test
    void countsEachSpanOfAFailedBatch() throws InterruptedException {
        exporter.answer = CompletableResultCode::ofFailure;
        end(3);
        export.flush(LONG);
        assertEquals(3, export.dropped());

        exporter.answer =
                () -> {
                    throw new IllegalStateException("a failure of the test");
                };
        end(2);
        export.flush(LONG);
        assertEquals(5, export.dropped());

        exporter.answer = CompletableResultCode::ofSuccess;
        end(1);
        export.flush(LONG);
        assertEquals(5, export.dropped());
    }

    @Test
    void givesUpAnExportThatTakesTooLong() throws InterruptedException {
        exporter.answer = CompletableResultCode::new;
        end(1);
        long begin = System.nanoTime();
        export.flush(LONG);

        Duration waited = Duration.ofNanos(System.nanoTime() - begin);
        assertTrue(waited.compareTo(Duration.ofMillis(2_900)) > 0, waited::toString);
        assertTrue(waited.compareTo(Duration.ofSeconds(6)) < 0, waited::toString);
        assertEquals(1, export.dropped());
    }

    @Test
    void flushingEndsInTime() throws InterruptedException {
        exporter.answer = CompletableResultCode::new;
        end(1);
        exporter.batches.take();
        end(1);
        long begin = System.nanoTime();
        export.flush(Duration.ofMillis(100));

        assertTrue(System.nanoTime() - begin < Duration.ofSeconds(1).toNanos());
    }

    @Test
    void flushingWithoutSpansReturnsAtOnce() throws InterruptedException {
        long begin = System.nanoTime();
        export.flush(LONG);

        assertTrue(System.nanoTime() - begin < Duration.ofSeconds(1).toNanos());
    }

    @Test
    void warnsAboutLostSpansOnceInAMinute() throws InterruptedException {
        AtomicLong now = new AtomicLong();
        FakeExporter failing = new FakeExporter();
        failing.answer = CompletableResultCode::ofFailure;
        BackgroundExport watched = new BackgroundExport(failing, now::get);
        Tracer spans = SdkTracerProvider.builder().addSpanProcessor(watched).build().get("test");
        try (RecordedLogs logs = new RecordedLogs()) {
            for (long seconds : new long[] {0, 1, 59, 60}) {
                now.set(Duration.ofSeconds(seconds).toNanos());
                spans.spanBuilder("span").startSpan().end();
                watched.flush(LONG);
            }

            List<RecordedLogs.Entry> warnings = logs.containing("spans have not been exported");
            assertEquals(
                    List.of(
                            "1 spans have not been exported and are lost",
                            "3 spans have not been exported and are lost"),
                    warnings.stream().map(RecordedLogs.Entry::text).toList());
            assertEquals(Level.WARN, warnings.getFirst().level());
        }
    }
}

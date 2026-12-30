// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.server;

import io.opentelemetry.api.GlobalOpenTelemetry;
import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.context.Context;
import io.opentelemetry.exporter.otlp.http.trace.OtlpHttpSpanExporter;
import io.opentelemetry.sdk.OpenTelemetrySdk;
import io.opentelemetry.sdk.resources.Resource;
import io.opentelemetry.sdk.trace.ReadWriteSpan;
import io.opentelemetry.sdk.trace.ReadableSpan;
import io.opentelemetry.sdk.trace.SdkTracerProvider;
import io.opentelemetry.sdk.trace.SdkTracerProviderBuilder;
import io.opentelemetry.sdk.trace.SpanProcessor;
import io.opentelemetry.sdk.trace.samplers.Sampler;

/**
 * The SDK of OpenTelemetry. It is always there, because the logs need the IDs of the traces, but
 * exports nothing if there is no address.
 *
 * <p>There is one for the whole process, because the modules find it through a global object that
 * can only be set once. The first node creates it with its settings, and it remains when that node
 * is closed: others may be running, or may be started later.
 */
final class Tracing implements AutoCloseable {

    /** Guarded by the class. */
    private static Tracing instance;

    private final OpenTelemetrySdk sdk;

    /** Null if nothing is exported. Then there is no thread either. */
    private final BackgroundExport export;

    /** Only for {@link #start} and tests. */
    Tracing(TelemetrySettings settings) {
        export =
                settings.tracesUrl() == null
                        ? null
                        : new BackgroundExport(createExporter(settings.tracesUrl()));
        SdkTracerProviderBuilder tracers =
                SdkTracerProvider.builder()
                        .setSampler(
                                Sampler.parentBased(
                                        Sampler.traceIdRatioBased(settings.samplingRatio())))
                        .addResource(
                                Resource.builder()
                                        .put(AttributeKey.stringKey("service.name"), "delaymesh")
                                        .build());
        tracers.addSpanProcessor(export == null ? new WithoutExport() : export);
        sdk = OpenTelemetrySdk.builder().setTracerProvider(tracers.build()).build();
    }

    /** Without any processor, the SDK would not create trace IDs. */
    private static final class WithoutExport implements SpanProcessor {
        @Override
        public void onStart(Context parent, ReadWriteSpan span) {}

        @Override
        public boolean isStartRequired() {
            return false;
        }

        @Override
        public void onEnd(ReadableSpan span) {}

        @Override
        public boolean isEndRequired() {
            return false;
        }
    }

    private static OtlpHttpSpanExporter createExporter(String url) {
        // Without retries: the spans of the next batch would have to wait even longer.
        return OtlpHttpSpanExporter.builder()
                .setEndpoint(url)
                .setTimeout(BackgroundExport.TIMEOUT)
                .setRetryPolicy(null)
                .build();
    }

    /**
     * Makes sure that the process has an SDK. Must be called before the modules are created.
     *
     * @param settings are ignored if there is one already
     */
    static synchronized Tracing start(TelemetrySettings settings) {
        if (instance == null) {
            instance = new Tracing(settings);
        }
        // Somebody else may have set it, such as the agent of OpenTelemetry, which exports itself.
        if (!GlobalOpenTelemetry.isSet()) {
            GlobalOpenTelemetry.set(instance.sdk());
        }
        return instance;
    }

    OpenTelemetry sdk() {
        return sdk;
    }

    /** Returns the number of spans of this process that were not exported, although sampled. */
    long dropped() {
        return export == null ? 0 : export.dropped();
    }

    /** Exports what is left of a node that stops. Does not end the export of the others. */
    @Override
    public void close() {
        if (export == null) {
            return;
        }
        try {
            export.flush(BackgroundExport.TIMEOUT);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}

// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.delivery;

import com.delaymesh.spi.storage.MessageState;
import io.opentelemetry.api.GlobalOpenTelemetry;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.SpanBuilder;
import io.opentelemetry.api.trace.SpanContext;
import io.opentelemetry.api.trace.SpanKind;
import io.opentelemetry.api.trace.propagation.W3CTraceContextPropagator;
import io.opentelemetry.context.Context;
import java.util.HashMap;
import java.util.Map;

/**
 * The trace of one delivery. It is always a new one, because the message may have been submitted
 * long ago, but it has a link to the trace of the submission.
 */
final class DeliveryTrace {

    /** The result of a delivery that has no effect on the message. */
    static final String SUPERSEDED = "superseded";

    private static final String TRACE_PARENT = "traceparent";

    private final MessageState state;
    private final SpanContext origin;
    private final Span span;

    /** Only used by the thread of the delivery. */
    private boolean hasResult;

    private DeliveryTrace(MessageState state, SpanContext origin, Span span) {
        this.state = state;
        this.origin = origin;
        this.span = span;
    }

    static DeliveryTrace start(MessageState state) {
        SpanContext origin = parse(state.traceParent());
        SpanBuilder builder =
                GlobalOpenTelemetry.getOrNoop()
                        .getTracer("com.delaymesh.delivery")
                        .spanBuilder("delivery")
                        .setNoParent()
                        .setSpanKind(SpanKind.CLIENT);
        if (origin.isValid()) {
            builder.addLink(origin);
        }
        // Set afterwards, because this costs nothing if the span is not sampled.
        Span span =
                builder.startSpan()
                        .setAttribute("message_id", state.ref().messageId())
                        .setAttribute("tw_id", state.ref().twId())
                        .setAttribute("attempt", state.attempt())
                        .setAttribute("sink_type", state.sinkType());
        return new DeliveryTrace(state, origin, span);
    }

    /** Returns an invalid context if there is none or if it cannot be read. */
    private static SpanContext parse(String traceParent) {
        Context context =
                W3CTraceContextPropagator.getInstance()
                        .extract(
                                Context.root(),
                                traceParent,
                                (value, name) -> name.equals(TRACE_PARENT) ? value : null);
        return Span.fromContext(context).getSpanContext();
    }

    /**
     * Runs the delivery, and ends the trace afterwards. If the delivery fails before it has a
     * result, it is one that is not used: the message is delivered again.
     */
    void run(Runnable delivery) {
        try {
            Context.root().with(span).wrap(delivery).run();
        } finally {
            if (!hasResult) {
                setResult(SUPERSEDED, null);
            }
            span.end();
        }
    }

    /** Returns the trace ID of the submission, or null if it is not known. */
    String originTraceId() {
        return origin.isValid() ? origin.getTraceId() : null;
    }

    /**
     * Returns the context that the downstream continues. If tracing is not set up in this process,
     * this is the one of the submission.
     */
    String traceParent() {
        Map<String, String> headers = new HashMap<>();
        W3CTraceContextPropagator.getInstance()
                .inject(Context.root().with(span), headers, Map::put);
        return headers.getOrDefault(TRACE_PARENT, state.traceParent());
    }

    /**
     * @param errorCode null if there was no error
     */
    void setResult(String result, String errorCode) {
        hasResult = true;
        span.setAttribute("result", result);
        if (errorCode != null) {
            span.setAttribute("error_code", errorCode);
        }
    }
}

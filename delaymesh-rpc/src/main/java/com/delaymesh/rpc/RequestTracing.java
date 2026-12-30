// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.rpc;

import com.delaymesh.spi.MessageRef;
import io.grpc.CallOptions;
import io.grpc.Channel;
import io.grpc.ClientCall;
import io.grpc.ClientInterceptor;
import io.grpc.Contexts;
import io.grpc.ForwardingClientCall.SimpleForwardingClientCall;
import io.grpc.Metadata;
import io.grpc.MethodDescriptor;
import io.grpc.ServerCall;
import io.grpc.ServerCallHandler;
import io.grpc.ServerInterceptor;
import io.opentelemetry.api.GlobalOpenTelemetry;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.SpanKind;
import io.opentelemetry.api.trace.propagation.W3CTraceContextPropagator;
import io.opentelemetry.context.Context;
import io.opentelemetry.context.propagation.TextMapGetter;

/**
 * Passes the trace of a request on to the node that executes it. Only {@code traceparent} is passed
 * on, never {@code tracestate}.
 */
final class RequestTracing {

    private static final Metadata.Key<String> TRACE_PARENT =
            Metadata.Key.of("traceparent", Metadata.ASCII_STRING_MARSHALLER);

    /** The context of the caller, while a request is processed. */
    private static final io.grpc.Context.Key<Context> CALLER =
            io.grpc.Context.keyWithDefault("caller", Context.root());

    /** The propagator asks for {@code tracestate} as well, and gets nothing. */
    private static final TextMapGetter<Metadata> HEADERS =
            (headers, name) -> name.equals(TRACE_PARENT.name()) ? headers.get(TRACE_PARENT) : null;

    private RequestTracing() {}

    /** Adds the current context to the requests. */
    static final class Sender implements ClientInterceptor {

        @Override
        public <Q, P> ClientCall<Q, P> interceptCall(
                MethodDescriptor<Q, P> method, CallOptions options, Channel next) {
            return new SimpleForwardingClientCall<>(next.newCall(method, options)) {
                @Override
                public void start(Listener<P> listener, Metadata headers) {
                    W3CTraceContextPropagator.getInstance()
                            .inject(
                                    Context.current(),
                                    headers,
                                    (target, name, value) -> {
                                        if (name.equals(TRACE_PARENT.name())) {
                                            target.put(TRACE_PARENT, value);
                                        }
                                    });
                    super.start(listener, headers);
                }
            };
        }
    }

    /** Keeps the context of the caller for {@link #inSpan}. */
    static final class Receiver implements ServerInterceptor {

        @Override
        public <Q, P> ServerCall.Listener<Q> interceptCall(
                ServerCall<Q, P> call, Metadata headers, ServerCallHandler<Q, P> next) {
            Context caller =
                    W3CTraceContextPropagator.getInstance()
                            .extract(Context.root(), headers, HEADERS);
            return Contexts.interceptCall(
                    io.grpc.Context.current().withValue(CALLER, caller), call, headers, next);
        }
    }

    /** Processes a received request in a span that continues the trace of the caller. */
    static void inSpan(String name, Runnable request) {
        Span span =
                GlobalOpenTelemetry.getOrNoop()
                        .getTracer("com.delaymesh.rpc")
                        .spanBuilder(name)
                        .setParent(CALLER.get())
                        .setSpanKind(SpanKind.SERVER)
                        .startSpan();
        try {
            CALLER.get().with(span).wrap(request).run();
        } finally {
            span.end();
        }
    }

    /** Adds to the current span which message it is about. */
    static void setMessage(MessageRef ref) {
        Span.current().setAttribute("message_id", ref.messageId());
        Span.current().setAttribute("tw_id", ref.twId());
    }

    /** Adds to the current span why the request was not executed. */
    static void setError(String code) {
        Span.current().setAttribute("error_code", code);
    }
}

// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster.etcd;

import io.etcd.jetcd.api.LeaseGrpc;
import io.etcd.jetcd.api.WatchGrpc;
import io.grpc.Attributes;
import io.grpc.CallOptions;
import io.grpc.Channel;
import io.grpc.ClientCall;
import io.grpc.ClientInterceptor;
import io.grpc.ClientStreamTracer;
import io.grpc.Context;
import io.grpc.Deadline;
import io.grpc.ForwardingClientCall.SimpleForwardingClientCall;
import io.grpc.ForwardingClientCallListener.SimpleForwardingClientCallListener;
import io.grpc.Metadata;
import io.grpc.MethodDescriptor;
import io.grpc.Status;
import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

/**
 * Sees every call of one client. It sets the deadlines, finds out whether a failed call had been
 * sent, and notices when the connection does not work any more.
 *
 * <p>jetcd has settings for none of these.
 */
final class CallMonitor implements ClientInterceptor {
    private final CompletableFuture<Status> broken = new CompletableFuture<>();

    /** Whether ETCD has ever answered. */
    private volatile boolean answered;

    private volatile long lastAnswer;

    /** Is completed with the reason when the client should be replaced. */
    CompletableFuture<Status> broken() {
        return broken;
    }

    boolean answered() {
        return answered;
    }

    private void onAnswer() {
        lastAnswer = System.nanoTime();
        answered = true;
    }

    private boolean answeredSince(long time) {
        return answered && lastAnswer - time >= 0;
    }

    @Override
    public <Q, P> ClientCall<Q, P> interceptCall(
            MethodDescriptor<Q, P> method, CallOptions options, Channel next) {
        SendDetector detector = new SendDetector();
        // The callbacks only pass on what they get, so they do not need threads of their own.
        CallOptions own = options.withStreamTracerFactory(detector).withExecutor(Runnable::run);
        long begin = System.nanoTime();
        if (!isWatch(method)) {
            Duration limit = timeout(method);
            own = own.withDeadlineAfter(limit.toNanos(), TimeUnit.NANOSECONDS);
            begin -= waited(limit);
        }
        long calledAt = begin;
        return new SimpleForwardingClientCall<>(next.newCall(method, own)) {
            @Override
            public void start(Listener<P> listener, Metadata headers) {
                super.start(new MonitoredListener<>(listener, detector, calledAt), headers);
            }
        };
    }

    private static boolean isWatch(MethodDescriptor<?, ?> method) {
        return method.getFullMethodName().equals(WatchGrpc.getWatchMethod().getFullMethodName());
    }

    private static Duration timeout(MethodDescriptor<?, ?> method) {
        boolean keepAlive =
                method.getFullMethodName()
                        .equals(LeaseGrpc.getLeaseKeepAliveMethod().getFullMethodName());
        return keepAlive ? EtcdLimits.KEEP_ALIVE_TIMEOUT : EtcdLimits.OPERATION_TIMEOUT;
    }

    /**
     * Returns how many nanoseconds of its time a call has spent before it was started. gRPC applies
     * the deadline of the context, which began with the caller, by itself.
     */
    private static long waited(Duration limit) {
        Deadline deadline = Context.current().getDeadline();
        return deadline == null
                ? 0
                : Math.max(0, limit.toNanos() - deadline.timeRemaining(TimeUnit.NANOSECONDS));
    }

    /** Detects whether a call has been handed to a connection: from then on it may be executed. */
    private static final class SendDetector extends ClientStreamTracer.Factory {
        private volatile boolean sent;

        @Override
        public ClientStreamTracer newClientStreamTracer(
                ClientStreamTracer.StreamInfo info, Metadata headers) {
            return new ClientStreamTracer() {
                @Override
                public void streamCreated(Attributes transportAttributes, Metadata headers) {
                    sent = true;
                }
            };
        }
    }

    private final class MonitoredListener<P> extends SimpleForwardingClientCallListener<P> {
        private final SendDetector detector;
        private final long calledAt;

        MonitoredListener(ClientCall.Listener<P> listener, SendDetector detector, long calledAt) {
            super(listener);
            this.detector = detector;
            this.calledAt = calledAt;
        }

        @Override
        public void onHeaders(Metadata headers) {
            onAnswer();
            super.onHeaders(headers);
        }

        @Override
        public void onMessage(P message) {
            onAnswer();
            super.onMessage(message);
        }

        @Override
        public void onClose(Status status, Metadata trailers) {
            if (Failures.isFromEtcd(status)) {
                onAnswer();
            }
            Status result = status;
            if (!status.isOk() && !detector.sent) {
                result = status.withCause(new NotSentException(status.getCause()));
            }
            // First, so that a caller who tries again does not get the same client.
            if (isBroken(status)) {
                broken.complete(status);
            }
            super.onClose(result, trailers);
        }

        private boolean isBroken(Status status) {
            return switch (status.getCode()) {
                // Either there is no connection, or this server cannot work at the moment.
                case UNAVAILABLE -> true;
                // If ETCD has answered other calls meanwhile, it is only slow.
                case DEADLINE_EXCEEDED -> !answeredSince(calledAt);
                // jetcd does not renew the token for every kind of call. A new client does.
                default -> Failures.isTokenRejected(status);
            };
        }
    }
}

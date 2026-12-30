// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.rpc;

import io.grpc.Context;
import io.grpc.Status;
import io.grpc.stub.StreamObserver;
import java.lang.System.Logger;
import java.lang.System.Logger.Level;
import java.util.function.Function;
import java.util.function.Supplier;

/** Executes requests of other nodes, and tells them for each failure whether it was executed. */
final class RequestHandler {
    private static final Logger LOGGER = System.getLogger(RequestHandler.class.getName());

    private final RequestGate gate;

    RequestHandler(RequestGate gate) {
        this.gate = gate;
    }

    /**
     * Executes a request, unless it is invalid or there are too many.
     *
     * @param conversion throws {@link IllegalArgumentException} if the request is invalid
     */
    <C, P> void handle(
            Supplier<C> conversion, Function<C, P> operation, StreamObserver<P> observer) {
        C command;
        try {
            command = conversion.get();
        } catch (IllegalArgumentException e) {
            RequestTracing.setError("INVALID_ARGUMENT");
            observer.onError(
                    NotExecuted.mark(Status.INVALID_ARGUMENT.withDescription(e.getMessage())));
            return;
        }
        if (!gate.tryEnter()) {
            RequestTracing.setError("NODE_NOT_READY");
            observer.onError(
                    NotExecuted.mark(
                            Status.UNAVAILABLE.withDescription("stopping or too many requests")));
            return;
        }
        try {
            execute(command, operation, observer);
        } finally {
            gate.leave();
        }
    }

    private static <C, P> void execute(
            C command, Function<C, P> operation, StreamObserver<P> observer) {
        P reply = null;
        try {
            reply = operation.apply(command);
        } catch (Throwable e) {
            // Also errors: otherwise the thread would print them, and the caller would wait.
            RequestTracing.setError("INTERNAL_ERROR");
            LOGGER.log(Level.ERROR, "A request of another node has failed", withoutMessage(e));
        }
        if (Context.current().isCancelled()) {
            // The caller has given up or the server was stopped by force: nobody gets the reply.
            return;
        }
        if (reply == null) {
            observer.onError(Status.INTERNAL.asRuntimeException());
            return;
        }
        observer.onNext(reply);
        observer.onCompleted();
    }

    /** The message of an unexpected exception could contain the payload or the sink_config. */
    private static Throwable withoutMessage(Throwable failure) {
        Throwable copy = new IllegalStateException(failure.getClass().getName());
        copy.setStackTrace(failure.getStackTrace());
        return copy;
    }
}

// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.rpc;

import com.delaymesh.rpc.proto.CancelReply;
import com.delaymesh.rpc.proto.CancelRequest;
import com.delaymesh.rpc.proto.CreateReply;
import com.delaymesh.rpc.proto.CreateRequest;
import com.delaymesh.rpc.proto.LeaderServiceGrpc;
import com.delaymesh.spi.MessageRef;
import com.delaymesh.spi.storage.CreateCommand;
import io.grpc.Context;
import io.grpc.Status;
import io.grpc.stub.StreamObserver;
import java.lang.System.Logger;
import java.lang.System.Logger.Level;
import java.util.function.Function;
import java.util.function.Supplier;

/** Executes the requests of other nodes. */
final class LeaderService extends LeaderServiceGrpc.LeaderServiceImplBase {
    private static final Logger LOGGER = System.getLogger(LeaderService.class.getName());

    private final LeaderOperations operations;
    private final RequestGate gate;

    LeaderService(LeaderOperations operations, RequestGate gate) {
        this.operations = operations;
        this.gate = gate;
    }

    @Override
    public void create(CreateRequest request, StreamObserver<CreateReply> observer) {
        Supplier<CreateCommand> conversion =
                () -> {
                    CreateCommand command = RequestConverter.toCommand(request);
                    RequestTracing.setMessage(command.ref());
                    return command;
                };
        RequestTracing.inSpan(
                "LeaderService/Create", () -> handle(conversion, this::create, observer));
    }

    private CreateReply create(CreateCommand command) {
        try {
            return ReplyConverter.toCreateReply(operations.create(command));
        } catch (LeaderRejectedException e) {
            RequestTracing.setError(e.reason().name());
            return ReplyConverter.toCreateReply(e);
        }
    }

    @Override
    public void cancel(CancelRequest request, StreamObserver<CancelReply> observer) {
        Supplier<MessageRef> conversion =
                () -> {
                    MessageRef ref = RequestConverter.toRef(request);
                    RequestTracing.setMessage(ref);
                    return ref;
                };
        RequestTracing.inSpan(
                "LeaderService/Cancel", () -> handle(conversion, this::cancel, observer));
    }

    private CancelReply cancel(MessageRef ref) {
        try {
            return ReplyConverter.toCancelReply(operations.cancel(ref));
        } catch (LeaderRejectedException e) {
            RequestTracing.setError(e.reason().name());
            return ReplyConverter.toCancelReply(e);
        }
    }

    private <C, P> void handle(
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
            LOGGER.log(Level.ERROR, "An operation of the leader has failed", withoutMessage(e));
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

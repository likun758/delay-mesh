// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.rpc;

import com.delaymesh.rpc.proto.CancelReply;
import com.delaymesh.rpc.proto.CancelRequest;
import com.delaymesh.rpc.proto.CreateReply;
import com.delaymesh.rpc.proto.CreateRequest;
import com.delaymesh.rpc.proto.LeaderServiceGrpc;
import com.delaymesh.rpc.proto.RedeliverReply;
import com.delaymesh.rpc.proto.RedeliverRequest;
import com.delaymesh.spi.MessageRef;
import com.delaymesh.spi.storage.CreateCommand;
import io.grpc.stub.StreamObserver;
import java.util.function.Supplier;

/** Executes the requests of other nodes. */
final class LeaderService extends LeaderServiceGrpc.LeaderServiceImplBase {
    private final LeaderOperations operations;
    private final RequestHandler handler;

    LeaderService(LeaderOperations operations, RequestHandler handler) {
        this.operations = operations;
        this.handler = handler;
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
                "LeaderService/Create", () -> handler.handle(conversion, this::create, observer));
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
                "LeaderService/Cancel", () -> handler.handle(conversion, this::cancel, observer));
    }

    private CancelReply cancel(MessageRef ref) {
        try {
            return ReplyConverter.toCancelReply(operations.cancel(ref));
        } catch (LeaderRejectedException e) {
            RequestTracing.setError(e.reason().name());
            return ReplyConverter.toCancelReply(e);
        }
    }

    @Override
    public void redeliver(RedeliverRequest request, StreamObserver<RedeliverReply> observer) {
        Supplier<MessageRef> conversion =
                () -> {
                    MessageRef ref = RequestConverter.toRef(request);
                    RequestTracing.setMessage(ref);
                    return ref;
                };
        RequestTracing.inSpan(
                "LeaderService/Redeliver",
                () -> handler.handle(conversion, this::redeliver, observer));
    }

    private RedeliverReply redeliver(MessageRef ref) {
        try {
            return ReplyConverter.toRedeliverReply(operations.redeliver(ref));
        } catch (LeaderRejectedException e) {
            RequestTracing.setError(e.reason().name());
            return ReplyConverter.toRedeliverReply(e);
        }
    }
}

// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.rpc;

import com.delaymesh.common.NodeEndpoint;
import com.delaymesh.rpc.proto.LeaderServiceGrpc;
import com.delaymesh.spi.MessageRef;
import com.delaymesh.spi.storage.CancelResult;
import com.delaymesh.spi.storage.CreateCommand;
import com.delaymesh.spi.storage.CreateResult;
import com.google.protobuf.MessageLite;
import io.grpc.CallOptions;
import io.grpc.ClientCall;
import io.grpc.ManagedChannel;
import io.grpc.MethodDescriptor;
import io.grpc.Status;
import io.grpc.stub.ClientCalls;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Function;
import java.util.function.Supplier;

/** Calls the Leader on another node, and finds out whether a failed call may have been executed. */
final class RemoteLeader implements LeaderOperations {
    /** Longer than the timeout of a Redis command, so that the Leader can report what happened. */
    private static final long DEADLINE_SECONDS = 3;

    /**
     * gRPC ends each call soon after its deadline, except for one that is cancelled between its
     * start and its request, as when the channel is closed by force. Its caller would wait forever.
     */
    private static final long LIMIT_SECONDS = DEADLINE_SECONDS + 1;

    private final NodeEndpoint endpoint;
    private final ManagedChannel channel;
    private final RequestGate calls;

    /**
     * @param calls is entered by every call, and closed together with the clients
     */
    RemoteLeader(NodeEndpoint endpoint, ManagedChannel channel, RequestGate calls) {
        this.endpoint = endpoint;
        this.channel = channel;
        this.calls = calls;
    }

    NodeEndpoint endpoint() {
        return endpoint;
    }

    ManagedChannel channel() {
        return channel;
    }

    @Override
    public CreateResult create(CreateCommand command) {
        return call(
                LeaderServiceGrpc.getCreateMethod(),
                () -> RequestConverter.toProto(command),
                ReplyConverter::toResult);
    }

    @Override
    public CancelResult cancel(MessageRef ref) {
        return call(
                LeaderServiceGrpc.getCancelMethod(),
                () -> RequestConverter.toProto(ref),
                ReplyConverter::toResult);
    }

    private <Q extends MessageLite, P, R> R call(
            MethodDescriptor<Q, P> method, Supplier<Q> request, Function<P, R> conversion) {
        SendDetector detector = new SendDetector();
        P reply;
        try {
            reply = send(method, request.get(), detector);
        } catch (LeaderCallException e) {
            throw e;
        } catch (RuntimeException e) {
            throw new LeaderCallException(detector.sent() && !NotExecuted.isMarked(e), e);
        }
        try {
            return conversion.apply(reply);
        } catch (IllegalArgumentException e) {
            // Probably from a newer version. It has answered, but it is not known what.
            throw new LeaderCallException(true, e);
        }
    }

    private <Q extends MessageLite, P> P send(
            MethodDescriptor<Q, P> method, Q request, SendDetector detector) {
        // The server would reject it as well, but without telling that it was not executed.
        if (request.getSerializedSize() > RpcLimits.MAX_MESSAGE_BYTES) {
            throw new IllegalArgumentException("the request is too large");
        }
        CallOptions options =
                CallOptions.DEFAULT
                        .withDeadlineAfter(DEADLINE_SECONDS, TimeUnit.SECONDS)
                        .withStreamTracerFactory(detector);
        if (!calls.tryEnter()) {
            throw new IllegalStateException("the clients are closed");
        }
        try {
            if (channel.isShutdown()) {
                throw new IllegalStateException("the node has another address now");
            }
            return await(channel.newCall(method, options), request);
        } finally {
            calls.leave();
        }
    }

    /** Like {@link ClientCalls#blockingUnaryCall}, but never waits longer than the limit. */
    private static <Q, P> P await(ClientCall<Q, P> call, Q request) {
        long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(LIMIT_SECONDS);
        Future<P> reply = ClientCalls.futureUnaryCall(call, request);
        boolean interrupted = false;
        try {
            while (true) {
                try {
                    return reply.get(end - System.nanoTime(), TimeUnit.NANOSECONDS);
                } catch (InterruptedException e) {
                    interrupted = true;
                    // This ends the call. Only then it is certain whether it has been sent.
                    call.cancel("the caller was interrupted", e);
                }
            }
        } catch (ExecutionException e) {
            throw Status.fromThrowable(e).asRuntimeException(Status.trailersFromThrowable(e));
        } catch (TimeoutException e) {
            call.cancel("the call has not ended", e);
            // It could still be sent.
            throw new LeaderCallException(true, e);
        } finally {
            if (interrupted) {
                Thread.currentThread().interrupt();
            }
        }
    }
}

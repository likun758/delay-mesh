// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.rpc;

import com.delaymesh.rpc.proto.CancelReply;
import com.delaymesh.rpc.proto.Cancelled;
import com.delaymesh.rpc.proto.CreateReply;
import com.delaymesh.rpc.proto.Created;
import com.delaymesh.rpc.proto.RedeliverReply;
import com.delaymesh.rpc.proto.Redelivered;
import com.delaymesh.spi.storage.CancelResult;
import com.delaymesh.spi.storage.CreateResult;
import com.delaymesh.spi.storage.RedeliverResult;

/**
 * Converts replies. Converting a received one throws {@link LeaderRejectedException} if it is a
 * rejection, and {@link IllegalArgumentException} if it is not understood.
 */
final class ReplyConverter {
    private ReplyConverter() {}

    static CreateReply toCreateReply(CreateResult result) {
        Created.Builder created =
                Created.newBuilder()
                        .setType(
                                switch (result.type()) {
                                    case CREATED -> Created.Type.CREATED;
                                    case DUPLICATE -> Created.Type.DUPLICATE;
                                    case ID_CONFLICT -> Created.Type.ID_CONFLICT;
                                });
        if (result.state() != null) {
            created.setState(StateConverter.toProto(result.state()));
        }
        return CreateReply.newBuilder().setCreated(created).build();
    }

    static CreateReply toCreateReply(LeaderRejectedException rejection) {
        return CreateReply.newBuilder().setRejection(RejectionConverter.toProto(rejection)).build();
    }

    static CreateResult toResult(CreateReply reply) {
        return switch (reply.getOutcomeCase()) {
            case CREATED -> toResult(reply.getCreated());
            case REJECTION -> throw RejectionConverter.toException(reply.getRejection());
            case OUTCOME_NOT_SET -> throw new IllegalArgumentException("unknown outcome");
        };
    }

    private static CreateResult toResult(Created created) {
        CreateResult.Type type =
                switch (created.getType()) {
                    case CREATED -> CreateResult.Type.CREATED;
                    case DUPLICATE -> CreateResult.Type.DUPLICATE;
                    case ID_CONFLICT -> CreateResult.Type.ID_CONFLICT;
                    case TYPE_UNSPECIFIED, UNRECOGNIZED -> throw unknownType();
                };
        return new CreateResult(
                type, created.hasState() ? StateConverter.toState(created.getState()) : null);
    }

    static CancelReply toCancelReply(CancelResult result) {
        Cancelled.Builder cancelled =
                Cancelled.newBuilder()
                        .setType(
                                switch (result.type()) {
                                    case CANCELLED -> Cancelled.Type.CANCELLED;
                                    case STATE_CONFLICT -> Cancelled.Type.STATE_CONFLICT;
                                    case NOT_FOUND -> Cancelled.Type.NOT_FOUND;
                                });
        if (result.state() != null) {
            cancelled.setState(StateConverter.toProto(result.state()));
        }
        return CancelReply.newBuilder().setCancelled(cancelled).build();
    }

    static CancelReply toCancelReply(LeaderRejectedException rejection) {
        return CancelReply.newBuilder().setRejection(RejectionConverter.toProto(rejection)).build();
    }

    static CancelResult toResult(CancelReply reply) {
        return switch (reply.getOutcomeCase()) {
            case CANCELLED -> toResult(reply.getCancelled());
            case REJECTION -> throw RejectionConverter.toException(reply.getRejection());
            case OUTCOME_NOT_SET -> throw new IllegalArgumentException("unknown outcome");
        };
    }

    private static CancelResult toResult(Cancelled cancelled) {
        CancelResult.Type type =
                switch (cancelled.getType()) {
                    case CANCELLED -> CancelResult.Type.CANCELLED;
                    case STATE_CONFLICT -> CancelResult.Type.STATE_CONFLICT;
                    case NOT_FOUND -> CancelResult.Type.NOT_FOUND;
                    case TYPE_UNSPECIFIED, UNRECOGNIZED -> throw unknownType();
                };
        return new CancelResult(
                type, cancelled.hasState() ? StateConverter.toState(cancelled.getState()) : null);
    }

    static RedeliverReply toRedeliverReply(RedeliverResult result) {
        Redelivered.Builder redelivered =
                Redelivered.newBuilder()
                        .setType(
                                switch (result.type()) {
                                    case REDELIVERED -> Redelivered.Type.REDELIVERED;
                                    case STATE_CONFLICT -> Redelivered.Type.STATE_CONFLICT;
                                    case NOT_FOUND -> Redelivered.Type.NOT_FOUND;
                                });
        if (result.state() != null) {
            redelivered.setState(StateConverter.toProto(result.state()));
        }
        return RedeliverReply.newBuilder().setRedelivered(redelivered).build();
    }

    static RedeliverReply toRedeliverReply(LeaderRejectedException rejection) {
        return RedeliverReply.newBuilder()
                .setRejection(RejectionConverter.toProto(rejection))
                .build();
    }

    static RedeliverResult toResult(RedeliverReply reply) {
        return switch (reply.getOutcomeCase()) {
            case REDELIVERED -> toResult(reply.getRedelivered());
            case REJECTION -> throw RejectionConverter.toException(reply.getRejection());
            case OUTCOME_NOT_SET -> throw new IllegalArgumentException("unknown outcome");
        };
    }

    private static RedeliverResult toResult(Redelivered redelivered) {
        RedeliverResult.Type type =
                switch (redelivered.getType()) {
                    case REDELIVERED -> RedeliverResult.Type.REDELIVERED;
                    case STATE_CONFLICT -> RedeliverResult.Type.STATE_CONFLICT;
                    case NOT_FOUND -> RedeliverResult.Type.NOT_FOUND;
                    case TYPE_UNSPECIFIED, UNRECOGNIZED -> throw unknownType();
                };
        return new RedeliverResult(
                type,
                redelivered.hasState() ? StateConverter.toState(redelivered.getState()) : null);
    }

    private static IllegalArgumentException unknownType() {
        return new IllegalArgumentException("unknown type of result");
    }
}

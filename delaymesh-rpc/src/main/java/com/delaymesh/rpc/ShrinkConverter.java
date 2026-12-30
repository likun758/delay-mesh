// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.rpc;

import static com.delaymesh.rpc.RequiredFields.required;

import com.delaymesh.common.NodeCountMismatchException;
import com.delaymesh.common.NodeEndpoint;
import com.delaymesh.common.NotControllerException;
import com.delaymesh.rpc.proto.Node;
import com.delaymesh.rpc.proto.NodeCountMismatch;
import com.delaymesh.rpc.proto.NotController;
import com.delaymesh.rpc.proto.ShrinkFailure;
import com.delaymesh.rpc.proto.ShrinkReply;
import com.delaymesh.rpc.proto.Shrunk;
import java.util.List;

/** Converts what the Controller answers. */
final class ShrinkConverter {
    private ShrinkConverter() {}

    static ShrinkReply toReply(List<String> twIds) {
        return ShrinkReply.newBuilder().setShrunk(Shrunk.newBuilder().addAllTwIds(twIds)).build();
    }

    static ShrinkReply toReply(NotControllerException rejection) {
        NotController.Builder notController = NotController.newBuilder();
        rejection
                .controller()
                .ifPresent(controller ->
                        notController.setController(
                                Node.newBuilder()
                                        .setNodeId(controller.nodeId())
                                        .setHost(controller.host())
                                        .setGrpcPort(controller.grpcPort())));
        return ShrinkReply.newBuilder().setNotController(notController).build();
    }

    static ShrinkReply toReply(NodeCountMismatchException rejection) {
        return ShrinkReply.newBuilder()
                .setNodeCountMismatch(NodeCountMismatch.newBuilder().setActual(rejection.actual()))
                .build();
    }

    /** It is not known whether it was executed. */
    static ShrinkReply failure() {
        return ShrinkReply.newBuilder().setFailure(ShrinkFailure.getDefaultInstance()).build();
    }

    /**
     * Returns the chosen time wheels.
     *
     * @throws IllegalArgumentException if the reply is not understood
     * @throws IllegalStateException if it is not known whether it was executed
     */
    static List<String> toTwIds(ShrinkReply reply)
            throws NotControllerException, NodeCountMismatchException {
        return switch (reply.getOutcomeCase()) {
            case SHRUNK -> List.copyOf(reply.getShrunk().getTwIdsList());
            case NOT_CONTROLLER -> throw toException(reply.getNotController());
            case NODE_COUNT_MISMATCH ->
                    throw new NodeCountMismatchException(reply.getNodeCountMismatch().getActual());
            case FAILURE -> throw new IllegalStateException("the Controller has failed");
            case OUTCOME_NOT_SET -> throw new IllegalArgumentException("unknown outcome");
        };
    }

    private static NotControllerException toException(NotController rejection) {
        if (!rejection.hasController()) {
            return new NotControllerException(null);
        }
        Node controller = rejection.getController();
        return new NotControllerException(
                new NodeEndpoint(
                        required("node_id", controller.getNodeId()),
                        required("host", controller.getHost()),
                        required("grpc_port", controller.getGrpcPort())));
    }
}

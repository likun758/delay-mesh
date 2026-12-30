// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.rpc;

import com.delaymesh.common.ClusterAdmin;
import com.delaymesh.common.NodeCountMismatchException;
import com.delaymesh.common.NotControllerException;
import com.delaymesh.rpc.proto.ControllerServiceGrpc;
import com.delaymesh.rpc.proto.ShrinkReply;
import com.delaymesh.rpc.proto.ShrinkRequest;
import io.grpc.stub.StreamObserver;

/** Executes the requests of other nodes to the Controller. */
final class ControllerService extends ControllerServiceGrpc.ControllerServiceImplBase {
    private final ClusterAdmin admin;
    private final RequestHandler handler;

    ControllerService(ClusterAdmin admin, RequestHandler handler) {
        this.admin = admin;
        this.handler = handler;
    }

    @Override
    public void shrink(ShrinkRequest request, StreamObserver<ShrinkReply> observer) {
        RequestTracing.inSpan(
                "ControllerService/Shrink",
                () -> handler.handle(request::getNodeCount, this::shrink, observer));
    }

    private ShrinkReply shrink(int nodeCount) {
        try {
            return ShrinkConverter.toReply(admin.shrink(nodeCount));
        } catch (NotControllerException e) {
            RequestTracing.setError("NOT_CONTROLLER");
            return ShrinkConverter.toReply(e);
        } catch (NodeCountMismatchException e) {
            RequestTracing.setError("NODE_COUNT_MISMATCH");
            return ShrinkConverter.toReply(e);
        } catch (IllegalStateException e) {
            // Expected, for example when ETCD does not answer.
            RequestTracing.setError("LEADER_UNAVAILABLE");
            return ShrinkConverter.failure();
        }
    }
}

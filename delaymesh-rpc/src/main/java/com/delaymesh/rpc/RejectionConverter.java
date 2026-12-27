// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.rpc;

import static com.delaymesh.rpc.RequiredFields.required;

import com.delaymesh.common.HashRing;
import com.delaymesh.common.Leadership;
import com.delaymesh.common.NodeEndpoint;
import com.delaymesh.common.TimeWheelLifecycle;
import com.delaymesh.rpc.proto.Rejection;
import java.util.Arrays;
import java.util.Locale;

/** Converts rejections, with the Leader and the hash ring that the rejecting node knows. */
final class RejectionConverter {
    private RejectionConverter() {}

    static Rejection toProto(LeaderRejectedException rejection) {
        Rejection.Builder proto =
                Rejection.newBuilder()
                        .setReason(
                                switch (rejection.reason()) {
                                    case NOT_LEADER -> Rejection.Reason.NOT_LEADER;
                                    case RETIRING -> Rejection.Reason.RETIRING;
                                    case DELETING -> Rejection.Reason.DELETING;
                                    case CLOSED -> Rejection.Reason.CLOSED;
                                    case CAPACITY_EXCEEDED -> Rejection.Reason.CAPACITY_EXCEEDED;
                                    case STORAGE_UNAVAILABLE ->
                                            Rejection.Reason.STORAGE_UNAVAILABLE;
                                    case STORAGE_TIMEOUT -> Rejection.Reason.STORAGE_TIMEOUT;
                                });
        rejection.leadership().ifPresent(leadership -> proto.setLeadership(toProto(leadership)));
        rejection.ring().ifPresent(ring -> proto.setRing(toProto(ring)));
        return proto.build();
    }

    static LeaderRejectedException toException(Rejection rejection) {
        LeaderRejectedException.Reason reason =
                switch (rejection.getReason()) {
                    case NOT_LEADER -> LeaderRejectedException.Reason.NOT_LEADER;
                    case RETIRING -> LeaderRejectedException.Reason.RETIRING;
                    case DELETING -> LeaderRejectedException.Reason.DELETING;
                    case CLOSED -> LeaderRejectedException.Reason.CLOSED;
                    case CAPACITY_EXCEEDED -> LeaderRejectedException.Reason.CAPACITY_EXCEEDED;
                    case STORAGE_UNAVAILABLE -> LeaderRejectedException.Reason.STORAGE_UNAVAILABLE;
                    case STORAGE_TIMEOUT -> LeaderRejectedException.Reason.STORAGE_TIMEOUT;
                    case REASON_UNSPECIFIED, UNRECOGNIZED ->
                            throw new IllegalArgumentException("unknown reason of a rejection");
                };
        return new LeaderRejectedException(
                reason,
                rejection.hasLeadership() ? toLeadership(rejection.getLeadership()) : null,
                rejection.hasRing() ? toRing(rejection.getRing()) : null);
    }

    private static com.delaymesh.rpc.proto.Leadership toProto(Leadership leadership) {
        return com.delaymesh.rpc.proto.Leadership.newBuilder()
                .setTwId(leadership.twId())
                .setNodeId(leadership.leader().nodeId())
                .setHost(leadership.leader().host())
                .setGrpcPort(leadership.leader().grpcPort())
                .setEpoch(leadership.epoch())
                .setLifecycle(toProto(leadership.lifecycle()))
                .build();
    }

    private static Leadership toLeadership(com.delaymesh.rpc.proto.Leadership proto) {
        return new Leadership(
                required("tw_id", proto.getTwId()),
                new NodeEndpoint(
                        required("node_id", proto.getNodeId()),
                        required("host", proto.getHost()),
                        required("grpc_port", proto.getGrpcPort())),
                required("epoch", proto.getEpoch()),
                toLifecycle(required("lifecycle", proto.getLifecycle())));
    }

    private static String toProto(TimeWheelLifecycle lifecycle) {
        return lifecycle.name().toLowerCase(Locale.ROOT);
    }

    private static TimeWheelLifecycle toLifecycle(String value) {
        return Arrays.stream(TimeWheelLifecycle.values())
                .filter(lifecycle -> toProto(lifecycle).equals(value))
                .findFirst()
                .orElseThrow(() -> new IllegalArgumentException("unknown lifecycle"));
    }

    private static com.delaymesh.rpc.proto.HashRing toProto(HashRing ring) {
        return com.delaymesh.rpc.proto.HashRing.newBuilder()
                .setVersion(ring.version())
                .addAllTwIds(ring.twIds())
                .build();
    }

    private static HashRing toRing(com.delaymesh.rpc.proto.HashRing proto) {
        return new HashRing(proto.getVersion(), proto.getTwIdsList());
    }
}

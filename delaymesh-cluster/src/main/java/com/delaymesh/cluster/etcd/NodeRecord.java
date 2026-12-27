// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster.etcd;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;

/**
 * The registration of a node.
 *
 * @param instanceId identifies the process, chosen at random when it starts
 * @param host where other nodes reach it
 * @param grpcPort the port for calls from other nodes
 * @param startedAt when the process started, in Unix milliseconds
 * @param status the current status
 */
public record NodeRecord(
        String instanceId, String host, int grpcPort, long startedAt, NodeStatus status) {
    public NodeRecord {
        Objects.requireNonNull(instanceId, "instanceId");
        Objects.requireNonNull(host, "host");
        Objects.requireNonNull(status, "status");
    }

    public String toJson() {
        Map<String, Object> fields = new LinkedHashMap<>();
        fields.put("instance_id", instanceId);
        fields.put("host", host);
        fields.put("grpc_port", grpcPort);
        fields.put("started_at", startedAt);
        fields.put("status", Json.name(status));
        return Json.write(fields);
    }

    /**
     * @throws IllegalArgumentException if the content is not valid
     */
    public static NodeRecord parse(String json) {
        JsonFields fields = JsonFields.parse(json);
        return new NodeRecord(
                fields.string("instance_id"),
                fields.string("host"),
                fields.intNumber("grpc_port"),
                fields.longNumber("started_at"),
                fields.constant("status", NodeStatus.class));
    }
}

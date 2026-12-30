// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.server;

import com.delaymesh.api.ApiAccess;
import com.delaymesh.cluster.ClusterConfig;
import com.delaymesh.cluster.etcd.EtcdConfig;
import com.delaymesh.delivery.DeliveryConfig;
import com.delaymesh.timewheel.TimeWheelConfig;
import java.util.Map;

/**
 * The settings of a node.
 *
 * @param httpPort the port for clients
 * @param managementPort the port for administrators and health checks
 * @param cluster how this node takes part in the cluster
 * @param etcd how to reach ETCD
 * @param redis the settings of the Redis plugin
 * @param timeWheels the limits of the time wheels
 * @param delivery the limits of the delivery
 * @param telemetry which metrics and traces there are
 * @param logLevel the level of the loggers of DelayMesh, null if it is not set
 * @param access who may use the APIs
 */
record ServerSettings(
        int httpPort,
        int managementPort,
        ClusterConfig cluster,
        EtcdConfig etcd,
        Map<String, String> redis,
        TimeWheelConfig timeWheels,
        DeliveryConfig delivery,
        TelemetrySettings telemetry,
        String logLevel,
        ApiAccess access) {

    static final String API_TOKENS = "DELAYMESH_API_TOKENS";
    static final String ADMIN_TOKENS = "DELAYMESH_ADMIN_TOKENS";

    /**
     * Reads the settings.
     *
     * @throws IllegalArgumentException if settings are missing or invalid. It names all of them,
     *     but does not contain their values
     */
    static ServerSettings read(SettingsSource source) {
        return new ServerSettingsReader(source).read();
    }

    /** Leaves out everything that may contain a password. */
    @Override
    public String toString() {
        return "ServerSettings[cluster=" + cluster + "]";
    }
}

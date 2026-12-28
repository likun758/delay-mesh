// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster.etcd;

import java.util.List;
import java.util.UUID;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;

/** An ETCD server with one member. */
public final class EtcdContainer extends GenericContainer<EtcdContainer> {
    static final String OLDEST = "v3.4.45";
    public static final String LATEST = "v3.7.5";

    private static final int PORT = 2_379;

    public EtcdContainer(String version) {
        super("quay.io/coreos/etcd:" + version);
        withExposedPorts(PORT);
        withCommand(
                "etcd",
                "--listen-client-urls=http://0.0.0.0:" + PORT,
                "--advertise-client-urls=http://127.0.0.1:" + PORT);
        waitingFor(Wait.forLogMessage("(?s).*ready to serve client requests.*", 1));
    }

    public int port() {
        return getMappedPort(PORT);
    }

    /** Opens a store of a cluster that no other test uses. */
    EtcdStore open() {
        return open(newClusterName(), port());
    }

    public static String newClusterName() {
        return "test-" + UUID.randomUUID().toString().substring(0, 8);
    }

    public static EtcdStore open(String cluster, Integer... ports) {
        List<String> endpoints =
                List.of(ports).stream().map(port -> "http://127.0.0.1:" + port).toList();
        return EtcdStore.create(new EtcdConfig(endpoints, null, null), cluster);
    }
}

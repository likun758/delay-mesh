// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster.etcd;

import io.etcd.jetcd.Client;
import io.etcd.jetcd.ClientBuilder;
import io.grpc.Status;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;

/**
 * One client of jetcd, with a single connection. It is replaced as a whole when the connection
 * breaks: gRPC would wait up to 2 minutes before it tries again.
 */
final class EtcdConnection implements AutoCloseable {
    private final CallMonitor monitor = new CallMonitor();
    private final Client client;

    /**
     * @param endpoints the addresses in the order in which they are tried
     * @param executor starts the calls
     */
    EtcdConnection(EtcdConfig config, List<String> endpoints, ExecutorService executor) {
        ClientBuilder builder =
                Client.builder()
                        .endpoints(endpoints.toArray(String[]::new))
                        // One server for everything, so that a read can tell whether the
                        // connection of a watch works.
                        .loadBalancerPolicy("pick_first")
                        .connectTimeout(EtcdLimits.CONNECT_TIMEOUT)
                        // Fail at once without a connection. The callers decide about retries.
                        .waitForReady(false)
                        .retryMaxAttempts(0)
                        .executorService(executor)
                        .interceptor(monitor);
        if (config.username() != null) {
            builder.user(Bytes.of(config.username())).password(Bytes.of(config.password()));
        }
        client = builder.build();
    }

    Client client() {
        return client;
    }

    /** Is completed with the reason when this connection should not be used any more. */
    CompletableFuture<Status> broken() {
        return monitor.broken();
    }

    /** Returns whether ETCD has ever answered on this connection. */
    boolean answered() {
        return monitor.answered();
    }

    /** Aborts all calls. Does not block. */
    @Override
    public void close() {
        client.close();
    }
}

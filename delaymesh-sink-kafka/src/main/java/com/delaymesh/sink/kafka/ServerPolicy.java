// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.sink.kafka;

import com.delaymesh.spi.TargetNotAllowedException;
import java.net.InetAddress;
import java.util.Set;

/** Decides which servers messages may be sent to. Immutable. */
final class ServerPolicy {
    /** Null if every server is allowed that is not refused anyway. */
    private final Set<String> allowed;

    ServerPolicy(BootstrapServers allowed) {
        this.allowed = allowed == null ? null : Set.copyOf(allowed.texts());
    }

    /** Checks what is known without a lookup. */
    void check(BootstrapServers servers) throws TargetNotAllowedException {
        for (BootstrapServers.Server server : servers.servers()) {
            if (allowed != null && !allowed.contains(server.text())) {
                throw notAllowed();
            }
            if (server.host().address() != null) {
                check(server.host().address());
            }
        }
    }

    /**
     * Checks an address of a server that has passed the other check. If there is a list, the server
     * is in it, which also allows a loopback address.
     */
    void check(InetAddress address) throws TargetNotAllowedException {
        if (Addresses.isNeverAllowed(address)
                || (allowed == null && Addresses.isLoopback(address))) {
            throw notAllowed();
        }
    }

    private static TargetNotAllowedException notAllowed() {
        return new TargetNotAllowedException(
                "a server in sink_config.bootstrap_servers is not allowed");
    }
}

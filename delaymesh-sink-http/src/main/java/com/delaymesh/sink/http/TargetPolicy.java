// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.sink.http;

import com.delaymesh.spi.TargetNotAllowedException;
import java.net.InetAddress;
import java.util.List;

/** Decides which targets messages may be sent to. Immutable. */
final class TargetPolicy {
    /** Null if every target is allowed that is not refused anyway. */
    private final AllowedHosts allowed;

    private final boolean allowLoopback;

    TargetPolicy(AllowedHosts allowed, boolean allowLoopback) {
        this.allowed = allowed;
        this.allowLoopback = allowLoopback;
    }

    /**
     * Checks what is known without a lookup. A name that is not in the list may still belong to an
     * allowed network, which only {@link #check(Host, List)} can tell.
     */
    void check(Host host) throws TargetNotAllowedException {
        if (host.address() != null) {
            check(host, List.of(host.address()));
        } else if (allowed != null
                && !allowed.hasNetworks()
                && !allowed.containsName(host.name())) {
            throw notAllowed();
        }
    }

    /** Checks all addresses of a host. A single one that is not allowed is enough to refuse it. */
    void check(Host host, List<InetAddress> addresses) throws TargetNotAllowedException {
        boolean anyAddress = allowed == null || allowed.containsName(host.name());
        for (InetAddress address : addresses) {
            if (Addresses.isNeverAllowed(address)
                    || (!allowLoopback && Addresses.isLoopback(address))
                    || (!anyAddress && !allowed.containsAddress(address))) {
                throw notAllowed();
            }
        }
    }

    private static TargetNotAllowedException notAllowed() {
        return new TargetNotAllowedException("the target of sink_config.url is not allowed");
    }
}

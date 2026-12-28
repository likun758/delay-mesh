// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.router;

import com.delaymesh.common.ClusterView;
import com.delaymesh.common.HashRing;
import com.delaymesh.common.Router;
import com.delaymesh.spi.MessageRef;
import java.util.List;
import java.util.Optional;
import java.util.Set;

/** Uses the current hash ring for new messages, and only for them. */
final class HashRingRouter implements Router {
    private final ClusterView cluster;

    /** Belongs to the most recent hash ring. Threads that calculate it twice get the same. */
    private volatile VirtualNodes latest = new VirtualNodes(new HashRing(0, List.of()));

    HashRingRouter(ClusterView cluster) {
        this.cluster = cluster;
    }

    @Override
    public Optional<String> select(long snowflake, Set<String> excluded) {
        HashRing ring = cluster.ring();
        VirtualNodes nodes = latest;
        if (!nodes.ring().equals(ring)) {
            nodes = new VirtualNodes(ring);
            latest = nodes;
        }
        return nodes.select(snowflake, excluded);
    }

    @Override
    public MessageRef resolve(String messageId) {
        return MessageRef.parse(messageId);
    }
}

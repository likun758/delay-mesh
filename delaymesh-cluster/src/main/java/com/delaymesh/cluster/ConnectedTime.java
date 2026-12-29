// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster;

/**
 * Measures the time during which this node was connected to ETCD, and notices when the connection
 * or the registration of this node was interrupted. Not thread-safe.
 */
final class ConnectedTime {
    /** The first connection and the first registration are no interruptions. */
    private static final long FIRST_CONNECTION = 1;

    private static final long NOT_REGISTERED = 0;

    private final LocalIdentity identity;
    private long connections = FIRST_CONNECTION;

    /** The creation revision of the latest registration. */
    private long registration = NOT_REGISTERED;

    private boolean connected;
    private long observedAt;
    private long total;

    ConnectedTime(LocalIdentity identity) {
        this.identity = identity;
    }

    /**
     * Has to be called after every change of the connection. If several changes were combined, the
     * time since the last call does not count: too long a pause does no harm.
     *
     * @param connectionsNow has to be read after the state, see {@link
     *     com.delaymesh.cluster.etcd.EtcdMirror#connections}
     * @return whether there was an interruption that is over
     */
    boolean observe(ClusterState state, boolean connectedNow, long connectionsNow, long nanoTime) {
        boolean connectedAgain = connectionsNow > connections;
        if (connected && !connectedAgain) {
            total += nanoTime - observedAt;
        }
        connected = connectedNow;
        connections = Math.max(connections, connectionsNow);
        observedAt = nanoTime;
        return registeredAgain(state) || connectedAgain;
    }

    private boolean registeredAgain(ClusterState state) {
        if (!identity.isRegisteredIn(state)) {
            return false;
        }
        long before = registration;
        registration = state.nodes().get(identity.nodeId()).createRevision();
        return before != NOT_REGISTERED && before != registration;
    }

    /** Returns the time in nanoseconds until the last observation. Only differences matter. */
    long nanos() {
        return total;
    }
}

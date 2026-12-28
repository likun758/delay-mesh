// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster.etcd;

import java.util.Optional;
import java.util.regex.Pattern;

/** The keys below the prefix of the cluster. */
public final class EtcdKeys {
    /** The node ID of the elected Controller. */
    public static final String CONTROLLER = "controller";

    /** The time wheels that receive new messages, a {@link RingRecord}. */
    public static final String RING = "ring";

    /** The ID of the next time wheel. */
    public static final String NEXT_TW_ID = "config/next_tw_id";

    static final String NODES = "nodes/";
    static final String WORKERS = "workers/";
    static final String TIME_WHEELS = "timewheels/";

    /** The smallest worker ID is 0. */
    public static final int MAX_WORKER_ID = 1_023;

    /** Without a slash, which would lead to another key. */
    private static final Pattern ID = Pattern.compile("[A-Za-z0-9._-]{1,128}");

    private EtcdKeys() {}

    /**
     * Returns the key of a {@link NodeRecord}.
     *
     * @throws IllegalArgumentException if the ID is not valid
     */
    public static String node(String nodeId) {
        return NODES + requireId(nodeId);
    }

    /**
     * Returns the key of the node ID that uses a worker ID.
     *
     * @throws IllegalArgumentException if the ID is not between 0 and 1023
     */
    public static String worker(int workerId) {
        if (workerId < 0 || workerId > MAX_WORKER_ID) {
            throw new IllegalArgumentException("not a valid worker ID: " + workerId);
        }
        return WORKERS + workerId;
    }

    /**
     * Returns the key of a {@link TimeWheelRecord}.
     *
     * @throws IllegalArgumentException if the ID is not valid
     */
    public static String timeWheel(String twId) {
        return TIME_WHEELS + requireId(twId);
    }

    /** Returns the ID of the node if this is the key of one, or empty. */
    public static Optional<String> nodeOf(String key) {
        return idBelow(NODES, key);
    }

    /** Returns the ID of the time wheel if this is the key of one, or empty. */
    public static Optional<String> timeWheelOf(String key) {
        return idBelow(TIME_WHEELS, key);
    }

    private static Optional<String> idBelow(String parent, String key) {
        if (!key.startsWith(parent)) {
            return Optional.empty();
        }
        return Optional.of(key.substring(parent.length())).filter(ID.asMatchPredicate());
    }

    private static String requireId(String id) {
        if (id == null || !ID.matcher(id).matches()) {
            throw new IllegalArgumentException(
                    "an ID has 1 to 128 letters, digits, dots, hyphens or underscores");
        }
        return id;
    }
}

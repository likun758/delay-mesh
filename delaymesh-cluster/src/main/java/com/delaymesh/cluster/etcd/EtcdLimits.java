// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster.etcd;

import java.time.Duration;

/** How long things take at most, and how many there may be. */
final class EtcdLimits {
    static final Duration OPERATION_TIMEOUT = Duration.ofSeconds(2);
    static final Duration KEEP_ALIVE_TIMEOUT = Duration.ofSeconds(1);
    static final Duration CONNECT_TIMEOUT = Duration.ofSeconds(1);
    static final Duration CLOSE_TIMEOUT = Duration.ofSeconds(5);

    static final Duration MIN_RECONNECT_DELAY = Duration.ofMillis(200);
    static final Duration MAX_RECONNECT_DELAY = Duration.ofSeconds(2);

    /** How often a lease is renewed. */
    static final Duration RENEWAL_INTERVAL = Duration.ofSeconds(2);

    /** How often a watch checks that its connection still works. */
    static final Duration PROBE_INTERVAL = Duration.ofSeconds(2);

    /** The default limit of ETCD, for conditions as well as for writes. */
    static final int MAX_TRANSACTION_SIZE = 128;

    /** How many changes may wait for a {@link WatchHandler}. */
    static final int MAX_WAITING_CHANGES = 1_000;

    private EtcdLimits() {}

    /** Returns how long to wait after a number of failures in a row, at least one. */
    static Duration reconnectDelay(int failures) {
        Duration delay = MIN_RECONNECT_DELAY;
        for (int i = 1; i < failures && delay.compareTo(MAX_RECONNECT_DELAY) < 0; i++) {
            delay = delay.multipliedBy(2);
        }
        return delay.compareTo(MAX_RECONNECT_DELAY) < 0 ? delay : MAX_RECONNECT_DELAY;
    }
}

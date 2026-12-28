// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.router;

import com.delaymesh.common.ClusterView;
import com.delaymesh.common.DelayMeshException;
import com.delaymesh.common.ErrorCode;
import com.delaymesh.common.LocalNode;
import java.time.Clock;
import java.time.Instant;
import java.util.OptionalLong;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.LockSupport;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Generates snowflakes: 41 bits for the milliseconds since 2026, 10 bits for the worker ID and 12
 * bits for a sequence that starts at 0 in each millisecond. Thread-safe.
 */
final class SnowflakeGenerator {
    private static final Logger LOG = LoggerFactory.getLogger(SnowflakeGenerator.class);

    private static final long EPOCH = Instant.parse("2026-01-01T00:00:00Z").toEpochMilli();
    private static final int WORKER_BITS = 10;
    private static final int SEQUENCE_BITS = 12;
    private static final int MAX_SEQUENCE = (1 << SEQUENCE_BITS) - 1;

    /** How far the clock may go back before requests are rejected instead of waiting. */
    private static final long MAX_WAIT_MILLIS = 1_000;

    private static final long PAUSE_NANOS = 200_000;

    private final ClusterView cluster;
    private final Clock clock;

    /** Whether this has been logged already. */
    private final AtomicBoolean clockIsBehind = new AtomicBoolean();

    /** Written while holding the lock. */
    private volatile long lastTime = EPOCH;

    // Guarded by this.
    private int sequence;

    SnowflakeGenerator(ClusterView cluster, Clock clock) {
        this.cluster = cluster;
        this.clock = clock;
    }

    /**
     * Returns the next snowflake. Waits if those of this millisecond are used up, or if the clock
     * has gone back a little.
     *
     * @throws DelayMeshException with {@code NODE_NOT_READY} if this node has not been registered
     *     yet, if the clock has gone back too far, or if the request has waited too long
     */
    long next(Deadline deadline) {
        while (true) {
            int workerId =
                    cluster.localNode()
                            .map(LocalNode::workerId)
                            .orElseThrow(() -> notReady("this node has not joined the cluster"));
            OptionalLong snowflake = tryNext(workerId);
            if (snowflake.isPresent()) {
                clockIsBehind.set(false);
                return snowflake.getAsLong();
            }
            rejectIfFarBehind(lastTime - clock.millis());
            if (deadline.hasPassed()) {
                throw notReady("the clock of this node does not advance");
            }
            LockSupport.parkNanos(PAUSE_NANOS);
        }
    }

    /** Returns nothing if the caller has to wait. */
    private synchronized OptionalLong tryNext(int workerId) {
        long now = clock.millis();
        if (now < lastTime) {
            return OptionalLong.empty();
        }
        if (now > lastTime) {
            lastTime = now;
            sequence = 0;
        } else if (sequence < MAX_SEQUENCE) {
            sequence++;
        } else {
            return OptionalLong.empty();
        }
        long time = (now - EPOCH) << (WORKER_BITS + SEQUENCE_BITS);
        return OptionalLong.of(time | (long) workerId << SEQUENCE_BITS | sequence);
    }

    private void rejectIfFarBehind(long millis) {
        if (millis <= MAX_WAIT_MILLIS) {
            return;
        }
        if (clockIsBehind.compareAndSet(false, true)) {
            LOG.warn(
                    "The clock has gone back by {} ms. No IDs are generated until it has caught up",
                    millis);
        }
        throw notReady("the clock of this node has gone back");
    }

    private static DelayMeshException notReady(String message) {
        return new DelayMeshException(ErrorCode.NODE_NOT_READY, message);
    }
}

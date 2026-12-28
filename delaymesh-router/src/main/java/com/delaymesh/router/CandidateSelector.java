// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.router;

import com.delaymesh.common.ClusterView;
import com.delaymesh.common.DelayMeshException;
import com.delaymesh.common.ErrorCode;
import com.delaymesh.common.Router;
import com.delaymesh.spi.MessageRef;
import java.util.HashSet;
import java.util.Optional;
import java.util.Set;

/** Selects time wheels for the messages of this node, and generates their IDs. */
final class CandidateSelector {
    private final ClusterView cluster;
    private final Router router;
    private final SnowflakeGenerator snowflakes;
    private final FullTimeWheels fullTimeWheels;

    CandidateSelector(
            ClusterView cluster,
            Router router,
            SnowflakeGenerator snowflakes,
            FullTimeWheels fullTimeWheels) {
        this.cluster = cluster;
        this.router = router;
        this.snowflakes = snowflakes;
        this.fullTimeWheels = fullTimeWheels;
    }

    Candidates forRequest(Deadline deadline) {
        return new Candidates(deadline);
    }

    /** What one request has tried so far. Used by one thread. */
    final class Candidates {
        private final Deadline deadline;
        private final Set<String> excluded = new HashSet<>();
        private boolean onlyFull = true;

        private Candidates(Deadline deadline) {
            this.deadline = deadline;
        }

        /** Returns a new ID in a time wheel that is worth trying, or empty if none is left. */
        Optional<MessageRef> next() {
            long snowflake = snowflakes.next(deadline);
            Set<String> skipped = new HashSet<>(excluded);
            skipped.addAll(fullTimeWheels.current());
            return router.select(snowflake, skipped).map(twId -> MessageRef.of(twId, snowflake));
        }

        /** The ID is used by another message. The time wheel is fine. */
        void idIsTaken() {
            onlyFull = false;
        }

        /** The time wheel cannot be used at the moment. */
        void unavailable(MessageRef ref) {
            excluded.add(ref.twId());
            onlyFull = false;
        }

        /** The time wheel is full. All requests skip it for a while. */
        void full(MessageRef ref) {
            excluded.add(ref.twId());
            fullTimeWheels.mark(ref.twId());
        }

        /** Returns the error if there is nothing left to try. */
        DelayMeshException exhausted() {
            return onlyFull && !cluster.ring().twIds().isEmpty()
                    ? Errors.capacityExceeded()
                    : new DelayMeshException(
                            ErrorCode.LEADER_UNAVAILABLE,
                            "no node can accept the message at the moment");
        }
    }
}

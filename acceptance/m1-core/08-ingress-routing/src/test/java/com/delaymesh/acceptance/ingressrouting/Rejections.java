// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.ingressrouting;

import com.delaymesh.common.HashRing;
import com.delaymesh.common.Leadership;
import com.delaymesh.rpc.LeaderCallException;
import com.delaymesh.rpc.LeaderRejectedException;
import com.delaymesh.rpc.LeaderRejectedException.Reason;
import java.io.IOException;

/** The ways in which a call to a Leader can fail. */
final class Rejections {
    private Rejections() {}

    static LeaderRejectedException because(Reason reason) {
        return new LeaderRejectedException(reason, null, null);
    }

    static LeaderRejectedException notLeader(Leadership known) {
        return new LeaderRejectedException(Reason.NOT_LEADER, known, null);
    }

    static LeaderRejectedException retiring(HashRing ring) {
        return new LeaderRejectedException(Reason.RETIRING, null, ring);
    }

    static LeaderCallException notReached() {
        return new LeaderCallException(false, new IOException("refused"));
    }

    static LeaderCallException noAnswer() {
        return new LeaderCallException(true, new IOException("timeout"));
    }
}

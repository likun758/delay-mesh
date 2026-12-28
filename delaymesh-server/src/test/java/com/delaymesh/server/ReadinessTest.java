// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.server;

import static com.delaymesh.server.Readiness.Reason.NOT_JOINED;
import static com.delaymesh.server.Readiness.Reason.REDIS_UNAVAILABLE;
import static com.delaymesh.server.Readiness.Reason.SHUTTING_DOWN;
import static org.junit.jupiter.api.Assertions.assertEquals;

import com.delaymesh.common.HashRing;
import java.util.List;
import org.junit.jupiter.api.Test;

class ReadinessTest {
    private final Readiness readiness = new Readiness();

    @Test
    void knowsTheReasons() {
        assertEquals(List.of(NOT_JOINED, REDIS_UNAVAILABLE), readiness.reasons());
        readiness.setStorageAvailable(true);
        readiness.setJoined();
        assertEquals(List.of(NOT_JOINED), readiness.reasons());
        readiness.setRing(() -> new HashRing(1, List.of("1")));
        assertEquals(List.of(), readiness.reasons());
        readiness.setShuttingDown();
        assertEquals(List.of(SHUTTING_DOWN), readiness.reasons());
    }
}

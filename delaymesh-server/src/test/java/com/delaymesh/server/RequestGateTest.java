// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.server;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(30)
class RequestGateTest {
    private final RequestGate gate = new RequestGate();

    @Test
    void waitsForTheRunningRequests() throws InterruptedException {
        assertTrue(gate.enter());
        assertTrue(gate.enter());
        gate.close();
        assertFalse(gate.enter());
        gate.leave();
        assertFalse(gate.awaitIdle(Duration.ofMillis(1)));
        Thread last = Thread.startVirtualThread(gate::leave);
        assertTrue(gate.awaitIdle(Duration.ofSeconds(20)));
        last.join();
    }

    @Test
    void limitsTheRunningRequests() {
        for (int i = 0; i < 2_000; i++) {
            assertTrue(gate.enter());
        }
        assertFalse(gate.enter());
        gate.leave();
        assertTrue(gate.enter());
        assertFalse(gate.enter());
    }
}

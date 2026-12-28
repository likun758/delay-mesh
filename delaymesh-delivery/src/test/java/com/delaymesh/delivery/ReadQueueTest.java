// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.delivery;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.delaymesh.spi.MessageRef;
import java.util.concurrent.CompletableFuture;
import org.junit.jupiter.api.Test;

class ReadQueueTest {
    private final ReadQueue queue = new ReadQueue();

    private static DueMessage message(String twId) {
        return new DueMessage(MessageRef.of(twId, 1));
    }

    @Test
    void keepsTheOrderAndRemovesWhatMatches() {
        DueMessage first = message("1");
        DueMessage second = message("2");
        DueMessage third = message("3");
        queue.offer(first);
        queue.offer(second);
        queue.offer(third);
        queue.removeIf(message -> message == second);
        assertSame(first, queue.take());
        assertSame(third, queue.take());
    }

    @Test
    void offersInAThreadThatIsInterrupted() {
        DueMessage message = message("1");
        Thread.currentThread().interrupt();
        assertTrue(queue.offer(message));
        assertSame(message, queue.take());
        assertTrue(Thread.interrupted(), "is still interrupted");
    }

    @Test
    void closingEndsTheWaiting() {
        CompletableFuture<DueMessage> taken = CompletableFuture.supplyAsync(queue::take);
        queue.close();
        assertNull(taken.join());
        assertFalse(queue.offer(message("1")));
        assertNull(queue.take());
    }

    @Test
    void closingRemovesEverything() {
        queue.offer(message("1"));
        queue.close();
        assertNull(queue.take());
    }
}

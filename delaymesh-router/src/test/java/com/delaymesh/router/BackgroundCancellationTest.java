// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.router;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

import com.delaymesh.spi.MessageRef;
import com.delaymesh.spi.storage.CancelResult;
import java.time.Duration;
import java.util.Comparator;
import java.util.List;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(30)
class BackgroundCancellationTest {
    private static final Duration SOON = Duration.ofMillis(1);
    private static final List<Duration> THREE_TIMES = List.of(SOON, SOON, SOON);
    private static final MessageRef FIRST = MessageRef.of("1", 1);
    private static final MessageRef SECOND = MessageRef.of("1", 2);
    private static final MessageRef THIRD = MessageRef.of("1", 3);

    private final BlockingQueue<MessageRef> attempts = new LinkedBlockingQueue<>();
    private BackgroundCancellation cancellation;

    @AfterEach
    void close() {
        cancellation.close();
    }

    private void start(
            List<Duration> delays, int maxMessages, Function<MessageRef, CancelResult> cancel) {
        cancellation =
                new BackgroundCancellation(
                        ref -> {
                            attempts.add(ref);
                            return cancel.apply(ref);
                        },
                        delays,
                        maxMessages);
    }

    private static Function<MessageRef, CancelResult> answer(CancelResult.Type type) {
        return ref -> new CancelResult(type, null);
    }

    private void assertAttempts(int expected) throws InterruptedException {
        for (int i = 0; i < expected; i++) {
            assertEquals(FIRST, attempts.poll(10, TimeUnit.SECONDS));
        }
        assertNull(attempts.poll(100, TimeUnit.MILLISECONDS));
    }

    @Test
    void repeatsWhileTheMessageDoesNotExist() throws InterruptedException {
        start(THREE_TIMES, 10, answer(CancelResult.Type.NOT_FOUND));
        cancellation.add(FIRST);
        assertAttempts(3);
    }

    @Test
    void repeatsAfterFailures() throws InterruptedException {
        start(
                THREE_TIMES,
                10,
                ref -> {
                    if (attempts.size() % 2 == 0) {
                        throw new HandoverException(HandoverException.Failure.NO_LEADER, null);
                    }
                    throw new IllegalStateException("unexpected");
                });
        cancellation.add(FIRST);
        assertAttempts(3);
    }

    @Test
    void endsWhenTheMessageIsCancelled() throws InterruptedException {
        start(THREE_TIMES, 10, answer(CancelResult.Type.CANCELLED));
        cancellation.add(FIRST);
        assertAttempts(1);
    }

    @Test
    void endsWhenTheTimeWheelIsDeleted() throws InterruptedException {
        start(
                THREE_TIMES,
                10,
                ref -> {
                    throw new HandoverException(HandoverException.Failure.CLOSED, null);
                });
        cancellation.add(FIRST);
        assertAttempts(1);
    }

    @Test
    void endsWhenTheMessageIsNotPending() throws InterruptedException {
        start(THREE_TIMES, 10, answer(CancelResult.Type.STATE_CONFLICT));
        cancellation.add(FIRST);
        assertAttempts(1);
    }

    @Test
    void forgetsTheOldestMessage() throws InterruptedException {
        start(List.of(Duration.ofMillis(300)), 2, answer(CancelResult.Type.CANCELLED));
        cancellation.add(FIRST);
        cancellation.add(SECOND);
        cancellation.add(THIRD);
        List<MessageRef> cancelled =
                List.of(attempts.poll(10, TimeUnit.SECONDS), attempts.poll(10, TimeUnit.SECONDS));
        assertEquals(List.of(SECOND, THIRD), cancelled.stream().sorted(byId()).toList());
        assertNull(attempts.poll(100, TimeUnit.MILLISECONDS));
    }

    private static Comparator<MessageRef> byId() {
        return Comparator.comparing(MessageRef::messageId);
    }

    @Test
    void givesUpWhenClosed() throws InterruptedException {
        CountDownLatch running = new CountDownLatch(1);
        start(
                THREE_TIMES,
                10,
                ref -> {
                    running.countDown();
                    return new CancelResult(CancelResult.Type.NOT_FOUND, null);
                });
        cancellation.add(FIRST);
        running.await();
        cancellation.close();
        cancellation.close();
        attempts.clear();
        cancellation.add(SECOND);
        assertNull(attempts.poll(100, TimeUnit.MILLISECONDS));
    }
}

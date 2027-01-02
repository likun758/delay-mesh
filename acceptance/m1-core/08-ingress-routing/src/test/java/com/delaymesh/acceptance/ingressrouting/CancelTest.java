// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.ingressrouting;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.delaymesh.common.ErrorCode;
import com.delaymesh.common.MessageService;
import com.delaymesh.rpc.LeaderRejectedException.Reason;
import com.delaymesh.spi.MessageRef;
import com.delaymesh.spi.MessageStatus;
import com.delaymesh.spi.storage.CancelResult;
import com.delaymesh.testsupport.InMemoryStoragePlugin.Fault;
import com.delaymesh.testsupport.InMemoryStoragePlugin.Operation;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.function.Supplier;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

/** Check 2: finding and cancelling messages, sections 4.5 and 4.6. */
class CancelTest {
    private final Fixture f = new Fixture();
    private final MessageService service = f.router.messageService();

    @AfterEach
    void close() {
        f.close();
    }

    @Test
    void findsAMessageWithoutItsLeader() {
        f.remote(1);
        String id = f.submit().messageId();
        f.view.removeLeader("1");
        assertEquals(MessageStatus.PENDING, service.find(id).orElseThrow().status());
        assertTrue(service.find("1-5").isEmpty());
        assertTrue(service.find("999-5").isEmpty());
    }

    @ParameterizedTest
    @ValueSource(
            strings = {"", "x", "1", "1-", "0-5", "01-5", "1-0", "1-99999999999999999999", "1-5 "})
    void aMalformedIdDoesNotExist(String id) {
        f.remote(1);
        assertTrue(service.find(id).isEmpty());
        assertEquals(CancelResult.Type.NOT_FOUND, service.cancel(id).type());
        assertEquals(List.of(), f.clients.cancels);
    }

    @ParameterizedTest
    @EnumSource(Fault.class)
    void reportsThatTheStateCannotBeRead(Fault fault) {
        f.remote(1);
        String id = f.submit().messageId();
        f.storage.failNext(Operation.FIND_STATE, fault, 2);
        Fixture.fails(ErrorCode.STORAGE_UNAVAILABLE, () -> service.find(id));
        Fixture.fails(ErrorCode.STORAGE_UNAVAILABLE, () -> service.cancel(id));
        assertEquals(List.of(), f.clients.cancels);
    }

    @Test
    void theLeaderCancels() {
        f.remote(1);
        String id = f.submit().messageId();
        CancelResult result = service.cancel(id);
        assertEquals(CancelResult.Type.CANCELLED, result.type());
        assertEquals(MessageStatus.CANCELLED, result.state().status());
        assertEquals(CancelResult.Type.STATE_CONFLICT, service.cancel(id).type());
        assertEquals(CancelResult.Type.NOT_FOUND, service.cancel("1-5").type());
        // Whether it exists is found out before the Leader is asked.
        assertEquals(2, f.clients.cancels.size());
    }

    static Stream<Arguments> failures() {
        return Stream.of(
                Arguments.of(
                        "no answer",
                        ErrorCode.STORAGE_UNAVAILABLE,
                        (Supplier<RuntimeException>) Rejections::noAnswer),
                Arguments.of(
                        "not reached",
                        ErrorCode.LEADER_UNAVAILABLE,
                        (Supplier<RuntimeException>) Rejections::notReached),
                rejected(Reason.STORAGE_TIMEOUT, ErrorCode.STORAGE_UNAVAILABLE),
                rejected(Reason.STORAGE_UNAVAILABLE, ErrorCode.STORAGE_UNAVAILABLE),
                rejected(Reason.NOT_LEADER, ErrorCode.LEADER_UNAVAILABLE));
    }

    private static Arguments rejected(Reason reason, ErrorCode code) {
        Supplier<RuntimeException> failure = () -> Rejections.because(reason);
        return Arguments.of(reason.name(), code, failure);
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("failures")
    void reportsWhyAMessageIsNotCancelled(
            String name, ErrorCode code, Supplier<RuntimeException> failure) {
        f.remote(1);
        String id = f.submit().messageId();
        f.clients.onCancel =
                (node, ref) -> {
                    throw failure.get();
                };
        Fixture.fails(code, () -> service.cancel(id));
        assertEquals(1, f.clients.cancels.size());
        f.view.removeLeader("1");
        Fixture.fails(ErrorCode.LEADER_UNAVAILABLE, () -> service.cancel(id));
    }

    @Test
    void aClosedTimeWheelHasNoMessages() {
        f.remote(1);
        String id = f.submit().messageId();
        f.clients.onCancel =
                (node, ref) -> {
                    throw Rejections.because(Reason.CLOSED);
                };
        assertEquals(CancelResult.Type.NOT_FOUND, service.cancel(id).type());
    }

    /** The request may be executed only after the first attempt to cancel the message. */
    @Test
    void cancelsAMessageThatWasCreatedLate() {
        f.remote(1);
        f.clients.onCreate =
                (node, command) -> {
                    throw Rejections.noAnswer();
                };
        // Before the failure, from which the implementation counts.
        long start = System.nanoTime();
        Fixture.fails(ErrorCode.STORAGE_UNAVAILABLE, f::submit);
        Clients.Call call = f.clients.creates.getFirst();
        waitForCancels(1);
        assertTrue(System.nanoTime() - start > 800_000_000L, "cancelled too early");
        f.storage.create(call.command(), Fixture.EPOCH);
        waitForCancels(2);
        assertTrue(System.nanoTime() - start > 4_500_000_000L, "cancelled too early");
        MessageRef ref = MessageRef.parse(call.messageId());
        Waiting.until(
                1,
                () -> f.storage.findState(ref).orElseThrow().status() == MessageStatus.CANCELLED);
        Waiting.sleep(11_000);
        assertEquals(2, f.clients.cancels.size());
    }

    @Test
    void triesThreeTimesInTheBackground() {
        f.remote(1);
        f.clients.onCreate =
                (node, command) -> {
                    throw Rejections.noAnswer();
                };
        f.clients.onCancel =
                (node, ref) -> {
                    throw Rejections.notReached();
                };
        Fixture.fails(ErrorCode.STORAGE_UNAVAILABLE, f::submit);
        Waiting.sleep(17_000);
        assertEquals(3, f.clients.cancels.size());
    }

    @Test
    void forgetsTheOldestOfTooManyMessages() throws Exception {
        f.remote(1);
        f.clients.onCreate =
                (node, command) -> {
                    throw Rejections.noAnswer();
                };
        long start = System.nanoTime();
        Runnable submit =
                () -> {
                    // There are not enough snowflakes in a single millisecond.
                    f.clock.advance(Duration.ofMillis(1));
                    Fixture.fails(ErrorCode.STORAGE_UNAVAILABLE, f::submit);
                };
        // Only the first two and the last one need an order. The others are submitted at the same
        // time: all of them have to be there before the last attempt for the first one.
        submit.run();
        submit.run();
        try (ExecutorService pool = Executors.newFixedThreadPool(8)) {
            List<Future<?>> others = new ArrayList<>();
            for (int i = 0; i < 9_998; i++) {
                others.add(pool.submit(submit));
            }
            for (Future<?> other : others) {
                other.get();
            }
        }
        submit.run();
        String first = f.clients.creates.getFirst().messageId();
        String second = f.clients.creates.get(1).messageId();
        String last = f.clients.creates.getLast().messageId();
        long seconds = Duration.ofNanos(System.nanoTime() - start).toSeconds();
        assertTrue(seconds < 14, "too slow for this test: " + seconds + " s");
        Waiting.until(20, () -> cancels(last) == 3);
        // On a slow computer, two attempts were made before there were too many messages.
        assertTrue(cancels(first) < 3, "the oldest message was kept");
        assertEquals(3, cancels(second), "more than the oldest message was given up");
    }

    private long cancels(String messageId) {
        return f.clients.cancels.stream()
                .filter(call -> call.messageId().equals(messageId))
                .count();
    }

    @Test
    void closingStopsTheBackgroundWork() {
        f.remote(1);
        f.clients.onCreate =
                (node, command) -> {
                    throw Rejections.noAnswer();
                };
        Fixture.fails(ErrorCode.STORAGE_UNAVAILABLE, f::submit);
        f.router.close();
        f.router.close();
        Waiting.sleep(1_500);
        assertFalse(f.clients.creates.isEmpty());
        assertEquals(List.of(), f.clients.cancels);
    }

    private void waitForCancels(int count) {
        Waiting.until(6, () -> f.clients.cancels.size() >= count);
    }
}

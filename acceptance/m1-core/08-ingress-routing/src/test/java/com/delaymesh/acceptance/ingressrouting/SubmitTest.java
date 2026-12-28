// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.ingressrouting;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.delaymesh.common.DelayMeshException;
import com.delaymesh.common.ErrorCode;
import com.delaymesh.common.HashRing;
import com.delaymesh.common.SubmitRequest;
import com.delaymesh.common.SubmitResult;
import com.delaymesh.rpc.LeaderRejectedException.Reason;
import com.delaymesh.spi.MessageRef;
import com.delaymesh.spi.MessageStatus;
import com.delaymesh.spi.storage.CreateResult;
import com.delaymesh.spi.storage.MessageState;
import java.time.Duration;
import java.util.List;
import java.util.Set;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;

/** Check 2: a submission without an idempotency key, section 4.2. */
class SubmitTest {
    private final Fixture f = new Fixture();

    @AfterEach
    void close() {
        f.close();
    }

    private static MessageRef ref(String messageId) {
        return MessageRef.parse(messageId);
    }

    private static long snowflake(String messageId) {
        return Long.parseLong(messageId.substring(messageId.indexOf('-') + 1));
    }

    @Test
    void theLeaderOnThisNodeCreatesAndSchedulesTheMessage() {
        f.local(4);
        SubmitResult result = f.submit();
        assertTrue(result.created());
        assertEquals(MessageStatus.PENDING, result.status());
        assertEquals(Fixture.NOW + 60_000, result.deliverAt());
        MessageRef ref = ref(result.messageId());
        assertEquals(Set.of(result.messageId()), f.wheels.wheels.get(ref.twId()).entries.keySet());
        MessageState state = f.storage.findState(ref).orElseThrow();
        assertEquals(Fixture.NOW, state.createdAt());
        assertEquals("downstream", state.destination());
        assertEquals("tag", state.businessTag());
        assertEquals("test", state.sinkType());
        assertEquals(List.of(), f.clients.creates);
    }

    @Test
    void theLeaderOnAnotherNodeCreatesTheMessage() {
        f.remote(4);
        SubmitResult result = f.submit();
        assertEquals(1, f.clients.creates.size());
        assertEquals("node-2", f.clients.creates.getFirst().node());
        assertEquals(result.messageId(), f.clients.creates.getFirst().messageId());
        assertEquals(
                f.router.router().select(snowflake(result.messageId()), Set.of()).orElseThrow(),
                ref(result.messageId()).twId());
    }

    static Stream<Arguments> nothingWritten() {
        return Stream.of(
                Arguments.of("not reached", (Supplier<RuntimeException>) Rejections::notReached),
                rejected(Reason.NOT_LEADER),
                rejected(Reason.RETIRING),
                rejected(Reason.DELETING),
                rejected(Reason.CLOSED),
                rejected(Reason.CAPACITY_EXCEEDED));
    }

    private static Arguments rejected(Reason reason) {
        Supplier<RuntimeException> failure = () -> Rejections.because(reason);
        return Arguments.of(reason.name(), failure);
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("nothingWritten")
    void usesAnotherTimeWheelIfNothingWasWritten(String name, Supplier<RuntimeException> failure) {
        f.remote(5);
        f.clients.onCreate =
                (node, command) -> {
                    if (f.clients.creates.size() <= 2) {
                        throw failure.get();
                    }
                    return f.storage.create(command, Fixture.EPOCH);
                };
        SubmitResult result = f.submit();
        List<Clients.Call> calls = f.clients.creates;
        assertEquals(3, calls.size());
        assertEquals(3, calls.stream().map(Clients.Call::twId).distinct().count());
        assertEquals(3, calls.stream().map(call -> snowflake(call.messageId())).distinct().count());
        assertEquals(calls.get(2).messageId(), result.messageId());
        // Each time wheel is the one that the hash ring gives without those tried before.
        Set<String> tried = new java.util.HashSet<>();
        for (Clients.Call call : calls) {
            long id = snowflake(call.messageId());
            assertEquals(f.router.router().select(id, tried).orElseThrow(), call.twId());
            tried.add(call.twId());
        }
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("nothingWritten")
    void givesUpAfterThreeTimeWheels(String name, Supplier<RuntimeException> failure) {
        f.remote(5);
        f.clients.onCreate =
                (node, command) -> {
                    throw failure.get();
                };
        boolean full = name.equals(Reason.CAPACITY_EXCEEDED.name());
        Fixture.fails(full ? ErrorCode.CAPACITY_EXCEEDED : ErrorCode.LEADER_UNAVAILABLE, f::submit);
        assertEquals(3, f.clients.creates.size());
    }

    /** Section 6.6. */
    @Test
    void doesNotTryAnotherTimeWheelAfterSixSeconds() {
        f.remote(5);
        f.clients.onCreate =
                (node, command) -> {
                    Waiting.sleep(3_050);
                    throw Rejections.because(Reason.RETIRING);
                };
        Fixture.fails(ErrorCode.LEADER_UNAVAILABLE, f::submit);
        assertEquals(2, f.clients.creates.size());
    }

    @Test
    void skipsTimeWheelsWithoutALeader() {
        f.remote(3);
        f.view.removeLeader("1");
        f.view.removeLeader("2");
        for (int i = 0; i < 20; i++) {
            assertEquals("3", ref(f.submit().messageId()).twId());
        }
        f.view.removeLeader("3");
        Fixture.fails(ErrorCode.LEADER_UNAVAILABLE, f::submit);
    }

    @Test
    void anEmptyHashRingMeansThatThereIsNoLeader() {
        Fixture.fails(ErrorCode.LEADER_UNAVAILABLE, f::submit);
    }

    @Test
    void anIdThatIsTakenIsReplaced() {
        f.remote(3);
        f.clients.onCreate =
                (node, command) ->
                        f.clients.creates.size() < 3
                                ? new CreateResult(CreateResult.Type.ID_CONFLICT, null)
                                : f.storage.create(command, Fixture.EPOCH);
        assertEquals(f.clients.creates.size(), 0);
        SubmitResult result = f.submit();
        assertEquals(f.clients.creates.get(2).messageId(), result.messageId());
        assertEquals(3, f.clients.creates.stream().map(Clients.Call::messageId).distinct().count());

        f.clients.onCreate =
                (node, command) -> new CreateResult(CreateResult.Type.ID_CONFLICT, null);
        Fixture.fails(ErrorCode.LEADER_UNAVAILABLE, f::submit);
        assertEquals(6, f.clients.creates.size());
    }

    @Test
    void remembersForTenSecondsThatATimeWheelIsFull() {
        f.remote(4);
        f.clients.onCreate =
                (node, command) -> {
                    if (command.ref().twId().equals("2")) {
                        throw Rejections.because(Reason.CAPACITY_EXCEEDED);
                    }
                    return f.storage.create(command, Fixture.EPOCH);
                };
        submitUntilCalled("2");
        f.clock.advance(Duration.ofMillis(9_900));
        f.clients.creates.clear();
        for (int i = 0; i < 100; i++) {
            f.submit();
        }
        assertEquals(100, f.clients.creates.size());
        assertFalse(f.clients.creates.stream().anyMatch(call -> call.twId().equals("2")));
        f.clock.advance(Duration.ofMillis(200));
        submitUntilCalled("2");
    }

    private void submitUntilCalled(String twId) {
        for (int i = 0; i < 1_000; i++) {
            f.submit();
            if (f.clients.creates.stream().anyMatch(call -> call.twId().equals(twId))) {
                return;
            }
        }
        throw new AssertionError("time wheel " + twId + " was never selected");
    }

    @Test
    void doesNotTryAgainWhileAllTimeWheelsAreFull() {
        f.remote(3);
        f.clients.onCreate =
                (node, command) -> {
                    throw Rejections.because(Reason.CAPACITY_EXCEEDED);
                };
        Fixture.fails(ErrorCode.CAPACITY_EXCEEDED, f::submit);
        assertEquals(3, f.clients.creates.size());
        Fixture.fails(ErrorCode.CAPACITY_EXCEEDED, f::submit);
        assertEquals(3, f.clients.creates.size());
    }

    @Test
    void reportsFullOnlyIfThatIsTheOnlyReason() {
        f.remote(3);
        f.view.removeLeader("1");
        f.clients.onCreate =
                (node, command) -> {
                    throw Rejections.because(Reason.CAPACITY_EXCEEDED);
                };
        Fixture.fails(ErrorCode.LEADER_UNAVAILABLE, f::submit);
        // The other two are known to be full by now.
        Fixture.fails(ErrorCode.LEADER_UNAVAILABLE, f::submit);
    }

    @Test
    void doesNotUseAnotherTimeWheelIfTheStorageIsUnavailable() {
        f.remote(4);
        f.clients.onCreate =
                (node, command) -> {
                    throw Rejections.because(Reason.STORAGE_UNAVAILABLE);
                };
        Fixture.fails(ErrorCode.STORAGE_UNAVAILABLE, f::submit);
        assertEquals(1, f.clients.creates.size());
    }

    static Stream<Arguments> unknown() {
        return Stream.of(
                Arguments.of("no answer", (Supplier<RuntimeException>) Rejections::noAnswer),
                rejected(Reason.STORAGE_TIMEOUT));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("unknown")
    void doesNotUseAnotherTimeWheelIfTheResultIsUnknown(
            String name, Supplier<RuntimeException> failure) {
        f.remote(4);
        f.clients.onCreate =
                (node, command) -> {
                    throw failure.get();
                };
        Fixture.fails(ErrorCode.STORAGE_UNAVAILABLE, f::submit);
        assertEquals(1, f.clients.creates.size());
    }

    @Test
    void learnsWhatTheRejectionTells() {
        f.remote(2);
        HashRing newer = new HashRing(2, List.of("2"));
        f.view.removeLeader("2");
        f.clients.onCreate =
                (node, command) -> {
                    throw Rejections.retiring(newer);
                };
        for (int i = 0; i < 50 && !f.view.ring().equals(newer); i++) {
            Fixture.fails(ErrorCode.LEADER_UNAVAILABLE, f::submit);
        }
        assertEquals(newer, f.view.ring());
    }

    @ParameterizedTest
    @CsvSource({"999,false", "1000,true", "2592000000,true", "2592000001,false", "-1,false"})
    void checksDeliverAt(long fromNow, boolean valid) {
        f.remote(1);
        SubmitRequest request = Fixture.request(Fixture.NOW + fromNow, null, null);
        if (valid) {
            assertEquals(Fixture.NOW + fromNow, f.submit(request).deliverAt());
        } else {
            Fixture.fails(ErrorCode.INVALID_DELIVER_AT, () -> f.submit(request));
            assertEquals(List.of(), f.clients.creates);
        }
    }

    @ParameterizedTest
    @CsvSource({
        "0,false",
        "1,true",
        "2592000,true",
        "2592001,false",
        "-5,false",
        "9223372036854775807,false"
    })
    void checksDelaySeconds(long delay, boolean valid) {
        f.remote(1);
        for (String key : new String[] {null, "key"}) {
            SubmitRequest request = Fixture.request(null, delay, key);
            if (valid) {
                assertEquals(Fixture.NOW + delay * 1_000, f.submit(request).deliverAt());
            } else {
                Fixture.fails(ErrorCode.INVALID_DELIVER_AT, () -> f.submit(request));
            }
        }
    }

    @Test
    void reportsWhatTheSinkRejects() {
        f.remote(1);
        assertEquals(
                "destination is wrong",
                rejectedConfig(ErrorCode.INVALID_SINK_CONFIG, "invalid").getMessage());
        assertEquals(
                "the target is forbidden",
                rejectedConfig(ErrorCode.SINK_TARGET_NOT_ALLOWED, "forbidden").getMessage());
        DelayMeshException broken = rejectedConfig(ErrorCode.INTERNAL_ERROR, "broken");
        assertFalse(broken.getMessage().contains("secret"), broken::getMessage);
        SubmitRequest unsupported =
                new SubmitRequest(null, 60L, "other", "{}", new byte[0], null, null, null);
        Fixture.fails(ErrorCode.INVALID_ARGUMENT, () -> f.submit(unsupported));
        assertEquals(List.of(), f.clients.creates);
    }

    private DelayMeshException rejectedConfig(ErrorCode code, String destination) {
        String config = "{\"destination\":\"" + destination + "\"}";
        SubmitRequest request =
                new SubmitRequest(null, 60L, "test", config, new byte[0], null, null, null);
        return Fixture.fails(code, () -> f.submit(request));
    }

    @Test
    void countsTheResults() {
        f.remote(1);
        f.submit("key");
        f.submit("key");
        Fixture.fails(
                ErrorCode.INVALID_DELIVER_AT, () -> f.submit(Fixture.request(1L, null, null)));
        SubmitRequest unsupported =
                new SubmitRequest(null, 60L, "surprise", "{}", new byte[0], null, null, null);
        Fixture.fails(ErrorCode.INVALID_ARGUMENT, () -> f.submit(unsupported));
        assertEquals(
                List.of(
                        "test:created",
                        "test:duplicate",
                        "test:invalid_deliver_at",
                        "unknown:invalid_argument"),
                f.submitted);
    }

    @Test
    void messagesHaveDifferentIds() {
        f.remote(4);
        Set<String> ids =
                Stream.generate(f::submit)
                        .limit(500)
                        .map(SubmitResult::messageId)
                        .collect(Collectors.toSet());
        assertEquals(500, ids.size());
        assertNotEquals(1, ids.stream().map(id -> ref(id).twId()).distinct().count());
    }
}

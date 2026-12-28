// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.ingressrouting;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.delaymesh.common.ErrorCode;
import com.delaymesh.common.SubmitRequest;
import com.delaymesh.common.SubmitResult;
import com.delaymesh.router.RouterModule;
import com.delaymesh.rpc.LeaderRejectedException.Reason;
import com.delaymesh.spi.MessageRef;
import com.delaymesh.spi.MessageStatus;
import com.delaymesh.spi.storage.CreateCommand;
import com.delaymesh.spi.storage.CreateResult;
import com.delaymesh.spi.storage.IdempotencyRecord;
import com.delaymesh.testsupport.InMemoryStoragePlugin.Fault;
import com.delaymesh.testsupport.InMemoryStoragePlugin.Operation;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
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

/** Checks 2, 4 and 5: a submission with an idempotency key, section 4.3. */
class IdempotentTest {
    private static final String KEY = "order:1";

    private final Intercepted intercepted = new Intercepted();
    private final Fixture f = new Fixture(intercepted::around);

    @AfterEach
    void close() {
        f.close();
    }

    private IdempotencyRecord record() {
        return f.storage.findIdempotency(Fixture.sha256(KEY)).orElseThrow();
    }

    /** Registers the key as if the process had been killed before it created the message. */
    private IdempotencyRecord interrupted(SubmitRequest request, String messageId, long deliverAt) {
        String fingerprint = fingerprint(request);
        IdempotencyRecord record =
                new IdempotencyRecord(Fixture.sha256(KEY), messageId, deliverAt, fingerprint);
        assertEquals(record, f.storage.reserve(record));
        return record;
    }

    /** Lets another router compute the fingerprint. */
    private static String fingerprint(SubmitRequest request) {
        try (Fixture other = new Fixture().remote(1)) {
            other.submit(request);
            return other.storage.findIdempotency(Fixture.sha256(KEY)).orElseThrow().fingerprint();
        }
    }

    @Test
    void repeatingTheRequestReturnsTheSameMessage() {
        f.remote(4);
        SubmitResult first = f.submit(KEY);
        assertTrue(first.created());
        f.clock.advance(Duration.ofSeconds(10));
        SubmitResult second = f.submit(KEY);
        assertFalse(second.created());
        assertEquals(first.messageId(), second.messageId());
        // Not computed again from delay_seconds.
        assertEquals(first.deliverAt(), second.deliverAt());
        assertEquals(MessageStatus.PENDING, second.status());
        assertEquals(first.messageId(), record().messageId());
        assertEquals(Fixture.sha256(KEY), f.clients.creates.getFirst().command().idempotencyHash());
    }

    @Test
    void returnsTheCurrentStatus() {
        f.remote(4);
        String id = f.submit(KEY).messageId();
        f.router.messageService().cancel(id);
        SubmitResult repeated = f.submit(KEY);
        assertEquals(id, repeated.messageId());
        assertFalse(repeated.created());
        assertEquals(MessageStatus.CANCELLED, repeated.status());
    }

    @Test
    void anotherRequestCannotUseTheKey() {
        f.remote(4);
        f.submit(KEY);
        for (SubmitRequest other :
                List.of(
                        Fixture.request(null, 61L, KEY),
                        Fixture.request(Fixture.NOW + 60_000, null, KEY),
                        // Not even if it would be invalid without the key.
                        Fixture.request(1L, null, KEY))) {
            Fixture.fails(ErrorCode.IDEMPOTENCY_KEY_REUSED, () -> f.submit(other));
        }
        assertEquals(1, f.clients.creates.size());
    }

    @Test
    void continuesAnInterruptedSubmission() {
        f.remote(4);
        SubmitRequest request = Fixture.request(null, 60L, KEY);
        interrupted(request, "3-77", Fixture.NOW + 60_000);
        f.clock.advance(Duration.ofDays(6));
        SubmitResult result = f.submit(request);
        assertTrue(result.created());
        assertEquals("3-77", result.messageId());
        assertEquals(Fixture.NOW + 60_000, result.deliverAt());
        assertEquals("3-77", f.clients.creates.getFirst().messageId());
    }

    @Test
    void repeatsARequestWhoseTimeHasPassed() {
        f.remote(4);
        SubmitRequest request = Fixture.request(Fixture.NOW + 60_000, null, KEY);
        String id = f.submit(request).messageId();
        f.clock.advance(Duration.ofHours(1));
        SubmitResult repeated = f.submit(request);
        assertEquals(id, repeated.messageId());
        assertFalse(repeated.created());

        SubmitRequest unknown = Fixture.request(Fixture.NOW + 60_000, null, "other");
        Fixture.fails(ErrorCode.INVALID_DELIVER_AT, () -> f.submit(unknown));
        assertTrue(f.storage.findIdempotency(Fixture.sha256("other")).isEmpty());
    }

    @Test
    void aSubmissionInterruptedLongAgoGetsANewMessage() {
        f.remote(4);
        SubmitRequest request = Fixture.request(Fixture.NOW + 60_000, null, KEY);
        interrupted(request, "3-77", Fixture.NOW + 60_000);
        f.clock.advance(Duration.ofDays(6).plusMillis(60_001));
        SubmitResult result = f.submit(request);
        assertTrue(result.created());
        assertNotEquals("3-77", result.messageId());
        assertEquals(f.clock.millis(), result.deliverAt());
        assertEquals(result.messageId(), record().messageId());
        assertEquals(result.deliverAt(), record().deliverAt());

        SubmitResult repeated = f.submit(request);
        assertFalse(repeated.created());
        assertEquals(result.messageId(), repeated.messageId());
        assertEquals(1, f.storage.stat(MessageRef.parse(result.messageId()).twId()).pending());
    }

    /** The interrupted submission had an ID that somebody else could use before it was written. */
    @Test
    void anOldRecordDoesNotLeadToTheMessageOfAnotherRequest() {
        f.remote(4);
        SubmitRequest request = Fixture.request(Fixture.NOW + 60_000, null, KEY);
        interrupted(request, "3-77", Fixture.NOW + 60_000);
        f.storage.create(
                new CreateCommand(
                        MessageRef.parse("3-77"),
                        "test",
                        Fixture.CONFIG,
                        "downstream",
                        new byte[0],
                        null,
                        Fixture.NOW,
                        Fixture.NOW + 7 * Fixture.DAY,
                        null,
                        null),
                Fixture.EPOCH);
        f.clock.advance(Duration.ofDays(6).plusMinutes(2));
        SubmitResult result = f.submit(request);
        assertTrue(result.created());
        assertNotEquals("3-77", result.messageId());
    }

    /** Section 6.6: the last step is the third one, which starts before 6 seconds have passed. */
    @Test
    void startsNoFurtherStepAfterSixSeconds() {
        Intercepted storage = new Intercepted();
        try (Fixture slow = new Fixture(storage::around).remote(4)) {
            storage.beforeNext("reserve", () -> Waiting.sleep(2_900));
            slow.clients.onCreate =
                    (node, command) -> {
                        Waiting.sleep(3_200);
                        throw Rejections.because(Reason.CLOSED);
                    };
            Fixture.fails(ErrorCode.STORAGE_UNAVAILABLE, () -> slow.submit(KEY));
            assertEquals(1, slow.clients.creates.size());
            // The record has not been replaced.
            assertEquals(
                    slow.clients.creates.getFirst().messageId(),
                    slow.storage.findIdempotency(Fixture.sha256(KEY)).orElseThrow().messageId());
        }
    }

    @Test
    void anOldMessageThatExistsIsNotReplaced() {
        f.remote(4);
        SubmitRequest request = Fixture.request(Fixture.NOW + 60_000, null, KEY);
        String id = f.submit(request).messageId();
        f.clock.advance(Duration.ofDays(6).plusMinutes(2));
        SubmitResult repeated = f.submit(request);
        assertFalse(repeated.created());
        assertEquals(id, repeated.messageId());
        assertEquals(Fixture.NOW + 60_000, repeated.deliverAt());
    }

    static Stream<Arguments> needsANewId() {
        Supplier<CreateResult> conflict =
                () -> new CreateResult(CreateResult.Type.ID_CONFLICT, null);
        Supplier<CreateResult> closed =
                () -> {
                    throw Rejections.because(Reason.CLOSED);
                };
        return Stream.of(Arguments.of("ID_CONFLICT", conflict), Arguments.of("CLOSED", closed));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("needsANewId")
    void replacesAnIdThatCannotBeUsed(String name, Supplier<CreateResult> outcome) {
        f.remote(4);
        f.clients.onCreate =
                (node, command) ->
                        f.clients.creates.size() < 3
                                ? outcome.get()
                                : f.storage.create(command, Fixture.EPOCH);
        SubmitResult result = f.submit(KEY);
        assertTrue(result.created());
        Set<String> ids = new HashSet<>();
        f.clients.creates.forEach(call -> ids.add(call.messageId()));
        assertEquals(3, ids.size());
        assertEquals(f.clients.creates.get(2).messageId(), result.messageId());
        assertEquals(result.messageId(), record().messageId());
        assertEquals(Fixture.NOW + 60_000, record().deliverAt());

        f.clients.onCreate = (node, command) -> outcome.get();
        Fixture.fails(ErrorCode.LEADER_UNAVAILABLE, () -> f.submit("another"));
        assertEquals(6, f.clients.creates.size());
    }

    @Test
    void usesTheIdOfAnotherRequestThatWasFaster() {
        f.remote(4);
        SubmitRequest request = Fixture.request(null, 60L, KEY);
        IdempotencyRecord old = interrupted(request, "3-77", Fixture.NOW + 60_000);
        f.clients.onCreate =
                (node, command) -> {
                    if (command.ref().messageId().equals("3-77")) {
                        throw Rejections.because(Reason.CLOSED);
                    }
                    return f.storage.create(command, Fixture.EPOCH);
                };
        intercepted.beforeNext(
                "replace",
                () ->
                        f.storage.replace(
                                old,
                                new IdempotencyRecord(
                                        old.keyHash(),
                                        "2-88",
                                        Fixture.NOW + 50_000,
                                        old.fingerprint())));
        SubmitResult result = f.submit(request);
        assertEquals("2-88", result.messageId());
        assertEquals(Fixture.NOW + 50_000, result.deliverAt());
        assertEquals("2-88", record().messageId());
    }

    static Stream<Arguments> temporary() {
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
                rejected(Reason.NOT_LEADER, ErrorCode.LEADER_UNAVAILABLE),
                rejected(Reason.RETIRING, ErrorCode.LEADER_UNAVAILABLE),
                rejected(Reason.DELETING, ErrorCode.LEADER_UNAVAILABLE),
                rejected(Reason.CAPACITY_EXCEEDED, ErrorCode.CAPACITY_EXCEEDED));
    }

    private static Arguments rejected(Reason reason, ErrorCode code) {
        Supplier<RuntimeException> failure = () -> Rejections.because(reason);
        return Arguments.of(reason.name(), code, failure);
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("temporary")
    void keepsTheIdAfterATemporaryFailure(
            String name, ErrorCode code, Supplier<RuntimeException> failure) {
        f.remote(4);
        f.clients.onCreate =
                (node, command) -> {
                    throw failure.get();
                };
        Fixture.fails(code, () -> f.submit(KEY));
        assertEquals(1, f.clients.creates.size());
        String id = f.clients.creates.getFirst().messageId();
        assertEquals(id, record().messageId());

        f.clients.onCreate = (node, command) -> f.storage.create(command, Fixture.EPOCH);
        assertEquals(id, f.submit(KEY).messageId());
        // The caller repeats the request, so nothing is cancelled in the background.
        Waiting.sleep(1_300);
        assertEquals(List.of(), f.clients.cancels);
    }

    @Test
    void aRegisteredKeyDoesNotNeedAFreeTimeWheel() {
        f.remote(2);
        SubmitRequest request = Fixture.request(null, 60L, KEY);
        interrupted(request, "1-77", Fixture.NOW + 60_000);
        f.clients.onCreate =
                (node, command) -> {
                    throw Rejections.because(Reason.CAPACITY_EXCEEDED);
                };
        Fixture.fails(ErrorCode.CAPACITY_EXCEEDED, f::submit);
        f.clients.creates.clear();

        Fixture.fails(ErrorCode.CAPACITY_EXCEEDED, () -> f.submit("new"));
        assertEquals(List.of(), f.clients.creates);
        assertTrue(f.storage.findIdempotency(Fixture.sha256("new")).isEmpty());

        f.clients.onCreate = (node, command) -> f.storage.create(command, Fixture.EPOCH);
        assertEquals("1-77", f.submit(request).messageId());
    }

    @Test
    void newKeysSkipFullTimeWheels() {
        f.remote(3);
        f.clients.onCreate =
                (node, command) -> {
                    if (!command.ref().twId().equals("3")) {
                        throw Rejections.because(Reason.CAPACITY_EXCEEDED);
                    }
                    return f.storage.create(command, Fixture.EPOCH);
                };
        for (int i = 0; i < 100; i++) {
            try {
                f.submit("fill-" + i);
            } catch (RuntimeException e) {
                // Marks the time wheel as full.
            }
        }
        f.clients.creates.clear();
        for (int i = 0; i < 20; i++) {
            f.submit("key-" + i);
        }
        assertEquals(20, f.clients.creates.size());
    }

    @ParameterizedTest
    @EnumSource(Fault.class)
    void reportsThatTheKeyCannotBeRegistered(Fault fault) {
        f.remote(4);
        f.storage.failNext(Operation.RESERVE, fault, 1);
        Fixture.fails(ErrorCode.STORAGE_UNAVAILABLE, () -> f.submit(KEY));
        assertEquals(List.of(), f.clients.creates);
        assertTrue(f.submit(KEY).created());
    }

    @Test
    void concurrentRequestsCreateOneMessage() throws Exception {
        f.remote(4);
        try (RouterModule second = f.another(f.storage);
                ExecutorService threads = Executors.newVirtualThreadPerTaskExecutor()) {
            List<Future<SubmitResult>> results = new ArrayList<>();
            for (int i = 0; i < 100; i++) {
                RouterModule router = i % 2 == 0 ? f.router : second;
                results.add(
                        threads.submit(() ->
                                router.messageService().submit(Fixture.request(null, 60L, KEY))));
            }
            Set<String> ids = new HashSet<>();
            int created = 0;
            for (Future<SubmitResult> result : results) {
                ids.add(result.get().messageId());
                created += result.get().created() ? 1 : 0;
            }
            assertEquals(1, ids.size());
            assertEquals(1, created);
        }
    }
}

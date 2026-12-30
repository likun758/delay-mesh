// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.router;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.delaymesh.common.ErrorCode;
import com.delaymesh.common.SubmitRequest;
import com.delaymesh.common.SubmitResult;
import com.delaymesh.rpc.LeaderRejectedException.Reason;
import com.delaymesh.spi.MessageRef;
import com.delaymesh.spi.MessageStatus;
import com.delaymesh.spi.storage.CreateCommand;
import com.delaymesh.spi.storage.CreateResult;
import com.delaymesh.spi.storage.IdempotencyRecord;
import com.delaymesh.spi.storage.TimeWheelMeta;
import com.delaymesh.testsupport.InMemoryStoragePlugin.Fault;
import com.delaymesh.testsupport.InMemoryStoragePlugin.Operation;
import java.time.Duration;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

class IdempotentSubmissionTest {
    private static final String KEY_HASH = Sha256.hex(Fixture.KEY);

    private final Fixture fixture = new Fixture().withRemoteTimeWheels("1", "2");
    private final IdempotentSubmission idempotent =
            new IdempotentSubmission(fixture.storage, fixture.selector(), fixture.gateway());

    private SubmitResult submit(SubmitRequest request) {
        return idempotent.submit(
                new SubmissionReader(fixture, fixture.clock).read(request), fixture.deadline());
    }

    private SubmitResult submit() {
        return submit(Fixture.request(Fixture.KEY));
    }

    private void assertFails(ErrorCode code, int creations) {
        Fixture.assertFails(code, this::submit);
        assertEquals(creations, fixture.nodes.creations.size());
    }

    private IdempotencyRecord registered() {
        return fixture.storage.findIdempotency(KEY_HASH).orElseThrow();
    }

    /** Registers the key like an earlier request that got no further. */
    private IdempotencyRecord register(long deliverAt) {
        IdempotencyRecord record =
                new IdempotencyRecord(
                        KEY_HASH, "1-42", deliverAt, fixture.submission(Fixture.KEY).fingerprint());
        return fixture.storage.reserve(record);
    }

    private static CreateResult duplicate(CreateCommand command) {
        return new CreateResult(
                CreateResult.Type.DUPLICATE,
                Fixture.state(command.ref(), MessageStatus.CANCELLED, KEY_HASH));
    }

    @Test
    void registersBeforeItCreates() {
        fixture.nodes.onCreate(command -> {
            assertEquals(command.ref().messageId(), registered().messageId());
            return Fixture.created(command);
        });
        SubmitResult result = submit();
        assertTrue(result.created());
        assertEquals(registered().messageId(), result.messageId());
        assertEquals(KEY_HASH, fixture.nodes.creations.getFirst().idempotencyHash());
    }

    @Test
    void continuesWithWhatIsRegistered() {
        register(Fixture.NOW + 5_000);
        fixture.clock.advance(Duration.ofMinutes(1));
        fixture.nodes.onCreate(Fixture::created);
        SubmitResult result = submit();
        assertEquals("1-42", result.messageId());
        assertEquals(Fixture.NOW + 5_000, result.deliverAt());
        assertEquals(Fixture.NOW + 5_000, fixture.nodes.creations.getFirst().deliverAt());
    }

    @Test
    void returnsTheExistingMessage() {
        fixture.nodes.onCreate(IdempotentSubmissionTest::duplicate);
        SubmitResult result = submit();
        assertFalse(result.created());
        assertEquals(MessageStatus.CANCELLED, result.status());
    }

    @Test
    void rejectsAnotherRequestWithTheSameKey() {
        fixture.nodes.onCreate(Fixture::created);
        submit();
        Fixture.assertFails(
                ErrorCode.IDEMPOTENCY_KEY_REUSED,
                () -> submit(Fixture.requestAt(Fixture.NOW + 30_000, Fixture.KEY)));
    }

    @Test
    void acceptsAPastTimeOnlyForARepeatedRequest() {
        SubmitRequest request = Fixture.requestAt(Fixture.NOW + 5_000, Fixture.KEY);
        fixture.nodes.onCreate(Fixture::created).onCreate(IdempotentSubmissionTest::duplicate);
        submit(request);
        fixture.clock.advance(Duration.ofMinutes(1));
        assertFalse(submit(request).created());
        Fixture.assertFails(
                ErrorCode.IDEMPOTENCY_KEY_REUSED,
                () -> submit(Fixture.requestAt(Fixture.NOW + 6_000, Fixture.KEY)));
        Fixture.assertFails(
                ErrorCode.INVALID_DELIVER_AT,
                () -> submit(Fixture.requestAt(Fixture.NOW + 5_000, "another")));
    }

    @Test
    void needsNoHashRingForARegisteredKey() {
        register(Fixture.NOW + 5_000);
        fixture.withRemoteTimeWheels();
        fixture.nodes.onCreate(Fixture::created);
        assertEquals("1-42", submit().messageId());
        Fixture.assertFails(ErrorCode.LEADER_UNAVAILABLE, () -> submit(Fixture.request("another")));
        assertTrue(fixture.storage.findIdempotency(Sha256.hex("another")).isEmpty());
    }

    @Test
    void replacesAnIdThatCannotBeUsed() {
        IdempotencyRecord before = register(Fixture.NOW + 5_000);
        fixture.nodes
                .onCreate(TestNodes.reject(Reason.CLOSED))
                .onCreate(Fixture::conflict)
                .onCreate(Fixture::created);
        SubmitResult result = submit();
        assertNotEquals(before.messageId(), result.messageId());
        assertEquals(registered().messageId(), result.messageId());
        assertEquals(Fixture.NOW + 5_000, result.deliverAt());
        assertEquals("2", fixture.nodes.creations.get(1).ref().twId());
    }

    @Test
    void createsAtMostThreeTimes() {
        for (int i = 0; i < 3; i++) {
            fixture.nodes.onCreate(Fixture::conflict);
        }
        assertFails(ErrorCode.LEADER_UNAVAILABLE, 3);
    }

    @Test
    void usesWhatAnotherRequestHasRegisteredMeanwhile() {
        fixture.nodes
                .onCreate(command -> {
                    IdempotencyRecord current = registered();
                    assertTrue(
                            fixture.storage.replace(
                                    current,
                                    new IdempotencyRecord(
                                            KEY_HASH,
                                            "2-99",
                                            current.deliverAt(),
                                            current.fingerprint())));
                    return Fixture.conflict(command);
                })
                .onCreate(Fixture::created);
        assertEquals("2-99", submit().messageId());
    }

    @Test
    void createsAnOldMessageNow() {
        register(Fixture.NOW + 5_000);
        fixture.clock.advance(Duration.ofDays(6).plusSeconds(6));
        fixture.nodes.onCreate(Fixture::created);
        SubmitResult result = submit();
        assertNotEquals("1-42", result.messageId());
        assertEquals(fixture.clock.millis(), result.deliverAt());
        assertEquals(result.messageId(), registered().messageId());
    }

    @Test
    void findsAnOldMessage() {
        register(Fixture.NOW + 30_000);
        fixture.lead("1");
        fixture.storage.create(
                Fixture.command(MessageRef.of("1", 42), KEY_HASH), TestTimeWheel.EPOCH);
        fixture.clock.advance(Duration.ofDays(6).plusSeconds(31));
        SubmitResult result = submit();
        assertFalse(result.created());
        assertEquals("1-42", result.messageId());
        assertEquals(0, fixture.nodes.creations.size());
    }

    @ParameterizedTest
    @CsvSource({
        "CAPACITY_EXCEEDED, CAPACITY_EXCEEDED",
        "NOT_LEADER, LEADER_UNAVAILABLE",
        "DELETING, LEADER_UNAVAILABLE",
        "RETIRING, LEADER_UNAVAILABLE",
        "STORAGE_UNAVAILABLE, STORAGE_UNAVAILABLE",
        "STORAGE_TIMEOUT, STORAGE_UNAVAILABLE"
    })
    void keepsTheRegisteredIdAfterOtherFailures(Reason reason, ErrorCode expected) {
        IdempotencyRecord before = register(Fixture.NOW + 5_000);
        fixture.nodes.onCreate(TestNodes.reject(reason));
        assertFails(expected, 1);
        assertEquals(before, registered());
        assertEquals(0, fixture.nodes.cancellations.size());
    }

    /** Only the number tells the difference: the storage does not remember deleted time wheels. */
    @Test
    void replacesAnIdWhoseTimeWheelHasBeenDeleted() {
        IdempotencyRecord before = register(Fixture.NOW + 5_000);
        fixture.storage.saveTimeWheel(new TimeWheelMeta("2", "tag"), 3);
        fixture.nodes.onCreate(TestNodes.reject(Reason.NOT_LEADER)).onCreate(Fixture::created);
        SubmitResult result = submit();
        assertTrue(result.created());
        assertNotEquals(before.messageId(), result.messageId());
        assertEquals(Fixture.NOW + 5_000, result.deliverAt());
        assertEquals("2", fixture.nodes.creations.get(1).ref().twId());
    }

    @ParameterizedTest
    @CsvSource({"1, 2", "2, 1"})
    void aTimeWheelWithoutALeaderIsNotAlwaysDeleted(String saved, long nextNumber) {
        IdempotencyRecord before = register(Fixture.NOW + 5_000);
        fixture.storage.saveTimeWheel(new TimeWheelMeta(saved, "tag"), nextNumber);
        fixture.nodes.onCreate(TestNodes.reject(Reason.NOT_LEADER));
        assertFails(ErrorCode.LEADER_UNAVAILABLE, 1);
        assertEquals(before, registered());
    }

    @Test
    void failsWithoutTheStorage() {
        fixture.storage.failNext(Operation.RESERVE, Fault.TIMEOUT_APPLIED, 1);
        assertFails(ErrorCode.STORAGE_UNAVAILABLE, 0);
        fixture.nodes.onCreate(Fixture::created);
        assertTrue(submit().created());
    }

    @Test
    void beginsNoStepAfterTheDeadline() {
        fixture.nodes.onCreate(command -> {
            fixture.nanoTime.advance(Duration.ofSeconds(6));
            return Fixture.conflict(command);
        });
        assertFails(ErrorCode.STORAGE_UNAVAILABLE, 1);
    }
}

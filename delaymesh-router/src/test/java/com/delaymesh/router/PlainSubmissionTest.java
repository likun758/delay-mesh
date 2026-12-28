// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.router;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.delaymesh.common.ErrorCode;
import com.delaymesh.common.SubmitResult;
import com.delaymesh.rpc.LeaderRejectedException.Reason;
import com.delaymesh.spi.MessageRef;
import com.delaymesh.spi.storage.CancelResult;
import com.delaymesh.spi.storage.CreateCommand;
import java.time.Duration;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

class PlainSubmissionTest {
    private final Fixture fixture = new Fixture().withRemoteTimeWheels("1", "2", "3", "4");
    private final List<MessageRef> cancelled = new CopyOnWriteArrayList<>();
    private final CountDownLatch cancellations = new CountDownLatch(1);
    private final BackgroundCancellation cancellation =
            new BackgroundCancellation(
                    ref -> {
                        cancelled.add(ref);
                        cancellations.countDown();
                        return new CancelResult(CancelResult.Type.NOT_FOUND, null);
                    },
                    List.of(Duration.ZERO),
                    10);
    private final PlainSubmission plain =
            new PlainSubmission(fixture.selector(), fixture.gateway(), cancellation);

    @AfterEach
    void close() {
        cancellation.close();
    }

    private SubmitResult submit() {
        return plain.submit(fixture.submission(null), fixture.deadline());
    }

    private void assertFails(ErrorCode code, int creations) {
        Fixture.assertFails(code, this::submit);
        assertEquals(creations, fixture.nodes.creations.size());
    }

    private Set<String> triedTimeWheels() {
        Set<String> twIds = new HashSet<>();
        fixture.nodes.creations.forEach(command -> twIds.add(command.ref().twId()));
        return twIds;
    }

    @Test
    void createsTheMessage() {
        fixture.nodes.onCreate(Fixture::created);
        SubmitResult result = submit();
        CreateCommand command = fixture.nodes.creations.getFirst();
        assertTrue(result.created());
        assertEquals(command.ref().messageId(), result.messageId());
        assertEquals(Fixture.NOW + 30_000, result.deliverAt());
        assertEquals(Fixture.NOW, command.createdAt());
        assertEquals("{\"secret\":\"s3cret\"}", command.sinkConfig());
    }

    @ParameterizedTest
    @EnumSource(names = {"NOT_LEADER", "RETIRING", "DELETING", "CLOSED"})
    void usesAnotherTimeWheelIfNothingWasWritten(Reason reason) {
        fixture.nodes
                .onCreate(TestNodes.reject(reason))
                .onCreate(TestNodes.notReached())
                .onCreate(Fixture::created);
        assertTrue(submit().created());
        assertEquals(3, triedTimeWheels().size());
    }

    @Test
    void usesAnotherIdAfterAConflict() {
        fixture.nodes.onCreate(Fixture::conflict).onCreate(Fixture::created);
        assertTrue(submit().created());
        assertNotEquals(fixture.nodes.creations.get(0).ref(), fixture.nodes.creations.get(1).ref());
    }

    @Test
    void triesThreeTimes() {
        for (int i = 0; i < 3; i++) {
            fixture.nodes.onCreate(TestNodes.notReached());
        }
        assertFails(ErrorCode.LEADER_UNAVAILABLE, 3);
    }

    @Test
    void skipsFullTimeWheelsForAWhile() {
        for (int i = 0; i < 4; i++) {
            fixture.nodes.onCreate(TestNodes.reject(Reason.CAPACITY_EXCEEDED));
        }
        assertFails(ErrorCode.CAPACITY_EXCEEDED, 3);
        assertFails(ErrorCode.CAPACITY_EXCEEDED, 4);
        assertFails(ErrorCode.CAPACITY_EXCEEDED, 4);

        fixture.clock.advance(Duration.ofSeconds(10));
        fixture.nodes.onCreate(Fixture::created);
        assertTrue(submit().created());
    }

    @Test
    void isNotFullIfAnotherTimeWheelHasNoLeader() {
        fixture.nodes
                .onCreate(TestNodes.reject(Reason.CAPACITY_EXCEEDED))
                .onCreate(TestNodes.notReached())
                .onCreate(TestNodes.reject(Reason.CAPACITY_EXCEEDED));
        assertFails(ErrorCode.LEADER_UNAVAILABLE, 3);
    }

    @Test
    void failsWithAnEmptyRing() {
        fixture.withRemoteTimeWheels();
        assertFails(ErrorCode.LEADER_UNAVAILABLE, 0);
    }

    @Test
    void allTimeWheelsUseTheSameStorage() {
        fixture.nodes.onCreate(TestNodes.reject(Reason.STORAGE_UNAVAILABLE));
        assertFails(ErrorCode.STORAGE_UNAVAILABLE, 1);
        assertEquals(List.of(), cancelled);
    }

    @Test
    void cancelsAfterAnUnknownResultInsteadOfRepeating() throws InterruptedException {
        fixture.nodes.onCreate(TestNodes.unknown());
        assertFails(ErrorCode.STORAGE_UNAVAILABLE, 1);
        assertTrue(cancellations.await(10, TimeUnit.SECONDS));
        assertEquals(List.of(fixture.nodes.creations.getFirst().ref()), cancelled);
    }

    @Test
    void usesNoOtherTimeWheelAfterTheDeadline() {
        fixture.nodes.onCreate(command -> {
            fixture.nanoTime.advance(Duration.ofSeconds(6));
            return Fixture.conflict(command);
        });
        assertFails(ErrorCode.LEADER_UNAVAILABLE, 1);
    }
}

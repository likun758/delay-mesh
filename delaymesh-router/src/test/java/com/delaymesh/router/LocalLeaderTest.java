// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.router;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.delaymesh.common.HashRing;
import com.delaymesh.common.Leadership;
import com.delaymesh.common.TimeWheelLifecycle;
import com.delaymesh.rpc.LeaderRejectedException;
import com.delaymesh.rpc.LeaderRejectedException.Reason;
import com.delaymesh.spi.MessageRef;
import com.delaymesh.spi.MessageStatus;
import com.delaymesh.spi.storage.CancelResult;
import com.delaymesh.spi.storage.CreateCommand;
import com.delaymesh.spi.storage.CreateResult;
import com.delaymesh.spi.storage.DeliveryLease;
import com.delaymesh.spi.storage.DeliveryOutcome;
import com.delaymesh.spi.storage.RedeliverResult;
import com.delaymesh.testsupport.InMemoryStoragePlugin.Fault;
import com.delaymesh.testsupport.InMemoryStoragePlugin.Operation;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

class LocalLeaderTest {
    private static final MessageRef REF = MessageRef.of("1", 42);
    private static final CreateCommand PLAIN = Fixture.command(REF, null);
    private static final CreateCommand WITH_KEY = Fixture.command(REF, "hash");
    private static final Map<String, Long> SCHEDULED = Map.of(REF.messageId(), PLAIN.deliverAt());

    private final Fixture fixture = new Fixture();
    private final TestTimeWheel wheel = fixture.lead("1");
    private final LocalLeader leader = fixture.localLeader();

    private static LeaderRejectedException assertRejected(Reason reason, Executable operation) {
        LeaderRejectedException e = assertThrows(LeaderRejectedException.class, operation);
        assertEquals(reason, e.reason());
        return e;
    }

    private void setLifecycle(TimeWheelLifecycle lifecycle) {
        fixture.cluster.setLeader(
                new Leadership("1", Fixture.node("local"), TestTimeWheel.EPOCH, lifecycle));
    }

    @Test
    void createsAndSchedules() {
        assertEquals(CreateResult.Type.CREATED, leader.create(WITH_KEY).type());
        assertEquals(SCHEDULED, wheel.scheduled);

        wheel.scheduled.clear();
        assertEquals(CreateResult.Type.DUPLICATE, leader.create(WITH_KEY).type());
        assertEquals(SCHEDULED, wheel.scheduled);
    }

    @Test
    void schedulesOnlyItsOwnPendingMessages() {
        leader.create(WITH_KEY);
        assertEquals(CancelResult.Type.CANCELLED, leader.cancel(REF).type());
        assertEquals(Map.of(), wheel.scheduled);

        assertEquals(CreateResult.Type.DUPLICATE, leader.create(WITH_KEY).type());
        assertEquals(CreateResult.Type.ID_CONFLICT, leader.create(PLAIN).type());
        assertEquals(Map.of(), wheel.scheduled);
    }

    @Test
    void schedulesAfterAnUnknownResult() {
        fixture.storage.failNext(Operation.CREATE, Fault.TIMEOUT_APPLIED, 1);
        assertRejected(Reason.STORAGE_TIMEOUT, () -> leader.create(PLAIN));
        assertEquals(SCHEDULED, wheel.scheduled);
    }

    @Test
    void unexpectedFailuresAreUnknownResults() {
        CreateCommand tooOld =
                new CreateCommand(REF, "test", "{}", "target", new byte[0], null, 0, 0, null, null);
        assertRejected(Reason.STORAGE_TIMEOUT, () -> leader.create(tooOld));
    }

    @Test
    void schedulesNothingWithoutTheStorage() {
        fixture.storage.failNext(Operation.CREATE, Fault.UNAVAILABLE, 1);
        assertRejected(Reason.STORAGE_UNAVAILABLE, () -> leader.create(PLAIN));
        assertEquals(Map.of(), wheel.scheduled);
    }

    @Test
    void namesTheLeaderItKnows() {
        Leadership known = Fixture.leadership("2", "other", 3);
        fixture.cluster.setLeader(known);
        MessageRef elsewhere = MessageRef.of("2", 42);
        LeaderRejectedException e =
                assertRejected(
                        Reason.NOT_LEADER, () -> leader.create(Fixture.command(elsewhere, null)));
        assertEquals(Optional.of(known), e.leadership());
        assertRejected(Reason.NOT_LEADER, () -> leader.cancel(elsewhere));
    }

    @Test
    void isFencedByANewerEpoch() {
        fixture.storage.takeOver("1", TestTimeWheel.EPOCH + 1);
        assertRejected(Reason.NOT_LEADER, () -> leader.create(PLAIN));
        assertEquals(Map.of(), fixture.timeWheels);
    }

    @Test
    void aClosedTimeWheelIsFencedAsWell() {
        // The storage does not know it.
        fixture.timeWheels.put("2", new TestTimeWheel("2"));
        assertRejected(Reason.CLOSED, () -> leader.cancel(MessageRef.of("2", 42)));
        assertEquals(Map.of("1", wheel), fixture.timeWheels);
    }

    @Test
    void aRetiringTimeWheelAcceptsOnlyRequestsWithAKey() {
        HashRing ring = new HashRing(3, List.of("2"));
        fixture.cluster.setRing(ring);
        setLifecycle(TimeWheelLifecycle.RETIRING);
        assertEquals(
                Optional.of(ring),
                assertRejected(Reason.RETIRING, () -> leader.create(PLAIN)).ring());
        assertEquals(CreateResult.Type.CREATED, leader.create(WITH_KEY).type());
        assertEquals(CancelResult.Type.CANCELLED, leader.cancel(REF).type());
    }

    @Test
    void aTimeWheelBeingDeletedOnlyCancels() {
        leader.create(WITH_KEY);
        setLifecycle(TimeWheelLifecycle.DELETING);
        assertRejected(Reason.DELETING, () -> leader.create(WITH_KEY));
        assertEquals(CancelResult.Type.CANCELLED, leader.cancel(REF).type());
    }

    /**
     * This node is not registered at the moment, but it is still the Leader. It may be about to
     * close the time wheel, so that nobody would deliver the message.
     */
    @Test
    void createsNothingWithoutKnowingTheLifecycle() {
        leader.create(WITH_KEY);
        fixture.cluster.removeLeader("1");
        MessageRef next = MessageRef.of("1", 43);
        LeaderRejectedException e =
                assertRejected(
                        Reason.NOT_LEADER, () -> leader.create(Fixture.command(next, "other")));
        assertFalse(e.maybeExecuted());
        assertRejected(Reason.NOT_LEADER, () -> leader.create(Fixture.command(next, null)));
        assertEquals(Optional.empty(), fixture.storage.findState(next));
        assertEquals(SCHEDULED, wheel.scheduled);
        assertEquals(Map.of("1", wheel), fixture.timeWheels);
        // Harmless: at most, a message is not delivered that nobody wants any more.
        assertEquals(CancelResult.Type.CANCELLED, leader.cancel(REF).type());
    }

    @Test
    void aFullTimeWheelAcceptsOnlyRepeatedRequests() {
        wheel.full = true;
        assertRejected(Reason.CAPACITY_EXCEEDED, () -> leader.create(PLAIN));
        assertRejected(Reason.CAPACITY_EXCEEDED, () -> leader.create(WITH_KEY));

        wheel.full = false;
        leader.create(WITH_KEY);
        wheel.full = true;
        assertEquals(CreateResult.Type.DUPLICATE, leader.create(WITH_KEY).type());
    }

    /** Creates a message whose delivery has failed. */
    private void fail() {
        leader.create(PLAIN);
        fixture.storage
                .claim(REF, new DeliveryLease("a", PLAIN.deliverAt()), TestTimeWheel.EPOCH)
                .orElseThrow();
        assertTrue(
                fixture.storage.complete(
                        new DeliveryOutcome(
                                REF, "a", MessageStatus.FAILED, 1, 2, null, "HTTP_400", null)));
        wheel.scheduled.clear();
    }

    @ParameterizedTest
    @EnumSource(TimeWheelLifecycle.class)
    void redeliversInEveryLifecycle(TimeWheelLifecycle lifecycle) {
        fail();
        setLifecycle(lifecycle);
        assertEquals(RedeliverResult.Type.REDELIVERED, leader.redeliver(REF).type());
        assertEquals(Map.of(REF.messageId(), Fixture.NOW), wheel.scheduled);

        wheel.scheduled.clear();
        assertEquals(RedeliverResult.Type.STATE_CONFLICT, leader.redeliver(REF).type());
        assertEquals(Map.of(), wheel.scheduled);
    }

    @Test
    void schedulesARedeliveryWithAnUnknownResult() {
        fail();
        fixture.clock.advance(Duration.ofMinutes(1));
        fixture.storage.failNext(Operation.REDELIVER, Fault.TIMEOUT_APPLIED, 1);
        assertRejected(Reason.STORAGE_TIMEOUT, () -> leader.redeliver(REF));
        assertEquals(Map.of(REF.messageId(), Fixture.NOW + 60_000), wheel.scheduled);
    }

    @Test
    void rejectsARedeliveryWithoutChangingAnything() {
        fail();
        wheel.full = true;
        assertRejected(Reason.CAPACITY_EXCEEDED, () -> leader.redeliver(REF));
        wheel.full = false;
        fixture.storage.failNext(Operation.REDELIVER, Fault.UNAVAILABLE, 1);
        assertRejected(Reason.STORAGE_UNAVAILABLE, () -> leader.redeliver(REF));
        assertRejected(Reason.NOT_LEADER, () -> leader.redeliver(MessageRef.of("2", 42)));
        assertEquals(Map.of(), wheel.scheduled);
        assertEquals(MessageStatus.FAILED, fixture.storage.findState(REF).orElseThrow().status());
    }
}

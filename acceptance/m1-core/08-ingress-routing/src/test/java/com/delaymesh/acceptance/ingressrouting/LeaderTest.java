// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.ingressrouting;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.delaymesh.common.ErrorCode;
import com.delaymesh.common.HashRing;
import com.delaymesh.common.Leadership;
import com.delaymesh.common.TimeWheelLifecycle;
import com.delaymesh.rpc.LeaderOperations;
import com.delaymesh.rpc.LeaderRejectedException;
import com.delaymesh.rpc.LeaderRejectedException.Reason;
import com.delaymesh.spi.MessageRef;
import com.delaymesh.spi.MessageStatus;
import com.delaymesh.spi.storage.CancelResult;
import com.delaymesh.spi.storage.CreateCommand;
import com.delaymesh.spi.storage.CreateResult;
import com.delaymesh.spi.storage.DeliveryLease;
import com.delaymesh.spi.storage.DeliveryOutcome;
import com.delaymesh.spi.storage.StoragePlugin;
import com.delaymesh.testsupport.InMemoryStoragePlugin.Fault;
import com.delaymesh.testsupport.InMemoryStoragePlugin.Operation;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/** Checks 2, 6 and 7: how an operation gets to the Leader and is executed there, section 4.4. */
class LeaderTest {
    private static final MessageRef REF = MessageRef.of("1", 77);

    private final Intercepted intercepted = new Intercepted();
    private final Fixture f = new Fixture(intercepted::around).local(1);
    private final LeaderOperations leader = f.router.localOperations();
    private Wheels.Wheel wheel;

    @BeforeEach
    void findWheel() {
        wheel = f.wheels.wheels.get("1");
    }

    @AfterEach
    void close() {
        f.close();
    }

    private static CreateCommand command(String idempotencyHash) {
        return new CreateCommand(
                REF,
                "test",
                Fixture.CONFIG,
                "downstream",
                new byte[0],
                null,
                Fixture.NOW,
                Fixture.NOW + 60_000,
                idempotencyHash,
                null);
    }

    private static LeaderRejectedException rejected(Reason reason, Executable action) {
        LeaderRejectedException e = assertThrows(LeaderRejectedException.class, action);
        assertEquals(reason, e.reason());
        return e;
    }

    private void lifecycle(TimeWheelLifecycle lifecycle) {
        f.view.setLeader(Fixture.leadership("1", "node-1", Fixture.EPOCH, lifecycle));
    }

    @Test
    void createsAndSchedules() {
        CreateResult result = leader.create(command(null));
        assertEquals(CreateResult.Type.CREATED, result.type());
        assertEquals(Map.of("1-77", Fixture.NOW + 60_000), wheel.entries);
    }

    @Test
    void rejectsWhatBelongsToAnotherLeader() {
        f.wheels.wheels.clear();
        Leadership known = Fixture.leadership("1", "node-3", 9);
        f.view.setLeader(known);
        for (Executable action :
                List.<Executable>of(() -> leader.create(command(null)), () -> leader.cancel(REF))) {
            assertEquals(known, rejected(Reason.NOT_LEADER, action).leadership().orElseThrow());
        }
        // It is not forwarded again, although the Leader is known.
        assertEquals(List.of(), f.clients.creates);
        assertEquals(List.of(), f.clients.cancels);
        f.view.removeLeader("1");
        assertTrue(rejected(Reason.NOT_LEADER, () -> leader.cancel(REF)).leadership().isEmpty());
    }

    @Test
    void aRetiringTimeWheelOnlyAcceptsKeysThatMayBeRegistered() {
        lifecycle(TimeWheelLifecycle.RETIRING);
        assertEquals(
                f.view.ring(),
                rejected(Reason.RETIRING, () -> leader.create(command(null))).ring().orElseThrow());
        assertEquals(CreateResult.Type.CREATED, leader.create(command("hash")).type());
        assertEquals(CancelResult.Type.CANCELLED, leader.cancel(REF).type());
    }

    @Test
    void aTimeWheelThatIsBeingDeletedOnlyCancels() {
        leader.create(command("hash"));
        lifecycle(TimeWheelLifecycle.DELETING);
        rejected(Reason.DELETING, () -> leader.create(command(null)));
        rejected(Reason.DELETING, () -> leader.create(command("hash")));
        assertEquals(CancelResult.Type.CANCELLED, leader.cancel(REF).type());
    }

    @Test
    void aFullTimeWheelOnlyRepeatsWhatExists() {
        wheel.full = true;
        rejected(Reason.CAPACITY_EXCEEDED, () -> leader.create(command(null)));
        rejected(Reason.CAPACITY_EXCEEDED, () -> leader.create(command("hash")));
        assertTrue(f.storage.findState(REF).isEmpty());
        wheel.full = false;
        leader.create(command("hash"));
        wheel.full = true;
        assertEquals(CreateResult.Type.DUPLICATE, leader.create(command("hash")).type());
    }

    /** The first request was successful, and the message has been delivered in vain since then. */
    @Test
    void anExistingMessageIsScheduledForItsNextAttempt() {
        leader.create(command("hash"));
        DeliveryLease lease = new DeliveryLease("attempt", Fixture.NOW + 120_000);
        f.storage.claim(REF, lease, Fixture.EPOCH).orElseThrow();
        long next = Fixture.NOW + 90_000;
        f.storage.complete(
                new DeliveryOutcome(
                        REF,
                        "attempt",
                        MessageStatus.PENDING,
                        Fixture.NOW,
                        Fixture.NOW,
                        next,
                        "ERROR",
                        null));
        leader.create(command("hash"));
        assertEquals(Map.of("1-77", next), wheel.entries);
    }

    @Test
    void schedulesAnExistingMessageAgainWhileItIsPending() {
        leader.create(command("hash"));
        wheel.entries.clear();
        leader.create(command("hash"));
        assertEquals(Map.of("1-77", Fixture.NOW + 60_000), wheel.entries);

        leader.cancel(REF);
        assertEquals(Map.of(), wheel.entries);
        assertEquals(CreateResult.Type.DUPLICATE, leader.create(command("hash")).type());
        assertEquals(Map.of(), wheel.entries);
    }

    @Test
    void anIdConflictSchedulesNothing() {
        leader.create(command("hash"));
        wheel.entries.clear();
        assertEquals(CreateResult.Type.ID_CONFLICT, leader.create(command("other")).type());
        assertEquals(Map.of(), wheel.entries);
    }

    @ParameterizedTest
    @EnumSource(Fault.class)
    void schedulesAMessageThatMayExist(Fault fault) {
        f.storage.failNext(Operation.CREATE, fault, 1);
        boolean unknown = fault != Fault.UNAVAILABLE;
        LeaderRejectedException e =
                rejected(
                        unknown ? Reason.STORAGE_TIMEOUT : Reason.STORAGE_UNAVAILABLE,
                        () -> leader.create(command(null)));
        assertEquals(unknown, e.maybeExecuted());
        assertEquals(unknown ? Map.of("1-77", Fixture.NOW + 60_000) : Map.of(), wheel.entries);
    }

    @Test
    void anUnexpectedExceptionMeansThatTheResultIsUnknown() {
        Runnable failure =
                () -> {
                    throw new IllegalStateException("unexpected");
                };
        intercepted.beforeNext("create", failure);
        rejected(Reason.STORAGE_TIMEOUT, () -> leader.create(command(null)));
        assertEquals(Map.of("1-77", Fixture.NOW + 60_000), wheel.entries);
        intercepted.beforeNext("cancel", failure);
        rejected(Reason.STORAGE_TIMEOUT, () -> leader.cancel(REF));
    }

    @Test
    void stopsATimeWheelThatHasANewLeader() {
        leader.create(command(null));
        f.storage.takeOver("1", Fixture.EPOCH + 1);
        rejected(Reason.NOT_LEADER, () -> leader.cancel(REF));
        assertEquals(List.of("1@" + Fixture.EPOCH), f.wheels.fenced);
        f.wheels.lead("1", Fixture.EPOCH);
        rejected(Reason.NOT_LEADER, () -> leader.create(command(null)));
        assertEquals(2, f.wheels.fenced.size());
    }

    @Test
    void writesWithTheEpochOfTheTimeWheel() {
        // The view may already know the next Leader, or still the former one.
        f.view.setLeader(Fixture.leadership("1", "node-1", Fixture.EPOCH + 5));
        assertEquals(CreateResult.Type.CREATED, leader.create(command(null)).type());
        f.view.setLeader(Fixture.leadership("1", "node-1", Fixture.EPOCH - 1));
        assertEquals(CancelResult.Type.CANCELLED, leader.cancel(REF).type());
    }

    @Test
    void reportsATimeWheelThatHasBeenDeleted() {
        f.storage.takeOver("1", StoragePlugin.CLOSED_EPOCH);
        rejected(Reason.CLOSED, () -> leader.create(command("hash")));
        f.wheels.lead("1", Fixture.EPOCH);
        rejected(Reason.CLOSED, () -> leader.cancel(REF));
        assertEquals(2, f.wheels.fenced.size());
    }

    @Test
    void asksTheNewLeaderOnce() {
        try (Fixture other = new Fixture().remote(1)) {
            Leadership next = Fixture.leadership("1", "node-3", Fixture.EPOCH + 1);
            other.clients.onCreate =
                    (node, command) -> {
                        if (node.equals("node-2")) {
                            throw Rejections.notLeader(next);
                        }
                        return other.storage.create(command, Fixture.EPOCH);
                    };
            other.submit();
            assertEquals(
                    List.of("node-2", "node-3"),
                    other.clients.creates.stream().map(Clients.Call::node).toList());
            // The same message, because nothing was written.
            assertEquals(
                    1,
                    other.clients.creates.stream().map(Clients.Call::messageId).distinct().count());
            assertEquals(next, other.view.leaderOf("1").orElseThrow());
        }
    }

    /** What the node knows already is of no use, or it would ask the same Leader again. */
    @Test
    void doesNotAskAnOldLeader() {
        try (Fixture other = new Fixture().remote(1)) {
            long epoch = other.view.leaderOf("1").orElseThrow().epoch();
            other.clients.onCreate =
                    (node, command) -> {
                        throw Rejections.notLeader(Fixture.leadership("1", "node-3", epoch));
                    };
            Fixture.fails(ErrorCode.LEADER_UNAVAILABLE, () -> other.submit("key"));
            assertEquals(1, other.clients.creates.size());
        }
    }

    /** Time wheel 1 has a new Leader, but this node still believes to lead it. */
    private Fixture replaced() {
        Fixture other = new Fixture().local(2);
        other.view.setLeader(Fixture.leadership("2", "node-2", Fixture.EPOCH));
        other.view.setRing(new HashRing(2, List.of("1", "2")));
        other.storage.takeOver("1", Fixture.EPOCH + 1);
        return other;
    }

    private static CreateCommand forTheFirst(CreateCommand command) {
        assertEquals("1", command.ref().twId());
        return command;
    }

    /** Without ETCD, nobody tells a former Leader who has replaced it. */
    @Test
    void aFormerLeaderAsksAnotherNode() {
        try (Fixture other = replaced()) {
            Leadership next = Fixture.leadership("1", "node-3", Fixture.EPOCH + 1);
            other.clients.onCreate =
                    (node, command) -> {
                        if (node.equals("node-2")) {
                            throw Rejections.notLeader(next);
                        }
                        return other.storage.create(forTheFirst(command), Fixture.EPOCH + 1);
                    };
            other.clients.onCancel = (node, ref) -> other.storage.cancel(ref, Fixture.EPOCH + 1);
            String id = other.submit(keyOfTheFirst(other)).messageId();
            assertEquals(
                    List.of("node-2", "node-3"),
                    other.clients.creates.stream().map(Clients.Call::node).toList());
            assertEquals(next, other.view.leaderOf("1").orElseThrow());
            // It is known now.
            other.router.messageService().cancel(id);
            assertEquals(
                    List.of("node-3"),
                    other.clients.cancels.stream().map(Clients.Call::node).toList());
        }
    }

    @Test
    void theOtherNodeMayBeTheNewLeader() {
        try (Fixture other = replaced()) {
            other.clients.onCreate =
                    (node, command) ->
                            other.storage.create(forTheFirst(command), Fixture.EPOCH + 1);
            other.submit(keyOfTheFirst(other));
            assertEquals(1, other.clients.creates.size());
        }
    }

    @Test
    void asksOnlyOneOtherNode() {
        try (Fixture other = replaced()) {
            other.view.setLeader(Fixture.leadership("3", "node-3", Fixture.EPOCH));
            other.view.setRing(new HashRing(3, List.of("1", "2", "3")));
            other.clients.onCreate =
                    (node, command) -> {
                        throw Rejections.notLeader(null);
                    };
            Fixture.fails(ErrorCode.LEADER_UNAVAILABLE, () -> other.submit(keyOfTheFirst(other)));
            assertEquals(1, other.clients.creates.size());
            // The other time wheels now belong to this node as well, so that nobody is left to ask.
            other.view.setLeader(Fixture.leadership("2", "node-1", Fixture.EPOCH));
            other.view.setLeader(Fixture.leadership("3", "node-1", Fixture.EPOCH));
            Fixture.fails(ErrorCode.LEADER_UNAVAILABLE, () -> other.submit(keyOfTheFirst(other)));
            assertEquals(1, other.clients.creates.size());
        }
    }

    @Test
    void aFormerLeaderAsksAnotherNodeToCancel() {
        try (Fixture other = replaced()) {
            other.storage.create(command(null), Fixture.EPOCH + 1);
            other.clients.onCancel =
                    (node, ref) -> {
                        if (node.equals("node-2")) {
                            throw Rejections.notLeader(
                                    Fixture.leadership("1", "node-3", Fixture.EPOCH + 1));
                        }
                        return other.storage.cancel(ref, Fixture.EPOCH + 1);
                    };
            other.router.messageService().cancel(REF.messageId());
            assertEquals(
                    List.of("node-2", "node-3"),
                    other.clients.cancels.stream().map(Clients.Call::node).toList());
            assertEquals(
                    MessageStatus.CANCELLED, other.storage.findState(REF).orElseThrow().status());
        }
    }

    /** Two former Leaders must not send a request back and forth. */
    @Test
    void doesNotAskAnotherNodeForSomebodyElse() {
        try (Fixture other = replaced()) {
            LeaderOperations operations = other.router.localOperations();
            rejected(Reason.NOT_LEADER, () -> operations.create(command(null)));
            rejected(Reason.NOT_LEADER, () -> operations.cancel(REF));
            assertEquals(List.of(), other.clients.creates);
            assertEquals(List.of(), other.clients.cancels);
        }
    }

    @Test
    void theOtherNodeMayNameThisOne() {
        try (Fixture other = replaced()) {
            other.clients.onCreate =
                    (node, command) -> {
                        long epoch = Fixture.EPOCH + 1 + other.clients.creates.size();
                        throw Rejections.notLeader(Fixture.leadership("1", "node-1", epoch));
                    };
            Fixture.fails(ErrorCode.LEADER_UNAVAILABLE, () -> other.submit(keyOfTheFirst(other)));
            assertEquals(1, other.clients.creates.size());
        }
    }

    @Test
    void doesNotFollowOneLeaderAfterTheOther() {
        try (Fixture other = replaced()) {
            other.clients.onCreate =
                    (node, command) -> {
                        long epoch = Fixture.EPOCH + 1 + other.clients.creates.size();
                        throw Rejections.notLeader(Fixture.leadership("1", "node-" + epoch, epoch));
                    };
            Fixture.fails(ErrorCode.LEADER_UNAVAILABLE, () -> other.submit(keyOfTheFirst(other)));
            assertEquals(2, other.clients.creates.size());
        }
    }

    /** Another time wheel could store the message a second time. */
    @Test
    void theOtherNodeMayNotAnswer() {
        try (Fixture other = replaced()) {
            other.clients.onCreate =
                    (node, command) -> {
                        throw Rejections.noAnswer();
                    };
            boolean asked = false;
            // Without a key, the message belongs to either of the two time wheels.
            for (int i = 0; i < 40 && !asked; i++) {
                other.clients.creates.clear();
                Fixture.fails(ErrorCode.STORAGE_UNAVAILABLE, other::submit);
                assertEquals(1, other.clients.creates.size());
                asked = other.clients.creates.getFirst().twId().equals("1");
            }
            assertTrue(asked);
        }
    }

    /** Returns a key for which the message is already registered in time wheel 1. */
    private static String keyOfTheFirst(Fixture other) {
        String key = "key-1";
        String hash = Fixture.sha256(key);
        if (other.storage.findIdempotency(hash).isEmpty()) {
            try (Fixture same = new Fixture().remote(1)) {
                same.submit(key);
                other.storage.reserve(same.storage.findIdempotency(hash).orElseThrow());
            }
        }
        return key;
    }

    @Test
    void doesNotAskForever() {
        try (Fixture other = new Fixture().remote(1)) {
            other.clients.onCreate =
                    (node, command) -> {
                        int epoch = 10 + other.clients.creates.size();
                        throw Rejections.notLeader(Fixture.leadership("1", "node-" + epoch, epoch));
                    };
            Fixture.fails(ErrorCode.LEADER_UNAVAILABLE, () -> other.submit("key"));
            assertEquals(2, other.clients.creates.size());

            Leadership same = other.view.leaderOf("1").orElseThrow();
            other.clients.creates.clear();
            other.clients.onCreate =
                    (node, command) -> {
                        throw Rejections.notLeader(same);
                    };
            Fixture.fails(ErrorCode.LEADER_UNAVAILABLE, () -> other.submit("key"));
            assertEquals(1, other.clients.creates.size());
        }
    }
}

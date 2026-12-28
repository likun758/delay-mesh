// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.router;

import static com.delaymesh.router.Fixture.leadership;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.delaymesh.common.HashRing;
import com.delaymesh.common.Leadership;
import com.delaymesh.router.HandoverException.Failure;
import com.delaymesh.rpc.LeaderRejectedException;
import com.delaymesh.rpc.LeaderRejectedException.Reason;
import com.delaymesh.spi.MessageRef;
import com.delaymesh.spi.storage.CreateResult;
import java.time.Duration;
import java.util.List;
import org.junit.jupiter.api.Test;

class LeaderGatewayTest {
    private static final MessageRef REF = MessageRef.of("1", 42);

    private final Fixture fixture = new Fixture().withRemoteTimeWheels("1", "2", "3");
    private final LeaderGateway gateway = fixture.gateway();

    private CreateResult create() {
        return gateway.create(Fixture.command(REF, null), fixture.deadline());
    }

    private void assertFails(Failure expected, String... calledNodes) {
        assertEquals(expected, assertThrows(HandoverException.class, this::create).failure());
        assertEquals(List.of(calledNodes), fixture.nodes.calls);
    }

    private static LeaderRejectedException notLeader(Leadership known) {
        return new LeaderRejectedException(Reason.NOT_LEADER, known, null);
    }

    @Test
    void failsWithoutALeader() {
        fixture.cluster.removeLeader("1");
        assertFails(Failure.NO_LEADER);
    }

    @Test
    void executesLocallyAsTheLeader() {
        fixture.lead("1");
        assertEquals(CreateResult.Type.CREATED, create().type());
        assertEquals(List.of(), fixture.nodes.calls);
    }

    @Test
    void convertsFailedCalls() {
        fixture.nodes.onCreate(TestNodes.notReached());
        assertFails(Failure.NO_LEADER, "other");
        fixture.nodes.onCreate(TestNodes.unknown());
        assertFails(Failure.UNKNOWN, "other", "other");
        fixture.nodes.onCreate(TestNodes.reject(Reason.STORAGE_TIMEOUT));
        assertFails(Failure.UNKNOWN, "other", "other", "other");
    }

    @Test
    void followsANewerLeaderOnce() {
        fixture.nodes
                .onCreate(TestNodes.fail(notLeader(leadership("1", "second", 8))))
                .onCreate(TestNodes.fail(notLeader(leadership("1", "third", 9))));
        assertFails(Failure.NO_LEADER, "other", "second");
        assertEquals("third", fixture.cluster.leaderOf("1").orElseThrow().leader().nodeId());
    }

    @Test
    void doesNotRepeatForALeaderThatIsNotNewer() {
        fixture.nodes.onCreate(TestNodes.fail(notLeader(leadership("1", "second", 7))));
        assertFails(Failure.NO_LEADER, "other");
    }

    @Test
    void learnsTheHashRingOfARetiringTimeWheel() {
        HashRing ring = new HashRing(9, List.of("2", "3"));
        fixture.nodes.onCreate(
                TestNodes.fail(new LeaderRejectedException(Reason.RETIRING, null, ring)));
        assertFails(Failure.RETIRING, "other");
        assertEquals(ring, fixture.cluster.ring());
    }

    @Test
    void asksAnotherNodeAfterLosingATimeWheelUnnoticed() {
        fixture.cluster.setLeader(leadership("1", "local", 7));
        fixture.cluster.removeLeader("2");
        fixture.cluster.setLeader(leadership("3", "third", 7));
        fixture.nodes
                .onCreate(TestNodes.fail(notLeader(leadership("1", "second", 8))))
                .onCreate(Fixture::created);
        assertEquals(CreateResult.Type.CREATED, create().type());
        assertEquals(List.of("third", "second"), fixture.nodes.calls);
    }

    @Test
    void theOtherNodeMayBeTheNewLeader() {
        fixture.cluster.setLeader(leadership("1", "local", 7));
        fixture.nodes.onCreate(Fixture::created);
        assertEquals(CreateResult.Type.CREATED, create().type());
        assertEquals(List.of("other"), fixture.nodes.calls);
    }

    @Test
    void asksOnlyOneOtherNode() {
        fixture.cluster.setLeader(leadership("1", "local", 7));
        fixture.nodes.onCreate(TestNodes.fail(notLeader(leadership("1", "local", 8))));
        assertFails(Failure.NO_LEADER, "other");
    }

    @Test
    void failsIfNoOtherNodeIsKnown() {
        for (String twId : List.of("1", "2", "3")) {
            fixture.cluster.setLeader(leadership(twId, "local", 7));
        }
        assertFails(Failure.NO_LEADER);
    }

    @Test
    void beginsNoCallAfterTheDeadline() {
        fixture.nodes.onCreate(command -> {
            fixture.nanoTime.advance(Duration.ofSeconds(6));
            throw notLeader(leadership("1", "second", 8));
        });
        assertFails(Failure.NO_LEADER, "other");
    }
}

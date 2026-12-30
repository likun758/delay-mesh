// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.internalgrpc;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.delaymesh.common.HashRing;
import com.delaymesh.common.Leadership;
import com.delaymesh.common.NodeEndpoint;
import com.delaymesh.common.TimeWheelLifecycle;
import com.delaymesh.rpc.LeaderClients;
import com.delaymesh.rpc.LeaderOperations;
import com.delaymesh.rpc.LeaderRejectedException;
import com.delaymesh.rpc.RpcServer;
import com.delaymesh.spi.MessageRef;
import com.delaymesh.spi.MessageStatus;
import com.delaymesh.spi.storage.CancelResult;
import com.delaymesh.spi.storage.CreateCommand;
import com.delaymesh.spi.storage.CreateResult;
import com.delaymesh.spi.storage.MessageState;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.Random;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;

/** Checks 1 and 3: what arrives on the other side is what was sent. */
class ConversionTest {
    private static final Leader LEADER = new Leader();
    private static RpcServer server;
    private static LeaderClients clients;
    private static LeaderOperations remote;

    @BeforeAll
    static void start() throws IOException {
        server = RpcServer.create(Ports.free(), LEADER);
        server.start();
        clients = LeaderClients.create();
        remote = clients.forNode(new NodeEndpoint("node-1", "127.0.0.1", server.port()));
    }

    @AfterAll
    static void stop() {
        server.close();
        clients.close();
    }

    static Stream<CreateCommand> commands() {
        MessageRef ref = MessageRef.of("999999999", Long.MAX_VALUE);
        byte[] large = new byte[64 * 1024];
        new Random(1).nextBytes(large);
        return Stream.of(
                new CreateCommand(
                        ref,
                        "http",
                        "{\"url\":\"\u4f60\"}",
                        "d",
                        large,
                        "tag",
                        1,
                        2,
                        "hash",
                        "trace"),
                new CreateCommand(ref, "http", "{}", "d", new byte[0], null, 1, 2, null, null),
                new CreateCommand(ref, "http", "{}", "d", new byte[] {0}, "", 1, 2, "", ""),
                new CreateCommand(ref, "http", "{}", "d", new byte[] {-1}, "t", 1, 2, null, null),
                new CreateCommand(ref, "http", "{}", "d", new byte[] {1}, null, 1, 2, "h", null),
                new CreateCommand(ref, "http", "{}", "d", new byte[] {1}, null, 1, 2, null, "t"));
    }

    @ParameterizedTest
    @MethodSource("commands")
    void aCommandArrivesUnchanged(CreateCommand sent) {
        AtomicReference<CreateCommand> received = new AtomicReference<>();
        LEADER.create =
                command -> {
                    received.set(command);
                    return new CreateResult(CreateResult.Type.CREATED, null);
                };
        remote.create(sent);
        CreateCommand found = received.get();
        assertArrayEquals(sent.payload(), found.payload());
        assertEquals(withPayload(sent, null), withPayload(found, null));
    }

    private static CreateCommand withPayload(CreateCommand c, byte[] payload) {
        return new CreateCommand(
                c.ref(),
                c.sinkType(),
                c.sinkConfig(),
                c.destination(),
                payload,
                c.businessTag(),
                c.createdAt(),
                c.deliverAt(),
                c.idempotencyHash(),
                c.traceParent());
    }

    static Stream<MessageState> states() {
        List<MessageState> states = new ArrayList<>();
        for (MessageStatus status : MessageStatus.values()) {
            states.add(state(status, null, null, null, null, null));
        }
        MessageStatus failed = MessageStatus.FAILED;
        states.add(state(failed, "tag", 5L, "HTTP_503: down", "hash", "trace"));
        states.add(state(failed, "", 0L, "", "", ""));
        states.add(state(failed, "tag", null, null, null, null));
        states.add(state(failed, null, 5L, null, null, null));
        states.add(state(failed, null, null, "HTTP_503", null, null));
        states.add(state(failed, null, null, null, "hash", null));
        states.add(state(failed, null, null, null, null, "trace"));
        // A new message has neither attempts nor retries.
        states.add(
                new MessageState(
                        MessageRef.of("7", 8),
                        MessageStatus.PENDING,
                        "http",
                        "d",
                        null,
                        1,
                        2,
                        2,
                        null,
                        0,
                        null,
                        0,
                        null,
                        null,
                        null,
                        null,
                        null));
        return states.stream();
    }

    private static MessageState state(
            MessageStatus status,
            String tag,
            Long deliveredAt,
            String error,
            String hash,
            String trace) {
        return new MessageState(
                MessageRef.of("7", 8),
                status,
                "http",
                "d",
                tag,
                1,
                2,
                3,
                deliveredAt,
                4,
                error,
                6,
                "attempt",
                9L,
                10L,
                hash,
                trace);
    }

    /** What only the Leader uses is not transferred. */
    private static MessageState transferred(MessageState s) {
        return new MessageState(
                s.ref(),
                s.status(),
                s.sinkType(),
                s.destination(),
                s.businessTag(),
                s.createdAt(),
                s.deliverAt(),
                s.nextAttemptAt(),
                s.deliveredAt(),
                s.retryCount(),
                s.lastError(),
                s.attempt(),
                null,
                null,
                null,
                s.idempotencyHash(),
                s.traceParent());
    }

    @ParameterizedTest
    @MethodSource("states")
    void aStateArrivesUnchanged(MessageState state) {
        LEADER.create = command -> new CreateResult(CreateResult.Type.DUPLICATE, state);
        CreateResult created = remote.create(Leader.command(1));
        assertEquals(new CreateResult(CreateResult.Type.DUPLICATE, transferred(state)), created);
        LEADER.cancel = ref -> new CancelResult(CancelResult.Type.STATE_CONFLICT, state);
        CancelResult cancelled = remote.cancel(MessageRef.of("7", 8));
        assertEquals(
                new CancelResult(CancelResult.Type.STATE_CONFLICT, transferred(state)), cancelled);
    }

    @ParameterizedTest
    @EnumSource
    void aResultOfCreateArrivesUnchanged(CreateResult.Type type) {
        LEADER.create = command -> new CreateResult(type, null);
        assertEquals(new CreateResult(type, null), remote.create(Leader.command(1)));
    }

    @ParameterizedTest
    @EnumSource
    void aResultOfCancelArrivesUnchanged(CancelResult.Type type) {
        AtomicReference<MessageRef> received = new AtomicReference<>();
        LEADER.cancel =
                ref -> {
                    received.set(ref);
                    return new CancelResult(type, null);
                };
        MessageRef ref = MessageRef.of("7", 9);
        assertEquals(new CancelResult(type, null), remote.cancel(ref));
        assertEquals(ref, received.get());
    }

    @ParameterizedTest
    @EnumSource
    void aRejectionArrivesUnchanged(LeaderRejectedException.Reason reason) {
        for (TimeWheelLifecycle lifecycle : TimeWheelLifecycle.values()) {
            Leadership leadership =
                    new Leadership(
                            "7", new NodeEndpoint("node-2", "10.0.0.2", 9090), 12, lifecycle);
            assertRejected(reason, leadership, new HashRing(3, List.of("1", "7")));
        }
        assertRejected(reason, null, null);
        assertRejected(reason, null, new HashRing(0, List.of()));
    }

    private static void assertRejected(
            LeaderRejectedException.Reason reason, Leadership leadership, HashRing ring) {
        LEADER.create =
                command -> {
                    throw new LeaderRejectedException(reason, leadership, ring);
                };
        LEADER.cancel =
                ref -> {
                    throw new LeaderRejectedException(reason, leadership, ring);
                };
        for (LeaderRejectedException found :
                List.of(
                        assertThrows(
                                LeaderRejectedException.class,
                                () -> remote.create(Leader.command(1))),
                        assertThrows(
                                LeaderRejectedException.class,
                                () -> remote.cancel(MessageRef.of("7", 1))))) {
            assertEquals(reason, found.reason());
            assertEquals(Optional.ofNullable(leadership), found.leadership());
            assertEquals(Optional.ofNullable(ring), found.ring());
            assertEquals(
                    reason == LeaderRejectedException.Reason.STORAGE_TIMEOUT,
                    found.maybeExecuted());
        }
    }

    @Test
    void operationsRunInVirtualThreads() {
        AtomicReference<Boolean> virtual = new AtomicReference<>();
        LEADER.create =
                command -> {
                    virtual.set(Thread.currentThread().isVirtual());
                    return new CreateResult(CreateResult.Type.CREATED, null);
                };
        assertNull(remote.create(Leader.command(1)).state());
        assertNotNull(virtual.get());
        assertEquals(true, virtual.get());
    }
}

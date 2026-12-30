// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.balancing;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.delaymesh.common.DelayMeshException;
import com.delaymesh.common.ErrorCode;
import com.delaymesh.common.HashRing;
import com.delaymesh.common.Leadership;
import com.delaymesh.common.LocalNode;
import com.delaymesh.common.NodeEndpoint;
import com.delaymesh.common.PreparedSink;
import com.delaymesh.common.SubmitRequest;
import com.delaymesh.common.SubmitResult;
import com.delaymesh.common.TimeWheel;
import com.delaymesh.common.TimeWheelLifecycle;
import com.delaymesh.common.TimeWheelRegistry;
import com.delaymesh.router.RouterModule;
import com.delaymesh.rpc.LeaderClients;
import com.delaymesh.rpc.LeaderOperations;
import com.delaymesh.rpc.LeaderRejectedException;
import com.delaymesh.spi.DeliveryRequest;
import com.delaymesh.spi.DeliveryResult;
import com.delaymesh.spi.MessageRef;
import com.delaymesh.spi.PluginContext;
import com.delaymesh.spi.storage.CancelResult;
import com.delaymesh.spi.storage.CreateCommand;
import com.delaymesh.spi.storage.CreateResult;
import com.delaymesh.spi.storage.RedeliverResult;
import com.delaymesh.spi.storage.StoragePlugin;
import com.delaymesh.spi.storage.TimeWheelMeta;
import com.delaymesh.testsupport.FixedClusterView;
import com.delaymesh.testsupport.InMemoryStoragePlugin;
import java.time.Clock;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** Section 4.6 of the spec: an idempotency key whose time wheel is deleted can be used again. */
class DeletedTimeWheelTest {
    private static final long EPOCH = 3;

    private final StoragePlugin storage = new InMemoryStoragePlugin();
    private final FixedClusterView view =
            new FixedClusterView(
                    new LocalNode(new NodeEndpoint("a", "10.0.0.1", 9000), "0123456789abcdef", 1));
    private RouterModule router;

    @BeforeEach
    void start() {
        storage.init(
                new PluginContext() {
                    @Override
                    public String clusterName() {
                        return "test";
                    }

                    @Override
                    public Map<String, String> config() {
                        return Map.of();
                    }

                    @Override
                    public Clock clock() {
                        return Clock.systemUTC();
                    }
                });
        router =
                RouterModule.create(
                        storage,
                        (type, config) -> new Sink(),
                        view,
                        new NoTimeWheels(),
                        new OtherNode(),
                        new Metrics(),
                        Clock.systemUTC());
        storage.saveTimeWheel(new TimeWheelMeta("1", "tw1-0"), 2);
        view.setRing(new HashRing(1, List.of("1")));
    }

    @AfterEach
    void close() {
        router.close();
        storage.close();
    }

    private SubmitResult submit() {
        return router.messageService()
                .submit(
                        new SubmitRequest(
                                null, 60L, "test", "{}", new byte[] {1}, null, "key", null));
    }

    private void fails() {
        DelayMeshException e = assertThrows(DelayMeshException.class, this::submit);
        assertEquals(ErrorCode.LEADER_UNAVAILABLE, e.code());
    }

    /** Time wheel 2 takes the place of the first one, which has no Leader. */
    private void replaceTheFirst() {
        storage.saveTimeWheel(new TimeWheelMeta("2", "tw2-0"), 3);
        storage.takeOver("2", EPOCH);
        view.setLeader(
                new Leadership(
                        "2",
                        new NodeEndpoint("b", "10.0.0.2", 9000),
                        EPOCH,
                        TimeWheelLifecycle.ACTIVE));
        view.setRing(new HashRing(2, List.of("2")));
    }

    /** The view of this node is old, and the other one does not lead the time wheel any more. */
    @Test
    void aFormerLeaderIsNoLeader() {
        fails();
        replaceTheFirst();
        storage.takeOver("1", StoragePlugin.CLOSED_EPOCH);
        storage.deleteTimeWheel("1");
        view.setLeader(
                new Leadership(
                        "1",
                        new NodeEndpoint("b", "10.0.0.2", 9000),
                        EPOCH,
                        TimeWheelLifecycle.RETIRING));
        SubmitResult result = submit();
        assertTrue(result.created());
        assertEquals("2", MessageRef.parse(result.messageId()).twId());
    }

    @Test
    void aKeyIsMovedAwayFromADeletedTimeWheel() {
        // The key is recorded, but there is nobody who could create the message.
        fails();
        replaceTheFirst();
        storage.takeOver("1", StoragePlugin.CLOSED_EPOCH);
        storage.deleteTimeWheel("1");
        SubmitResult result = submit();
        assertTrue(result.created());
        assertEquals("2", MessageRef.parse(result.messageId()).twId());
        SubmitResult repeated = submit();
        assertEquals(result.messageId(), repeated.messageId());
        assertEquals(false, repeated.created());
    }

    /** It may have a Leader again soon, and the message may exist. */
    @Test
    void aKeyStaysWithATimeWheelThatHasNoLeaderForNow() {
        fails();
        replaceTheFirst();
        fails();
        view.setLeader(
                new Leadership(
                        "1",
                        new NodeEndpoint("b", "10.0.0.2", 9000),
                        EPOCH,
                        TimeWheelLifecycle.RETIRING));
        storage.takeOver("1", EPOCH);
        SubmitResult result = submit();
        assertEquals("1", MessageRef.parse(result.messageId()).twId());
        assertEquals(result.messageId(), submit().messageId());
    }

    private final class OtherNode implements LeaderClients {
        // Belongs to the interface since iteration 14.
        public List<String> shrink(NodeEndpoint controller, int nodeCount) {
            throw new UnsupportedOperationException();
        }

        @Override
        public LeaderOperations forNode(NodeEndpoint endpoint) {
            return new LeaderOperations() {
                // Belongs to the interface since iteration 14.
                public RedeliverResult redeliver(MessageRef ref) {
                    throw new UnsupportedOperationException();
                }

                @Override
                public CreateResult create(CreateCommand command) {
                    if (storage.loadMeta().timeWheels().stream()
                            .noneMatch(wheel -> wheel.twId().equals(command.ref().twId()))) {
                        throw new LeaderRejectedException(
                                LeaderRejectedException.Reason.NOT_LEADER, null, null);
                    }
                    return storage.create(command, EPOCH);
                }

                @Override
                public CancelResult cancel(MessageRef ref) {
                    return storage.cancel(ref, EPOCH);
                }
            };
        }

        @Override
        public void close() {}
    }

    private static final class NoTimeWheels implements TimeWheelRegistry {
        @Override
        public Optional<TimeWheel> find(String twId) {
            return Optional.empty();
        }

        @Override
        public Collection<TimeWheel> all() {
            return List.of();
        }

        @Override
        public void fence(String twId, long epoch) {}
    }

    private static final class Sink implements PreparedSink {
        @Override
        public String destination() {
            return "downstream";
        }

        @Override
        public DeliveryResult deliver(DeliveryRequest request) {
            throw new AssertionError("must not deliver");
        }
    }
}

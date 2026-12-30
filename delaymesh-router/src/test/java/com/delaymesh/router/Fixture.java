// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.router;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.delaymesh.common.DelayMeshException;
import com.delaymesh.common.ErrorCode;
import com.delaymesh.common.HashRing;
import com.delaymesh.common.Leadership;
import com.delaymesh.common.LocalNode;
import com.delaymesh.common.NodeEndpoint;
import com.delaymesh.common.PreparedSink;
import com.delaymesh.common.SinkRegistry;
import com.delaymesh.common.SubmitRequest;
import com.delaymesh.common.TimeWheel;
import com.delaymesh.common.TimeWheelLifecycle;
import com.delaymesh.common.TimeWheelRegistry;
import com.delaymesh.common.UnsupportedSinkException;
import com.delaymesh.spi.DeliveryRequest;
import com.delaymesh.spi.DeliveryResult;
import com.delaymesh.spi.InvalidConfigException;
import com.delaymesh.spi.MessageRef;
import com.delaymesh.spi.MessageStatus;
import com.delaymesh.spi.PluginContext;
import com.delaymesh.spi.storage.CreateCommand;
import com.delaymesh.spi.storage.CreateResult;
import com.delaymesh.spi.storage.MessageState;
import com.delaymesh.spi.storage.TimeWheelMeta;
import com.delaymesh.testsupport.FixedClusterView;
import com.delaymesh.testsupport.InMemoryStoragePlugin;
import com.delaymesh.testsupport.MutableClock;
import java.time.Clock;
import java.time.Instant;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.junit.jupiter.api.function.Executable;

/** This node, called {@code local}, in a cluster with simulated other nodes. */
final class Fixture implements TimeWheelRegistry, SinkRegistry {
    static final long NOW = Instant.parse("2026-06-01T00:00:00Z").toEpochMilli();
    static final String KEY = "order-1";

    final MutableClock clock = new MutableClock(Instant.ofEpochMilli(NOW));
    final ManualNanoTime nanoTime = new ManualNanoTime();
    final InMemoryStoragePlugin storage = new InMemoryStoragePlugin();
    final TestNodes nodes = new TestNodes();
    final FixedClusterView cluster =
            new FixedClusterView(new LocalNode(node("local"), "instance", 5));
    final Map<String, TestTimeWheel> timeWheels = new HashMap<>();

    /** What {@link #prepare} throws. */
    Exception sinkFailure;

    Fixture() {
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
                        return clock;
                    }
                });
    }

    static NodeEndpoint node(String nodeId) {
        return new NodeEndpoint(nodeId, "host-of-" + nodeId, 9080);
    }

    static Leadership leadership(String twId, String nodeId, long epoch) {
        return new Leadership(twId, node(nodeId), epoch, TimeWheelLifecycle.ACTIVE);
    }

    /** Puts time wheels on the hash ring that are led by the node {@code other}. */
    Fixture withRemoteTimeWheels(String... twIds) {
        cluster.setRing(new HashRing(cluster.ring().version() + 1, List.of(twIds)));
        for (String twId : twIds) {
            cluster.setLeader(leadership(twId, "other", TestTimeWheel.EPOCH));
        }
        return this;
    }

    /** Makes this node the Leader of a time wheel. */
    TestTimeWheel lead(String twId) {
        TestTimeWheel wheel = new TestTimeWheel(twId);
        timeWheels.put(twId, wheel);
        storage.saveTimeWheel(new TimeWheelMeta(twId, "tag"), 100);
        storage.takeOver(twId, TestTimeWheel.EPOCH);
        cluster.setLeader(leadership(twId, "local", TestTimeWheel.EPOCH));
        return wheel;
    }

    LocalLeader localLeader() {
        return new LocalLeader(storage, cluster, this, clock);
    }

    LeaderGateway gateway() {
        return new LeaderGateway(cluster, localLeader(), nodes);
    }

    CandidateSelector selector() {
        return new CandidateSelector(
                cluster,
                new HashRingRouter(cluster),
                new SnowflakeGenerator(cluster, clock),
                new FullTimeWheels(clock));
    }

    Deadline deadline() {
        return new Deadline(nanoTime);
    }

    /** Returns a request that is due in 30 seconds. */
    static SubmitRequest request(String key) {
        return new SubmitRequest(
                null, 30L, "test", "{\"secret\": \"s3cret\"}", new byte[] {1}, null, key, null);
    }

    static SubmitRequest requestAt(long deliverAt, String key) {
        return new SubmitRequest(deliverAt, null, "test", "{}", new byte[0], null, key, null);
    }

    Submission submission(String key) {
        return new SubmissionReader(this, clock).read(request(key));
    }

    static CreateCommand command(MessageRef ref, String keyHash) {
        return new CreateCommand(
                ref, "test", "{}", "target", new byte[0], null, NOW, NOW + 30_000, keyHash, null);
    }

    static MessageState state(MessageRef ref, MessageStatus status, String keyHash) {
        long dueAt = NOW + 30_000;
        return new MessageState(
                ref, status, "test", "target", null, NOW, dueAt, dueAt, null, 0, null, 0, null,
                null, null, keyHash, null);
    }

    static CreateResult created(CreateCommand command) {
        return new CreateResult(
                CreateResult.Type.CREATED,
                state(command.ref(), MessageStatus.PENDING, command.idempotencyHash()));
    }

    static CreateResult conflict(CreateCommand command) {
        return new CreateResult(CreateResult.Type.ID_CONFLICT, null);
    }

    static void assertFails(ErrorCode code, Executable request) {
        assertEquals(code, assertThrows(DelayMeshException.class, request).code());
    }

    @Override
    public Optional<TimeWheel> find(String twId) {
        return Optional.ofNullable(timeWheels.get(twId));
    }

    @Override
    public Collection<TimeWheel> all() {
        return List.copyOf(timeWheels.values());
    }

    @Override
    public void fence(String twId, long epoch) {
        timeWheels.remove(twId);
    }

    @Override
    public PreparedSink prepare(String sinkType, String sinkConfig) throws InvalidConfigException {
        if (!sinkType.equals("test")) {
            throw new UnsupportedSinkException(sinkType);
        }
        if (sinkFailure instanceof InvalidConfigException e) {
            throw e;
        }
        if (sinkFailure instanceof RuntimeException e) {
            throw e;
        }
        return new PreparedSink() {
            @Override
            public String destination() {
                return "target";
            }

            @Override
            public DeliveryResult deliver(DeliveryRequest request) {
                throw new UnsupportedOperationException();
            }
        };
    }
}

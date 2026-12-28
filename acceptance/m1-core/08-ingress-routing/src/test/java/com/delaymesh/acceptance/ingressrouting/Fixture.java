// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.ingressrouting;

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
import com.delaymesh.common.SubmitResult;
import com.delaymesh.common.TimeWheelLifecycle;
import com.delaymesh.common.UnsupportedSinkException;
import com.delaymesh.observability.DelayMeshMetrics;
import com.delaymesh.router.RouterModule;
import com.delaymesh.spi.DeliveryRequest;
import com.delaymesh.spi.DeliveryResult;
import com.delaymesh.spi.InvalidConfigException;
import com.delaymesh.spi.PluginContext;
import com.delaymesh.spi.TargetNotAllowedException;
import com.delaymesh.spi.storage.StoragePlugin;
import com.delaymesh.spi.storage.TimeWheelMeta;
import com.delaymesh.testsupport.FixedClusterView;
import com.delaymesh.testsupport.InMemoryStoragePlugin;
import com.delaymesh.testsupport.MutableClock;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Clock;
import java.time.Instant;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.UnaryOperator;
import java.util.stream.IntStream;
import org.junit.jupiter.api.function.Executable;

/** The router of one node. Everything around it is replaced, and only the storage does work. */
final class Fixture implements AutoCloseable {
    static final long NOW = 1_798_000_000_000L;
    static final long DAY = 86_400_000;
    static final long EPOCH = 3;
    static final String CONFIG = "{\"destination\":\"a\"}";

    final MutableClock clock = new MutableClock(Instant.ofEpochMilli(NOW));
    final InMemoryStoragePlugin storage = new InMemoryStoragePlugin();
    final FixedClusterView view = new FixedClusterView(node("node-1", 7));
    final Wheels wheels = new Wheels();
    final Clients clients = new Clients();
    final List<String> submitted = new CopyOnWriteArrayList<>();
    final RouterModule router;

    Fixture() {
        this(UnaryOperator.identity());
    }

    /** The router sees the storage through {@code around}, the tests see it directly. */
    Fixture(UnaryOperator<StoragePlugin> around) {
        storage.init(context(clock));
        clients.onCreate = (node, command) -> storage.create(command, EPOCH);
        clients.onCancel = (node, ref) -> storage.cancel(ref, EPOCH);
        router = another(around.apply(storage));
    }

    /** Another router that shares everything with the first one. */
    RouterModule another(StoragePlugin plugin) {
        DelayMeshMetrics metrics =
                new DelayMeshMetrics() {
                    @Override
                    public void submitted(String sinkType, String result) {
                        submitted.add(sinkType + ":" + result);
                    }
                };
        return RouterModule.create(plugin, new Sinks(), view, wheels, clients, metrics, clock);
    }

    static LocalNode node(String id, int workerId) {
        return new LocalNode(new NodeEndpoint(id, "10.0.0.1", 9080), "0123456789abcdef", workerId);
    }

    static Leadership leadership(String twId, String node, long epoch, TimeWheelLifecycle life) {
        return new Leadership(twId, new NodeEndpoint(node, "10.0.0.2", 9080), epoch, life);
    }

    static Leadership leadership(String twId, String node, long epoch) {
        return leadership(twId, node, epoch, TimeWheelLifecycle.ACTIVE);
    }

    /** Creates time wheels 1 to {@code count}, whose Leader is another node. */
    Fixture remote(int count) {
        return wheels(count, "node-2");
    }

    /** Creates time wheels 1 to {@code count}, whose Leader is this node. */
    Fixture local(int count) {
        wheels(count, "node-1");
        IntStream.rangeClosed(1, count).forEach(i -> wheels.lead(Integer.toString(i), EPOCH));
        return this;
    }

    private Fixture wheels(int count, String leader) {
        List<String> ids = IntStream.rangeClosed(1, count).mapToObj(Integer::toString).toList();
        for (String id : ids) {
            storage.saveTimeWheel(
                    new TimeWheelMeta(id, "tw" + id + "-0"), Integer.parseInt(id) + 1L);
            storage.takeOver(id, EPOCH);
            view.setLeader(leadership(id, leader, EPOCH));
        }
        view.setRing(new HashRing(1, ids));
        return this;
    }

    static SubmitRequest request(Long deliverAt, Long delaySeconds, String key) {
        return new SubmitRequest(
                deliverAt, delaySeconds, "test", CONFIG, new byte[] {1}, "tag", key, null);
    }

    SubmitResult submit() {
        return submit((String) null);
    }

    SubmitResult submit(String key) {
        return submit(request(null, 60L, key));
    }

    SubmitResult submit(SubmitRequest request) {
        return router.messageService().submit(request);
    }

    static DelayMeshException fails(ErrorCode code, Executable action) {
        DelayMeshException e = assertThrows(DelayMeshException.class, action);
        assertEquals(code, e.code(), e::getMessage);
        return e;
    }

    static String sha256(String text) {
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            return HexFormat.of().formatHex(digest.digest(text.getBytes(StandardCharsets.UTF_8)));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    static PluginContext context(Clock clock) {
        return new PluginContext() {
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
        };
    }

    @Override
    public void close() {
        router.close();
    }

    /** Knows one sink. Special configurations make it fail in the ways that a sink can. */
    private static final class Sinks implements SinkRegistry {
        @Override
        public PreparedSink prepare(String sinkType, String sinkConfig)
                throws InvalidConfigException {
            if (!Set.of("test", "picky-sink").contains(sinkType)) {
                throw new UnsupportedSinkException(sinkType);
            }
            if (sinkConfig.contains("invalid")) {
                throw new InvalidConfigException("destination is wrong");
            }
            if (sinkConfig.contains("forbidden")) {
                throw new TargetNotAllowedException("the target is forbidden");
            }
            if (sinkConfig.contains("broken")) {
                throw new IllegalStateException("secret " + sinkConfig);
            }
            return new PreparedSink() {
                @Override
                public String destination() {
                    return "downstream";
                }

                @Override
                public DeliveryResult deliver(DeliveryRequest request) {
                    throw new AssertionError("must not deliver");
                }
            };
        }
    }
}

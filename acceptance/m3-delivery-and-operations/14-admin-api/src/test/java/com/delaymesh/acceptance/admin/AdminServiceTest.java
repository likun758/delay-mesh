// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.admin;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.delaymesh.common.AdminService;
import com.delaymesh.common.AdminService.RedeliverItem;
import com.delaymesh.common.ClusterAdmin;
import com.delaymesh.common.ClusterSnapshot;
import com.delaymesh.common.DelayMeshException;
import com.delaymesh.common.ErrorCode;
import com.delaymesh.common.HashRing;
import com.delaymesh.common.Leadership;
import com.delaymesh.common.LocalNode;
import com.delaymesh.common.NodeCountMismatchException;
import com.delaymesh.common.NodeEndpoint;
import com.delaymesh.common.NotControllerException;
import com.delaymesh.common.TimeWheel;
import com.delaymesh.common.TimeWheelLifecycle;
import com.delaymesh.common.TimeWheelRegistry;
import com.delaymesh.observability.DelayMeshMetrics;
import com.delaymesh.router.RouterModule;
import com.delaymesh.rpc.LeaderClients;
import com.delaymesh.rpc.LeaderOperations;
import com.delaymesh.spi.MessageRef;
import com.delaymesh.spi.MessageStatus;
import com.delaymesh.spi.PluginContext;
import com.delaymesh.spi.storage.CreateCommand;
import com.delaymesh.spi.storage.DeliveryLease;
import com.delaymesh.spi.storage.DeliveryOutcome;
import com.delaymesh.spi.storage.MessageQueries;
import com.delaymesh.spi.storage.ScheduleEntry;
import com.delaymesh.spi.storage.StoragePlugin;
import com.delaymesh.spi.storage.TimeWheelMeta;
import com.delaymesh.testsupport.FixedClusterView;
import com.delaymesh.testsupport.InMemoryStoragePlugin;
import com.delaymesh.testsupport.InMemoryStoragePlugin.Fault;
import com.delaymesh.testsupport.InMemoryStoragePlugin.Operation;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.time.Clock;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Semaphore;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** What cannot be caused from outside a node: checks 6 to 8 of the spec. */
class AdminServiceTest {
    private static final NodeEndpoint LOCAL = new NodeEndpoint("node-1", "10.0.0.1", 9080);
    private static final NodeEndpoint OTHER = new NodeEndpoint("node-2", "10.0.0.2", 9080);
    private static final long START = System.currentTimeMillis();

    private final InMemoryStoragePlugin storage = new InMemoryStoragePlugin();
    private final Wheel wheel = new Wheel();
    private final Clients clients = new Clients();
    private RouterModule router;

    /** The only time wheel, which only records what it is asked to do. */
    private static final class Wheel implements TimeWheel, TimeWheelRegistry {
        final Map<String, Long> entries = new ConcurrentHashMap<>();
        volatile boolean full;

        @Override
        public Optional<TimeWheel> find(String twId) {
            return twId.equals("1") ? Optional.of(this) : Optional.empty();
        }

        @Override
        public Collection<TimeWheel> all() {
            return List.of(this);
        }

        @Override
        public void fence(String twId, long epoch) {}

        @Override
        public String id() {
            return "1";
        }

        @Override
        public long epoch() {
            return 1;
        }

        @Override
        public boolean hasCapacity() {
            return !full;
        }

        @Override
        public boolean add(ScheduleEntry entry) {
            entries.put(entry.messageId(), entry.nextAttemptAt());
            return true;
        }

        @Override
        public void remove(String messageId) {
            entries.remove(messageId);
        }

        @Override
        public void start() {}

        @Override
        public void stop() {}
    }

    /** The other node. */
    private static final class Clients implements LeaderClients {
        final List<String> calls = new ArrayList<>();

        /** What the other node answers: a number of nodes, or null if it is not the Controller. */
        volatile Integer nodes;

        @Override
        public LeaderOperations forNode(NodeEndpoint endpoint) {
            throw new UnsupportedOperationException();
        }

        @Override
        public List<String> shrink(NodeEndpoint controller, int nodeCount)
                throws NotControllerException, NodeCountMismatchException {
            calls.add(controller.nodeId() + ":" + nodeCount);
            if (nodes == null) {
                throw new NotControllerException(OTHER);
            }
            if (nodes != nodeCount) {
                throw new NodeCountMismatchException(nodes);
            }
            return List.of("3", "4");
        }

        @Override
        public void close() {}
    }

    /** This node is not the Controller. */
    private record Follower(NodeEndpoint controller) implements ClusterAdmin {
        @Override
        public ClusterSnapshot snapshot() {
            return new ClusterSnapshot(1, true, Optional.empty(), List.of(), List.of());
        }

        @Override
        public List<String> shrink(int expectedNodeCount) throws NotControllerException {
            throw new NotControllerException(controller);
        }
    }

    private record Context(String clusterName, Map<String, String> config, Clock clock)
            implements PluginContext {}

    @BeforeEach
    void open() {
        storage.init(new Context("test", Map.of(), Clock.systemUTC()));
        storage.saveTimeWheel(new TimeWheelMeta("1", "tw1-0"), 2);
        storage.takeOver("1", 1);
    }

    private AdminService service(StoragePlugin plugin, NodeEndpoint controller) {
        FixedClusterView view = new FixedClusterView(new LocalNode(LOCAL, "0123456789abcdef", 1));
        view.setLeader(new Leadership("1", LOCAL, 1, TimeWheelLifecycle.ACTIVE));
        view.setRing(new HashRing(1, List.of("1")));
        router =
                RouterModule.create(
                        plugin,
                        (type, config) -> {
                            throw new UnsupportedOperationException();
                        },
                        view,
                        wheel,
                        clients,
                        new DelayMeshMetrics() {},
                        Clock.systemUTC());
        return router.adminService(new Follower(controller));
    }

    @AfterEach
    void close() {
        if (router != null) {
            router.close();
        }
        storage.close();
    }

    private String failed(long number) {
        MessageRef ref = MessageRef.of("1", number);
        storage.create(
                new CreateCommand(
                        ref, "http", "{}", "d", new byte[0], null, START, START, null, null),
                1);
        storage.claim(ref, new DeliveryLease("a", START + 60_000), 1).orElseThrow();
        storage.complete(
                new DeliveryOutcome(
                        ref, "a", MessageStatus.FAILED, START, START, null, "HTTP_400", null));
        return ref.messageId();
    }

    private MessageStatus status(String id) {
        return storage.findState(MessageRef.parse(id)).orElseThrow().status();
    }

    private static ErrorCode only(List<RedeliverItem> items) {
        assertEquals(1, items.size());
        return items.get(0).error();
    }

    @Test
    void aRedeliveryWithoutAnswerIsScheduled() {
        AdminService admin = service(storage, null);
        String id = failed(1);
        storage.failNext(Operation.REDELIVER, Fault.TIMEOUT_APPLIED, 1);
        assertEquals(ErrorCode.STORAGE_UNAVAILABLE, only(admin.redeliver(List.of(id))));
        assertEquals(MessageStatus.PENDING, status(id));
        // Otherwise it would only be found by the regular check, about a minute later.
        long time = wheel.entries.get(id);
        assertTrue(time >= START && time <= System.currentTimeMillis(), "" + time);
        assertEquals(ErrorCode.MESSAGE_STATE_CONFLICT, only(admin.redeliver(List.of(id))));
    }

    @Test
    void aRejectedRedeliveryChangesNothing() {
        AdminService admin = service(storage, null);
        String id = failed(1);
        storage.failNext(Operation.REDELIVER, Fault.UNAVAILABLE, 1);
        assertEquals(ErrorCode.STORAGE_UNAVAILABLE, only(admin.redeliver(List.of(id))));
        wheel.full = true;
        assertEquals(ErrorCode.CAPACITY_EXCEEDED, only(admin.redeliver(List.of(id))));
        assertEquals(MessageStatus.FAILED, status(id));
        assertTrue(wheel.entries.isEmpty());

        wheel.full = false;
        storage.takeOver("1", StoragePlugin.CLOSED_EPOCH);
        assertEquals(ErrorCode.MESSAGE_NOT_FOUND, only(admin.redeliver(List.of(id))));
    }

    @Test
    void shrinkingIsForwardedOnce() {
        AdminService admin = service(storage, OTHER);
        clients.nodes = 2;
        assertEquals(List.of("3", "4"), admin.shrink(2));
        DelayMeshException wrong = assertThrows(DelayMeshException.class, () -> admin.shrink(3));
        assertEquals(ErrorCode.NODE_COUNT_MISMATCH, wrong.code());
        // The Controller has changed in the meantime.
        clients.nodes = null;
        assertEquals(ErrorCode.LEADER_UNAVAILABLE, shrinkFails(admin));
        assertEquals(List.of("node-2:2", "node-2:3", "node-2:2"), clients.calls);
        router.close();

        assertEquals(ErrorCode.LEADER_UNAVAILABLE, shrinkFails(service(storage, null)));
        assertEquals(3, clients.calls.size());
    }

    private static ErrorCode shrinkFails(AdminService admin) {
        return assertThrows(DelayMeshException.class, () -> admin.shrink(2)).code();
    }

    /** A Leader whose storage is slow, but not slow enough to fail. */
    @Test
    @Timeout(40)
    void aLargeRedeliveryEndsInTime() {
        StoragePlugin slow =
                (StoragePlugin)
                        Proxy.newProxyInstance(
                                getClass().getClassLoader(),
                                new Class<?>[] {StoragePlugin.class},
                                (proxy, method, arguments) -> {
                                    if (method.getName().equals("redeliver")) {
                                        Waiting.sleep(2_500);
                                    }
                                    try {
                                        return method.invoke(storage, arguments);
                                    } catch (InvocationTargetException e) {
                                        throw e.getCause();
                                    }
                                });
        AdminService admin = service(slow, null);
        List<String> ids = new ArrayList<>();
        for (int i = 1; i <= 100; i++) {
            ids.add(failed(i));
        }
        long start = System.nanoTime();
        List<RedeliverItem> items = admin.redeliver(ids);
        long millis = (System.nanoTime() - start) / 1_000_000;
        assertTrue(millis < 15_000, "it has taken " + millis + " ms");
        assertEquals(ids, items.stream().map(RedeliverItem::messageId).toList());
        long done = items.stream().filter(item -> item.error() == null).count();
        assertTrue(done >= 30 && done <= 50, done + " messages were redelivered");
        for (RedeliverItem item : items) {
            boolean pending = status(item.messageId()) == MessageStatus.PENDING;
            assertEquals(pending ? null : ErrorCode.LEADER_UNAVAILABLE, item.error());
        }
    }

    private StoragePlugin withQueries(Optional<MessageQueries> queries) {
        return (StoragePlugin)
                Proxy.newProxyInstance(
                        getClass().getClassLoader(),
                        new Class<?>[] {StoragePlugin.class},
                        (proxy, method, arguments) -> {
                            if (method.getName().equals("queries")) {
                                return queries;
                            }
                            try {
                                return method.invoke(storage, arguments);
                            } catch (InvocationTargetException e) {
                                throw e.getCause();
                            }
                        });
    }

    private static MessageQueries.MessageQuery query() {
        return new MessageQueries.MessageQuery(START, START + 1, null, null, null, null, 10, 5_000);
    }

    @Test
    void aStorageNeedsNoQueries() {
        AdminService admin = service(withQueries(Optional.empty()), null);
        String id = failed(1);
        assertFalse(admin.supportsQueries());
        assertEquals(new MessageQueries.MessagePage(List.of(), null), admin.list(query()));
        AdminService.MessageDetail detail = admin.detail(id).orElseThrow();
        assertEquals(MessageStatus.FAILED, detail.state().status());
        assertEquals(List.of(), detail.attempts());
        assertEquals(null, only(admin.redeliver(List.of(id))));
    }

    /** A storage that does not answer, however long it takes. */
    @Test
    @Timeout(30)
    void queriesAreLimitedInNumberAndTime() throws InterruptedException {
        AtomicInteger running = new AtomicInteger();
        AtomicInteger most = new AtomicInteger();
        Semaphore never = new Semaphore(0);
        MessageQueries hanging =
                new MessageQueries() {
                    @Override
                    public void index(List<IndexEntry> entries) {}

                    @Override
                    public MessagePage list(MessageQuery query) {
                        most.accumulateAndGet(running.incrementAndGet(), Math::max);
                        never.acquireUninterruptibly();
                        running.decrementAndGet();
                        return new MessagePage(List.of(), null);
                    }

                    @Override
                    public List<AttemptRecord> attempts(MessageRef ref) {
                        return List.of();
                    }
                };
        AdminService admin = service(withQueries(Optional.of(hanging)), null);
        assertTrue(admin.supportsQueries());
        AtomicInteger rejected = new AtomicInteger();
        List<Thread> callers = new ArrayList<>();
        long start = System.nanoTime();
        for (int i = 0; i < 12; i++) {
            callers.add(
                    Thread.startVirtualThread(() -> {
                        DelayMeshException e =
                                assertThrows(DelayMeshException.class, () -> admin.list(query()));
                        if (e.code() == ErrorCode.STORAGE_UNAVAILABLE) {
                            rejected.incrementAndGet();
                        }
                    }));
        }
        for (Thread caller : callers) {
            caller.join();
        }
        long millis = (System.nanoTime() - start) / 1_000_000;
        never.release(12);
        assertEquals(12, rejected.get());
        assertEquals(4, most.get());
        assertTrue(millis >= 4_500 && millis < 7_000, "it has taken " + millis + " ms");
    }
}

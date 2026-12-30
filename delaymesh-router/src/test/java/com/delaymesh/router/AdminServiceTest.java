// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.router;

import static com.delaymesh.router.Fixture.assertFails;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.delaymesh.common.AdminService;
import com.delaymesh.common.AdminService.MessageDetail;
import com.delaymesh.common.AdminService.RedeliverItem;
import com.delaymesh.common.AdminService.TimeWheelInfo;
import com.delaymesh.common.AdminService.TimeWheelList;
import com.delaymesh.common.ClusterAdmin;
import com.delaymesh.common.ClusterSnapshot;
import com.delaymesh.common.ClusterSnapshot.TimeWheelView;
import com.delaymesh.common.DelayMeshException;
import com.delaymesh.common.ErrorCode;
import com.delaymesh.common.NodeCountMismatchException;
import com.delaymesh.common.NotControllerException;
import com.delaymesh.common.TimeWheelLifecycle;
import com.delaymesh.observability.DelayMeshMetrics;
import com.delaymesh.rpc.LeaderRejectedException.Reason;
import com.delaymesh.spi.MessageRef;
import com.delaymesh.spi.MessageStatus;
import com.delaymesh.spi.storage.DeliveryLease;
import com.delaymesh.spi.storage.DeliveryOutcome;
import com.delaymesh.spi.storage.MessageQueries;
import com.delaymesh.spi.storage.MessageQueries.AttemptRecord;
import com.delaymesh.spi.storage.MessageQueries.IndexEntry;
import com.delaymesh.spi.storage.MessageQueries.MessagePage;
import com.delaymesh.spi.storage.MessageQueries.MessageQuery;
import com.delaymesh.spi.storage.RedeliverResult;
import com.delaymesh.spi.storage.StoragePlugin;
import com.delaymesh.spi.storage.StorageUnavailableException;
import com.delaymesh.spi.storage.TimeWheelStat;
import com.delaymesh.testsupport.InMemoryStoragePlugin.Fault;
import com.delaymesh.testsupport.InMemoryStoragePlugin.Operation;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.IntStream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(30)
class AdminServiceTest {
    private static final MessageQuery ALL =
            new MessageQuery(0, Long.MAX_VALUE / 2, null, null, null, null, 10, 100);

    private final Fixture fixture = new Fixture().withRemoteTimeWheels("1");
    private final Admin admin = new Admin();
    private RouterModule module;

    /** What this node knows about the cluster. */
    private static final class Admin implements ClusterAdmin {
        ClusterSnapshot snapshot =
                new ClusterSnapshot(5, false, Optional.empty(), List.of(), List.of());

        /** What shrinking throws, or null to succeed. */
        Exception failure;

        @Override
        public ClusterSnapshot snapshot() {
            return snapshot;
        }

        @Override
        public List<String> shrink(int expectedNodeCount)
                throws NotControllerException, NodeCountMismatchException {
            switch (failure) {
                case null -> {
                    return List.of("8", "9");
                }
                case NotControllerException e -> throw e;
                case NodeCountMismatchException e -> throw e;
                default -> throw (RuntimeException) failure;
            }
        }
    }

    private AdminService service() {
        return service(fixture.storage);
    }

    private AdminService service(StoragePlugin storage) {
        module =
                new DefaultRouterModule(
                        storage,
                        fixture,
                        fixture.cluster,
                        fixture,
                        fixture.nodes,
                        DelayMeshMetrics.NOOP,
                        fixture.clock,
                        fixture.nanoTime);
        return module.adminService(admin);
    }

    @AfterEach
    void close() {
        if (module != null) {
            module.close();
        }
    }

    /** A storage with other queries, empty if it has none. */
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
                                return method.invoke(fixture.storage, arguments);
                            } catch (InvocationTargetException e) {
                                throw e.getCause();
                            }
                        });
    }

    /** Queries that all do the same. */
    private record SameQueries(Runnable behavior) implements MessageQueries {
        @Override
        public void index(List<IndexEntry> entries) {
            throw new UnsupportedOperationException();
        }

        @Override
        public MessagePage list(MessageQuery query) {
            behavior.run();
            return new MessagePage(List.of(), null);
        }

        @Override
        public List<AttemptRecord> attempts(MessageRef ref) {
            behavior.run();
            return List.of();
        }
    }

    private String create(String twId, long number) {
        MessageRef ref = MessageRef.of(twId, number);
        fixture.storage.create(Fixture.command(ref, null), TestTimeWheel.EPOCH);
        return ref.messageId();
    }

    private String failed(String twId, long number) {
        String id = create(twId, number);
        MessageRef ref = MessageRef.parse(id);
        fixture.storage
                .claim(ref, new DeliveryLease("a", Fixture.NOW), TestTimeWheel.EPOCH)
                .orElseThrow();
        assertTrue(
                fixture.storage.complete(
                        new DeliveryOutcome(
                                ref, "a", MessageStatus.FAILED, 1, 2, null, "HTTP_400", null)));
        return id;
    }

    @Test
    void redeliversEachMessageIndependently() {
        fixture.lead("1");
        TestTimeWheel full = fixture.lead("2");
        full.full = true;
        List<RedeliverItem> items =
                service()
                        .redeliver(
                                List.of(
                                        failed("1", 1),
                                        "no ID",
                                        "1-99",
                                        create("1", 2),
                                        failed("2", 3),
                                        failed("1", 4)));
        assertEquals(
                List.of(
                        new RedeliverItem("1-1", null),
                        new RedeliverItem("no ID", ErrorCode.MESSAGE_NOT_FOUND),
                        new RedeliverItem("1-99", ErrorCode.MESSAGE_NOT_FOUND),
                        new RedeliverItem("1-2", ErrorCode.MESSAGE_STATE_CONFLICT),
                        new RedeliverItem("2-3", ErrorCode.CAPACITY_EXCEEDED),
                        new RedeliverItem("1-4", null)),
                items);
    }

    private ErrorCode redeliverRemotely() {
        List<RedeliverItem> items = service().redeliver(List.of("1-1"));
        module.close();
        return items.getFirst().error();
    }

    @Test
    void convertsTheAnswersOfOtherNodes() {
        fixture.lead("1");
        failed("1", 1);
        fixture.withRemoteTimeWheels("1");
        fixture.nodes.redeliverAnswer =
                ref -> new RedeliverResult(RedeliverResult.Type.REDELIVERED, null);
        assertEquals(null, redeliverRemotely());
        fixture.nodes.redeliverAnswer = TestNodes.reject(Reason.CLOSED);
        assertEquals(ErrorCode.MESSAGE_NOT_FOUND, redeliverRemotely());
        fixture.nodes.redeliverAnswer = TestNodes.notReached();
        assertEquals(ErrorCode.LEADER_UNAVAILABLE, redeliverRemotely());
        // Such as that of a node with an earlier version.
        fixture.nodes.redeliverAnswer = TestNodes.unknown();
        assertEquals(ErrorCode.STORAGE_UNAVAILABLE, redeliverRemotely());
        fixture.nodes.redeliverAnswer = TestNodes.fail(new IllegalStateException("a defect"));
        assertEquals(ErrorCode.INTERNAL_ERROR, redeliverRemotely());
        fixture.storage.failNext(Operation.FIND_STATE, Fault.UNAVAILABLE, 1);
        assertEquals(ErrorCode.STORAGE_UNAVAILABLE, redeliverRemotely());
    }

    @Test
    void beginsNoFurtherMessageAfterTenSeconds() {
        fixture.lead("1");
        List<String> ids = IntStream.range(0, 40).mapToObj(i -> failed("1", i + 1)).toList();
        fixture.withRemoteTimeWheels("1");
        CountDownLatch running = new CountDownLatch(10);
        AtomicInteger calls = new AtomicInteger();
        fixture.nodes.redeliverAnswer =
                ref -> {
                    calls.incrementAndGet();
                    running.countDown();
                    try {
                        // Not reached if fewer run at the same time.
                        running.await();
                    } catch (InterruptedException e) {
                        throw new IllegalStateException(e);
                    }
                    fixture.nanoTime.advance(Duration.ofSeconds(1));
                    return new RedeliverResult(RedeliverResult.Type.REDELIVERED, null);
                };
        List<RedeliverItem> items = service().redeliver(ids);
        assertEquals(ids, items.stream().map(RedeliverItem::messageId).toList());
        assertTrue(calls.get() >= 10 && calls.get() < 20, "" + calls);
        assertEquals(calls.get(), items.stream().filter(item -> item.error() == null).count());
        assertEquals(ErrorCode.LEADER_UNAVAILABLE, items.getLast().error());
    }

    @Test
    void beginsNothingWhileTheNodeStops() {
        fixture.lead("1");
        String id = failed("1", 1);
        AdminService service = service();
        module.close();
        assertEquals(
                List.of(
                        new RedeliverItem(id, ErrorCode.LEADER_UNAVAILABLE),
                        new RedeliverItem("no ID", ErrorCode.LEADER_UNAVAILABLE)),
                service.redeliver(List.of(id, "no ID")));
        assertEquals(
                MessageStatus.FAILED,
                fixture.storage.findState(MessageRef.parse(id)).orElseThrow().status());
    }

    @Test
    void listsMessagesAndTheirAttempts() {
        fixture.lead("1");
        String id = failed("1", 1);
        fixture.storage
                .queries()
                .orElseThrow()
                .index(List.of(new IndexEntry(id, Fixture.NOW + 30_000)));
        AdminService service = service();
        assertTrue(service.supportsQueries());
        assertEquals(id, service.list(ALL).items().getFirst().ref().messageId());
        MessageDetail detail = service.detail(id).orElseThrow();
        assertEquals(MessageStatus.FAILED, detail.state().status());
        assertEquals("HTTP_400", detail.attempts().getFirst().errorCode());
        assertEquals(Optional.empty(), service.detail("1-2"));
        assertEquals(Optional.empty(), service.detail("no ID"));
    }

    @Test
    void aStorageCanLackQueries() {
        fixture.lead("1");
        String id = failed("1", 1);
        AdminService service = service(withQueries(Optional.empty()));
        assertFalse(service.supportsQueries());
        assertEquals(new MessagePage(List.of(), null), service.list(ALL));
        assertEquals(List.of(), service.detail(id).orElseThrow().attempts());
    }

    @Test
    void convertsTheFailuresOfQueries() {
        fixture.lead("1");
        String id = create("1", 1);
        AdminService unavailable =
                service(
                        withQueries(
                                Optional.of(
                                        new SameQueries(() -> {
                                            throw new StorageUnavailableException("x", null);
                                        }))));
        assertFails(ErrorCode.STORAGE_UNAVAILABLE, () -> unavailable.list(ALL));
        assertFails(ErrorCode.STORAGE_UNAVAILABLE, () -> unavailable.detail(id));
        module.close();
        assertFails(ErrorCode.STORAGE_UNAVAILABLE, () -> unavailable.list(ALL));

        AdminService defective =
                service(
                        withQueries(
                                Optional.of(
                                        new SameQueries(() -> {
                                            throw new IllegalStateException("s3cret");
                                        }))));
        DelayMeshException e = assertThrows(DelayMeshException.class, () -> defective.list(ALL));
        assertEquals(ErrorCode.INTERNAL_ERROR, e.code());
        assertFalse(e.getMessage().contains("s3cret"));
    }

    /** They cannot even be interrupted. The callers must not wait for them nevertheless. */
    @Test
    void queriesThatHangAreGivenUp() throws Exception {
        CountDownLatch end = new CountDownLatch(1);
        AtomicInteger started = new AtomicInteger();
        MessageQueries hanging =
                new SameQueries(() -> {
                    started.incrementAndGet();
                    boolean ended = false;
                    while (!ended) {
                        try {
                            end.await();
                            ended = true;
                        } catch (InterruptedException e) {
                            // As if the storage did not react.
                            ended = false;
                        }
                    }
                });
        AdminService service = service(withQueries(Optional.of(hanging)));
        long start = System.nanoTime();
        try (ExecutorService callers = Executors.newFixedThreadPool(8)) {
            List<Future<?>> requests = new ArrayList<>();
            for (int i = 0; i < 8; i++) {
                requests.add(
                        callers.submit(() ->
                                assertFails(
                                        ErrorCode.STORAGE_UNAVAILABLE, () -> service.list(ALL))));
            }
            for (Future<?> request : requests) {
                request.get();
            }
            assertEquals(4, started.get());
            long seconds = Duration.ofNanos(System.nanoTime() - start).toSeconds();
            assertTrue(seconds >= 4 && seconds < 9, seconds + " s");
        } finally {
            end.countDown();
        }
        // The places are free again, sooner or later.
        assertEquals(new MessagePage(List.of(), null), service.list(ALL));
    }

    private static TimeWheelView view(String twId) {
        return new TimeWheelView(
                twId, Optional.empty(), Optional.empty(), 1, "running", TimeWheelLifecycle.ACTIVE);
    }

    @Test
    void countsThatCannotBeReadAreEmpty() {
        fixture.lead("1");
        create("1", 1);
        admin.snapshot =
                new ClusterSnapshot(
                        5, false, Optional.empty(), List.of(), List.of(view("1"), view("2")));
        AdminService service = service();
        TimeWheelStat one = fixture.storage.stat("1");
        assertEquals(1, one.pending());
        assertEquals(
                new TimeWheelList(
                        5,
                        false,
                        List.of(
                                new TimeWheelInfo(view("1"), Optional.of(one)),
                                new TimeWheelInfo(
                                        view("2"), Optional.of(new TimeWheelStat(0, 0, 0))))),
                service.timeWheels());

        fixture.storage.failNext(Operation.STAT, Fault.UNAVAILABLE, 2);
        assertEquals(
                List.of(Optional.empty(), Optional.empty()),
                service.timeWheels().items().stream().map(TimeWheelInfo::stat).toList());
        assertEquals(admin.snapshot, service.cluster());
    }

    @Test
    void shrinksOnTheController() {
        AdminService service = service();
        assertEquals(List.of("8", "9"), service.shrink(3));
        admin.failure = new NodeCountMismatchException(17);
        DelayMeshException e = assertThrows(DelayMeshException.class, () -> service.shrink(3));
        assertEquals(ErrorCode.NODE_COUNT_MISMATCH, e.code());
        assertEquals(
                "the number of nodes that are ready is 17; node_count must be the same,"
                        + " and no other node may be registered",
                e.getMessage());
        admin.failure = new IllegalStateException("ETCD does not answer");
        assertFails(ErrorCode.LEADER_UNAVAILABLE, () -> service.shrink(3));
        assertEquals(List.of(), fixture.nodes.calls);
    }

    @Test
    void forwardsShrinkingOnce() {
        AdminService service = service();
        admin.failure = new NotControllerException(null);
        assertFails(ErrorCode.LEADER_UNAVAILABLE, () -> service.shrink(3));
        assertEquals(List.of(), fixture.nodes.calls);

        admin.failure = new NotControllerException(Fixture.node("other"));
        fixture.nodes.shrinkAnswer = nodeCount -> List.of("n" + nodeCount);
        assertEquals(List.of("n3"), service.shrink(3));
        fixture.nodes.shrinkAnswer = TestNodes.unknown();
        assertFails(ErrorCode.LEADER_UNAVAILABLE, () -> service.shrink(3));
        assertEquals(List.of("other", "other"), fixture.nodes.calls);
    }
}

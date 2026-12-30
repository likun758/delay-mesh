// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.router;

import com.delaymesh.common.AdminService;
import com.delaymesh.common.ClusterAdmin;
import com.delaymesh.common.ClusterSnapshot;
import com.delaymesh.common.DelayMeshException;
import com.delaymesh.common.ErrorCode;
import com.delaymesh.common.NodeCountMismatchException;
import com.delaymesh.common.NodeEndpoint;
import com.delaymesh.common.NotControllerException;
import com.delaymesh.router.HandoverException.Failure;
import com.delaymesh.rpc.LeaderCallException;
import com.delaymesh.rpc.LeaderClients;
import com.delaymesh.spi.MessageRef;
import com.delaymesh.spi.storage.MessageQueries;
import com.delaymesh.spi.storage.MessageQueries.AttemptRecord;
import com.delaymesh.spi.storage.MessageQueries.MessagePage;
import com.delaymesh.spi.storage.MessageQueries.MessageQuery;
import com.delaymesh.spi.storage.MessageState;
import com.delaymesh.spi.storage.RedeliverResult;
import com.delaymesh.spi.storage.StoragePlugin;
import com.delaymesh.spi.storage.TimeWheelStat;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.LongSupplier;
import java.util.function.Supplier;

/** Reads from the storage directly, but changes everything through the Leader or the Controller. */
final class DefaultAdminService implements AdminService {
    private static final int MAX_CONCURRENT_REDELIVERIES = 10;

    /** After this time, no further message is begun. One takes up to about 10 seconds. */
    private static final long REDELIVERY_LIMIT_NANOS = Duration.ofSeconds(10).toNanos();

    private final StoragePlugin storage;
    private final LeaderGateway leaders;
    private final ClusterAdmin admin;
    private final LeaderClients clients;
    private final AdminThreads threads;
    private final LongSupplier nanoTime;

    DefaultAdminService(
            StoragePlugin storage,
            LeaderGateway leaders,
            ClusterAdmin admin,
            LeaderClients clients,
            AdminThreads threads,
            LongSupplier nanoTime) {
        this.storage = storage;
        this.leaders = leaders;
        this.admin = admin;
        this.clients = clients;
        this.threads = threads;
        this.nanoTime = nanoTime;
    }

    @Override
    public boolean supportsQueries() {
        return storage.queries().isPresent();
    }

    @Override
    public MessagePage list(MessageQuery query) {
        return DefaultMessageService.guarded(() -> {
            Optional<MessageQueries> queries = storage.queries();
            return queries.isPresent()
                    ? threads.query(() -> queries.get().list(query))
                    : new MessagePage(List.of(), null);
        });
    }

    @Override
    public Optional<MessageDetail> detail(String messageId) {
        return DefaultMessageService.guarded(() ->
                DefaultMessageService.parse(messageId)
                        .flatMap(ref -> findState(ref, new Deadline(nanoTime)))
                        .map(state -> new MessageDetail(state, attempts(state.ref()))));
    }

    private Optional<MessageState> findState(MessageRef ref, Deadline deadline) {
        return StorageSteps.run(deadline, () -> storage.findState(ref));
    }

    private List<AttemptRecord> attempts(MessageRef ref) {
        Optional<MessageQueries> queries = storage.queries();
        return queries.isPresent() ? threads.query(() -> queries.get().attempts(ref)) : List.of();
    }

    @Override
    public List<RedeliverItem> redeliver(List<String> messageIds) {
        long start = nanoTime.getAsLong();
        RedeliverItem[] items = new RedeliverItem[messageIds.size()];
        // What is not begun in time keeps this result.
        Arrays.setAll(
                items, i -> new RedeliverItem(messageIds.get(i), ErrorCode.LEADER_UNAVAILABLE));
        AtomicInteger next = new AtomicInteger();
        Runnable worker =
                () -> {
                    for (int i = next.getAndIncrement();
                            i < items.length
                                    && nanoTime.getAsLong() - start < REDELIVERY_LIMIT_NANOS;
                            i = next.getAndIncrement()) {
                        String messageId = messageIds.get(i);
                        items[i] = new RedeliverItem(messageId, redeliver(messageId));
                    }
                };
        DefaultMessageService.guarded(() -> {
            threads.runInParallel(Math.min(items.length, MAX_CONCURRENT_REDELIVERIES), worker);
            return null;
        });
        return List.of(items);
    }

    /** Returns why the message is not delivered again, or null if it is. */
    private ErrorCode redeliver(String messageId) {
        try {
            RedeliverResult.Type result =
                    DefaultMessageService.guarded(() ->
                            DefaultMessageService.parse(messageId)
                                    .map(this::redeliver)
                                    .orElse(RedeliverResult.Type.NOT_FOUND));
            return switch (result) {
                case REDELIVERED -> null;
                case STATE_CONFLICT -> ErrorCode.MESSAGE_STATE_CONFLICT;
                case NOT_FOUND -> ErrorCode.MESSAGE_NOT_FOUND;
            };
        } catch (DelayMeshException e) {
            return e.code();
        }
    }

    private RedeliverResult.Type redeliver(MessageRef ref) {
        Deadline deadline = new Deadline(nanoTime);
        // As when cancelling: the Leader is not needed to find out that nothing is there.
        if (findState(ref, deadline).isEmpty()) {
            return RedeliverResult.Type.NOT_FOUND;
        }
        try {
            return leaders.redeliver(ref, deadline).type();
        } catch (HandoverException e) {
            if (e.failure() == Failure.CLOSED) {
                return RedeliverResult.Type.NOT_FOUND;
            }
            throw Errors.of(e);
        }
    }

    @Override
    public TimeWheelList timeWheels() {
        return DefaultMessageService.guarded(() -> {
            ClusterSnapshot snapshot = admin.snapshot();
            List<Supplier<TimeWheelStat>> reads =
                    snapshot.timeWheels().stream()
                            .<Supplier<TimeWheelStat>>map(wheel -> () -> storage.stat(wheel.twId()))
                            .toList();
            List<Optional<TimeWheelStat>> stats = threads.readAll(reads);
            List<TimeWheelInfo> items = new ArrayList<>();
            for (int i = 0; i < stats.size(); i++) {
                items.add(new TimeWheelInfo(snapshot.timeWheels().get(i), stats.get(i)));
            }
            return new TimeWheelList(snapshot.updatedAt(), snapshot.connected(), items);
        });
    }

    @Override
    public ClusterSnapshot cluster() {
        return DefaultMessageService.guarded(admin::snapshot);
    }

    @Override
    public List<String> shrink(int nodeCount) {
        return DefaultMessageService.guarded(() -> {
            try {
                return shrinkOrForward(nodeCount);
            } catch (NodeCountMismatchException e) {
                throw Errors.nodeCountMismatch(e.actual());
            } catch (NotControllerException | LeaderCallException | IllegalStateException e) {
                // Repeating the request is always safe, so it does not matter whether it was
                // executed.
                throw Errors.controllerUnavailable();
            }
        });
    }

    private List<String> shrinkOrForward(int nodeCount)
            throws NotControllerException, NodeCountMismatchException {
        try {
            return admin.shrink(nodeCount);
        } catch (NotControllerException e) {
            NodeEndpoint controller = e.controller().orElseThrow(() -> e);
            return clients.shrink(controller, nodeCount);
        }
    }
}

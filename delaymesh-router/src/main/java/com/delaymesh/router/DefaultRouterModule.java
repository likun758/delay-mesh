// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.router;

import com.delaymesh.common.AdminService;
import com.delaymesh.common.ClusterAdmin;
import com.delaymesh.common.ClusterView;
import com.delaymesh.common.MessageService;
import com.delaymesh.common.Router;
import com.delaymesh.common.SinkRegistry;
import com.delaymesh.common.TimeWheelRegistry;
import com.delaymesh.observability.DelayMeshMetrics;
import com.delaymesh.rpc.LeaderClients;
import com.delaymesh.rpc.LeaderOperations;
import com.delaymesh.spi.storage.StoragePlugin;
import java.time.Clock;
import java.util.function.LongSupplier;

/** Puts the objects of this module together. */
final class DefaultRouterModule implements RouterModule {
    private final StoragePlugin storage;
    private final LeaderClients clients;
    private final LongSupplier nanoTime;
    private final Router router;
    private final LeaderGateway leaders;
    private final AdminThreads adminThreads = new AdminThreads();
    private final LeaderOperations localLeader;
    private final BackgroundCancellation cancellation;
    private final MessageService messageService;

    /**
     * @param nanoTime measures how long a request takes, see {@link System#nanoTime}
     */
    DefaultRouterModule(
            StoragePlugin storage,
            SinkRegistry sinks,
            ClusterView cluster,
            TimeWheelRegistry timeWheels,
            LeaderClients clients,
            DelayMeshMetrics metrics,
            Clock clock,
            LongSupplier nanoTime) {
        this.storage = storage;
        this.clients = clients;
        this.nanoTime = nanoTime;
        router = new HashRingRouter(cluster);
        localLeader = new LocalLeader(storage, cluster, timeWheels, clock);
        leaders = new LeaderGateway(cluster, localLeader, clients);
        cancellation =
                new BackgroundCancellation(
                        ref -> leaders.cancel(ref, new Deadline(nanoTime)),
                        BackgroundCancellation.DELAYS,
                        BackgroundCancellation.MAX_MESSAGES);
        CandidateSelector selector =
                new CandidateSelector(
                        cluster,
                        router,
                        new SnowflakeGenerator(cluster, clock),
                        new FullTimeWheels(clock));
        messageService =
                new DefaultMessageService(
                        new SubmissionReader(sinks, clock),
                        new PlainSubmission(selector, leaders, cancellation),
                        new IdempotentSubmission(storage, selector, leaders),
                        storage,
                        leaders,
                        metrics,
                        nanoTime);
    }

    @Override
    public Router router() {
        return router;
    }

    @Override
    public MessageService messageService() {
        return messageService;
    }

    @Override
    public AdminService adminService(ClusterAdmin admin) {
        return new DefaultAdminService(storage, leaders, admin, clients, adminThreads, nanoTime);
    }

    @Override
    public LeaderOperations localOperations() {
        return localLeader;
    }

    @Override
    public void close() {
        cancellation.close();
        adminThreads.close();
    }
}

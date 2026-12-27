// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster.etcd;

import io.etcd.jetcd.ByteSequence;
import io.etcd.jetcd.Client;
import io.etcd.jetcd.KeyValue;
import io.etcd.jetcd.common.exception.ErrorCode;
import io.etcd.jetcd.kv.GetResponse;
import io.etcd.jetcd.options.GetOption;
import io.grpc.Context;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Function;
import java.util.regex.Pattern;

/** Uses jetcd, without its automatic retries and without its automatic recovery of a watch. */
final class JetcdStore implements EtcdStore {
    private static final Pattern CLUSTER_NAME = Pattern.compile("[a-z0-9-]{1,32}");

    /** How much longer than its deadline a call may take to report that it has failed. */
    private static final Duration GRACE = Duration.ofMillis(500);

    private final String prefix;

    private final CallStarter starter;

    /** Only starts things. After it has been shut down, everything is closed anyway. */
    private final ScheduledThreadPoolExecutor timer =
            new ScheduledThreadPoolExecutor(
                    1, EtcdThreads.factory("timer"), new ThreadPoolExecutor.DiscardPolicy());

    private final ConnectionPool connections;
    private final Set<EtcdWatch> watches = ConcurrentHashMap.newKeySet();
    private volatile boolean closed;

    JetcdStore(EtcdConfig config, String clusterName) {
        this(config, clusterName, new CallStarter());
    }

    /**
     * @param starter is closed together with the store
     */
    JetcdStore(EtcdConfig config, String clusterName, CallStarter starter) {
        if (!CLUSTER_NAME.matcher(clusterName).matches()) {
            throw new IllegalArgumentException(
                    "the name of a cluster has 1 to 32 lowercase letters, digits or hyphens");
        }
        prefix = "/delaymesh/" + clusterName + "/";
        this.starter = starter;
        timer.setRemoveOnCancelPolicy(true);
        connections =
                new ConnectionPool(
                        config.endpoints(),
                        endpoints -> new EtcdConnection(config, endpoints, starter),
                        timer,
                        System::nanoTime);
    }

    @Override
    public EtcdSnapshot readAll() {
        GetOption option = GetOption.builder().isPrefix(true).build();
        GetResponse response =
                call(
                        "reading",
                        EtcdLimits.OPERATION_TIMEOUT,
                        client -> client.getKVClient().get(Bytes.of(prefix), option));
        Map<String, EtcdEntry> entries = new HashMap<>();
        for (KeyValue read : response.getKvs()) {
            EtcdEntry entry = EtcdWatch.toEntry(prefix, read);
            entries.put(entry.key(), entry);
        }
        return new EtcdSnapshot(response.getHeader().getRevision(), entries);
    }

    @Override
    public boolean commit(List<Condition> conditions, List<Write> writes) {
        Transaction transaction = new Transaction(prefix, conditions, writes);
        return call(
                        "a transaction",
                        EtcdLimits.OPERATION_TIMEOUT,
                        client -> transaction.on(client.getKVClient()).commit())
                .isSucceeded();
    }

    @Override
    public long grantLease(Duration ttl) {
        if (!ttl.isPositive()) {
            throw new IllegalArgumentException("a lease must last longer than 0 seconds");
        }
        long seconds = ttl.plusSeconds(1).minusNanos(1).toSeconds();
        return call(
                        "creating a lease",
                        EtcdLimits.OPERATION_TIMEOUT,
                        client -> client.getLeaseClient().grant(seconds))
                .getID();
    }

    @Override
    public boolean keepAlive(long leaseId) {
        // jetcd reports a missing lease with an exception of its own.
        return call(
                "renewing a lease",
                EtcdLimits.KEEP_ALIVE_TIMEOUT,
                client ->
                        client.getLeaseClient()
                                .keepAliveOnce(leaseId)
                                .handle((response, failure) -> {
                                    if (failure == null) {
                                        return CompletableFuture.completedFuture(true);
                                    }
                                    return isMissing(failure)
                                            ? CompletableFuture.completedFuture(false)
                                            : CompletableFuture.<Boolean>failedFuture(failure);
                                })
                                .thenCompose(Function.identity()));
    }

    private static boolean isMissing(Throwable failure) {
        for (Throwable t = failure; t != null; t = t.getCause()) {
            if (t instanceof io.etcd.jetcd.common.exception.EtcdException e
                    && e.getErrorCode() == ErrorCode.NOT_FOUND) {
                return true;
            }
        }
        return false;
    }

    @Override
    public void revoke(long leaseId) {
        call(
                "revoking a lease",
                EtcdLimits.OPERATION_TIMEOUT,
                client -> client.getLeaseClient().revoke(leaseId));
    }

    /** Makes a call and waits for its result. */
    private <T> T call(
            String operation, Duration limit, Function<Client, CompletableFuture<T>> call) {
        Client client = connections.get().client();
        // Its time begins now, not when a thread gets to it.
        Context.CancellableContext context =
                Context.current().withDeadlineAfter(limit.toNanos(), TimeUnit.NANOSECONDS, timer);
        Executor starting = context.fixedContextExecutor(starter);
        try {
            return CompletableFuture.supplyAsync(() -> call.apply(client), starting)
                    .thenCompose(Function.identity())
                    .get(limit.plus(GRACE).toMillis(), TimeUnit.MILLISECONDS);
        } catch (ExecutionException | RejectedExecutionException e) {
            throw Failures.toException(operation, e);
        } catch (TimeoutException e) {
            throw new EtcdTimeoutException(operation + " has not ended in time", e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new EtcdTimeoutException(operation + " was interrupted", e);
        } finally {
            // The caller gets no other result after this, so nothing may be sent any more.
            context.cancel(null);
        }
    }

    @Override
    public AutoCloseable watch(long fromRevision, WatchHandler handler) {
        if (fromRevision <= 0) {
            // ETCD would start with the current revision, and changes would be missing.
            throw new IllegalArgumentException("not a revision: " + fromRevision);
        }
        EtcdConnection connection = connections.get();
        ByteSequence key = Bytes.of(prefix);
        EtcdWatch watch = new EtcdWatch(prefix, fromRevision, handler, timer, watches::remove);
        watches.add(watch);
        try {
            watch.start(connection, key);
        } catch (RuntimeException e) {
            watch.close();
            throw Failures.toException("watching", e);
        }
        if (closed) {
            // The store may have missed it.
            watch.close();
            throw new IllegalStateException("the store is closed");
        }
        return watch;
    }

    @Override
    public void close() {
        closed = true;
        Closing closing = new Closing();
        List<EtcdWatch> open = List.copyOf(watches);
        open.forEach(EtcdWatch::stop);
        connections.close();
        timer.shutdownNow();
        starter.shutdownNow();
        open.forEach(watch -> watch.awaitEnd(closing));
    }
}

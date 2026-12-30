// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.sink.http;

import com.delaymesh.spi.DeliveryResult;
import com.delaymesh.spi.TargetNotAllowedException;
import java.net.InetAddress;
import java.net.UnknownHostException;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.SynchronousQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import okhttp3.Dns;

/**
 * Finds and checks the addresses that OkHttp connects to.
 *
 * <p>A lookup cannot be interrupted, so it has a thread of its own that nobody has to wait for.
 */
final class NameResolver implements Dns, AutoCloseable {
    static final int MAX_LOOKUPS = 200;

    /** Asks the system for the addresses of a name. */
    interface Lookup {
        InetAddress[] find(String name) throws UnknownHostException;
    }

    /** Ends a call with the given result. OkHttp only expects this type of exception. */
    static final class LookupFailedException extends UnknownHostException {
        private final transient DeliveryResult result;

        LookupFailedException(DeliveryResult result) {
            this.result = result;
        }

        DeliveryResult result() {
            return result;
        }
    }

    private final Lookup lookup;
    private final TargetPolicy policy;

    /** One thread for each name. There is no queue: a name that has to wait would be too late. */
    private final ExecutorService threads =
            new ThreadPoolExecutor(
                    0,
                    MAX_LOOKUPS,
                    10,
                    TimeUnit.SECONDS,
                    new SynchronousQueue<>(),
                    Thread.ofPlatform().daemon().name("dm-http-dns-", 0).factory());

    /** The running lookups. Those who need the same name wait for the same one. */
    private final Map<String, CompletableFuture<List<InetAddress>>> running =
            new ConcurrentHashMap<>();

    /** When the current call has to end. OkHttp calls {@link #lookup} in the thread of the call. */
    private final ThreadLocal<Long> deadline = new ThreadLocal<>();

    NameResolver(Lookup lookup, TargetPolicy policy) {
        this.lookup = lookup;
        this.policy = policy;
    }

    /** Sets the {@link System#nanoTime} until which this thread waits for lookups. */
    void setDeadline(long nanoTime) {
        deadline.set(nanoTime);
    }

    void clearDeadline() {
        deadline.remove();
    }

    @Override
    public List<InetAddress> lookup(String name) throws UnknownHostException {
        List<InetAddress> addresses = await(find(name));
        try {
            policy.check(new Host(name, null), addresses);
        } catch (TargetNotAllowedException e) {
            throw new LookupFailedException(HttpResults.notAllowed(e));
        }
        return addresses;
    }

    private CompletableFuture<List<InetAddress>> find(String name) {
        CompletableFuture<List<InetAddress>> mine = new CompletableFuture<>();
        CompletableFuture<List<InetAddress>> other = running.putIfAbsent(name, mine);
        if (other != null) {
            return other;
        }
        try {
            threads.execute(() -> run(name, mine));
        } catch (RejectedExecutionException e) {
            running.remove(name);
            mine.completeExceptionally(e);
        }
        return mine;
    }

    private void run(String name, CompletableFuture<List<InetAddress>> result) {
        List<InetAddress> addresses;
        try {
            addresses = List.of(lookup.find(name));
        } catch (UnknownHostException | RuntimeException | Error e) {
            running.remove(name);
            result.completeExceptionally(e);
            return;
        }
        // Removed first, so that the next delivery does not get an answer that is over.
        running.remove(name);
        result.complete(addresses);
    }

    private List<InetAddress> await(CompletableFuture<List<InetAddress>> result)
            throws LookupFailedException {
        try {
            return result.get(deadline.get() - System.nanoTime(), TimeUnit.NANOSECONDS);
        } catch (TimeoutException e) {
            throw new LookupFailedException(HttpResults.TIMEOUT);
        } catch (ExecutionException e) {
            throw new LookupFailedException(HttpResults.DNS_FAILED);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new LookupFailedException(HttpResults.DNS_FAILED);
        }
    }

    @Override
    public void close() {
        threads.shutdownNow();
    }
}

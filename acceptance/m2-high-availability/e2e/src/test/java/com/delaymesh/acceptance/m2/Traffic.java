// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.m2;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.IntSupplier;
import java.util.stream.Collectors;

/** Submits a message every 50 ms, to a node that the test chooses each time. */
final class Traffic implements AutoCloseable {
    private final Cluster cluster;
    private final IntSupplier target;
    private final Set<String> accepted = ConcurrentHashMap.newKeySet();
    private final AtomicInteger rejected = new AtomicInteger();
    private final Thread thread;
    private volatile boolean stopped;
    private volatile long longestGap;
    private volatile Throwable error;

    Traffic(Cluster cluster, IntSupplier target) {
        this.cluster = cluster;
        this.target = target;
        thread = Thread.ofVirtual().unstarted(this::run);
        thread.setUncaughtExceptionHandler((ignored, e) -> error = e);
        thread.start();
    }

    private void run() {
        long last = System.currentTimeMillis();
        while (!stopped) {
            Node.Reply reply =
                    cluster.node(target.getAsInt()).submit(1, "\"destination\": \"a\"", null);
            long now = System.currentTimeMillis();
            if (reply.status() == 201) {
                accepted.add(reply.text("message_id"));
                longestGap = Math.max(longestGap, now - last);
                last = now;
            } else {
                // A certain or an unknown failure while the Leader changes, but no other answer.
                assertEquals(503, reply.status(), () -> reply.body().toString());
                rejected.incrementAndGet();
            }
            Waiting.sleep(50);
        }
    }

    int rejected() {
        return rejected.get();
    }

    /** What has been accepted until now. */
    Set<String> accepted() {
        return Set.copyOf(accepted);
    }

    /** The longest time between two messages that were accepted. */
    long longestGap() {
        return longestGap;
    }

    /** Ends the traffic, and checks that every accepted message has been delivered. */
    Map<String, List<Delivery>> finish() {
        close();
        assertTrue(accepted.size() > 20, () -> "only " + accepted.size() + " messages");
        // One that waits for a retry or for the end of a lease is found within a minute.
        Waiting.until(90, () -> deliveries().keySet().containsAll(accepted));
        Map<String, List<Delivery>> deliveries = new HashMap<>(deliveries());
        deliveries.keySet().retainAll(accepted);
        return deliveries;
    }

    private Map<String, List<Delivery>> deliveries() {
        return cluster.node(1).deliveries().stream()
                .collect(Collectors.groupingBy(Delivery::messageId));
    }

    @Override
    public void close() {
        stopped = true;
        try {
            thread.join();
        } catch (InterruptedException e) {
            throw new IllegalStateException(e);
        }
        if (error != null) {
            throw new AssertionError("the traffic has stopped", error);
        }
    }
}

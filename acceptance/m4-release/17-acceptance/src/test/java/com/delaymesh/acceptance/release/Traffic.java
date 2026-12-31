// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.release;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Supplier;

/** Submits about 20 messages per second that are due one second later. */
final class Traffic implements AutoCloseable {
    private final Cluster cluster;
    private final Supplier<Node> target;
    private final Set<String> accepted = ConcurrentHashMap.newKeySet();
    private final Thread thread;
    private volatile boolean stopped;
    private volatile Throwable error;

    Traffic(Cluster cluster, Supplier<Node> target) {
        this.cluster = cluster;
        this.target = target;
        thread = Thread.ofVirtual().unstarted(this::run);
        thread.setUncaughtExceptionHandler((ignored, e) -> error = e);
        thread.start();
    }

    private void run() {
        String body = Node.body(1, cluster.http("traffic"), "aGk=");
        while (!stopped) {
            Node.Reply reply = target.get().submit(body);
            if (reply.status() == 201) {
                accepted.add(reply.id());
            } else {
                // Refused, or it is unknown whether it was accepted. No other answer is right.
                assertEquals(503, reply.status(), () -> reply.body().toString());
            }
            Waiting.sleep(50);
        }
    }

    /** What has been accepted until now. */
    Set<String> accepted() {
        return Set.copyOf(accepted);
    }

    /** The longest time between two deliveries that followed each other. */
    long longestGap() {
        long[] times =
                accepted.stream()
                        .mapToLong(id -> cluster.receiver.of(id).getFirst().time())
                        .sorted()
                        .toArray();
        long gap = 0;
        for (int i = 1; i < times.length; i++) {
            gap = Math.max(gap, times[i] - times[i - 1]);
        }
        return gap;
    }

    /** Ends the traffic, and waits until everything that was accepted has been delivered. */
    void finish() {
        close();
        assertTrue(accepted.size() > 20, () -> "only " + accepted.size() + " messages");
        cluster.receives(accepted, 60);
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

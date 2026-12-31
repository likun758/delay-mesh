// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.release;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Supplier;

/**
 * Submits about 20 messages per second that are due one second later. They get into all time
 * wheels, so one that stands still is not noticed by the gap between the deliveries, but by the
 * delay of its messages.
 */
final class Traffic implements AutoCloseable {
    private final Cluster cluster;
    private final Supplier<Node> target;

    /** When each message is due. */
    private final Map<String, Long> accepted = new ConcurrentHashMap<>();

    private final AtomicLong longestAnswer = new AtomicLong();
    private final AtomicInteger refused = new AtomicInteger();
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
            Node node = target.get();
            long begin = System.nanoTime();
            Node.Reply reply = node.submit(body);
            longestAnswer.accumulateAndGet(
                    TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - begin), Math::max);
            if (reply.status() == 201) {
                accepted.put(reply.id(), reply.body().get("deliver_at").asLong());
            } else {
                // Refused, or it is unknown whether it was accepted. No other answer is right.
                assertEquals(503, reply.status(), () -> reply.body().toString());
                refused.incrementAndGet();
            }
            Waiting.sleep(50);
        }
    }

    /** What has been accepted until now. */
    Set<String> accepted() {
        return Set.copyOf(accepted.keySet());
    }

    int refused() {
        return refused.get();
    }

    /** How long after its due time the latest message was received for the first time. */
    long longestDelay() {
        return accepted.entrySet().stream()
                .mapToLong(message ->
                        cluster.receiver.of(message.getKey()).getFirst().time()
                                - message.getValue())
                .max()
                .getAsLong();
    }

    /** The longest time that a submission took, in milliseconds. */
    long longestAnswer() {
        return longestAnswer.get();
    }

    /** Ends the traffic, and waits until everything that was accepted has been delivered. */
    void finish() {
        close();
        assertTrue(accepted.size() > 20, () -> "only " + accepted.size() + " messages");
        cluster.receives(accepted.keySet(), 60);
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

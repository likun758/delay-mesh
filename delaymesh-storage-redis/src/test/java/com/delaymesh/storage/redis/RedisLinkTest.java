// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.storage.redis;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTimeout;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.lettuce.core.RedisConnectionException;
import io.lettuce.core.RedisException;
import io.lettuce.core.api.StatefulRedisConnection;
import java.lang.reflect.Proxy;
import java.time.Duration;
import java.util.Iterator;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;
import org.junit.jupiter.api.Test;

class RedisLinkTest {
    private final AtomicInteger attempts = new AtomicInteger();
    private final AtomicInteger closed = new AtomicInteger();
    private final CountDownLatch attemptInBackground = new CountDownLatch(1);

    /** A connection to a cluster was closed right after it had been opened. */
    @Test
    void waitsForAnotherConnectionIfTheFirstOneIsLost() {
        RedisLink link = link(this::lost, this::working);
        link.start();
        assertEquals(2, attempts.get());
        assertEquals(3, closed.get(), "the lost connections are not closed");
        link.close();
    }

    @Test
    void continuesInTheBackgroundIfTheSecondConnectionIsLostToo() throws InterruptedException {
        RedisLink link = link(this::lost, this::lost, this::blocked);
        assertTimeout(Duration.ofSeconds(3), link::start);
        assertTrue(attemptInBackground.await(10, TimeUnit.SECONDS));
        link.close();
    }

    @Test
    void doesNotWaitIfRedisCannotBeReached() throws InterruptedException {
        RedisLink link =
                link(
                        () -> {
                            throw new RedisConnectionException("refused");
                        },
                        this::blocked);
        assertTimeout(Duration.ofSeconds(3), link::start);
        assertTrue(attemptInBackground.await(10, TimeUnit.SECONDS));
        link.close();
    }

    @Test
    void theSecondServerCanBeTooOld() {
        RedisLink link =
                link(
                        this::lost,
                        () -> {
                            throw new UnsupportedRedisException("too old");
                        });
        assertThrows(IllegalStateException.class, link::start);
        link.close();
    }

    /** Longer than the start may wait. */
    private RedisSession blocked() {
        attemptInBackground.countDown();
        try {
            Thread.sleep(Duration.ofMinutes(1));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        throw new RedisConnectionException("closed");
    }

    private RedisSession lost() {
        StatefulRedisConnection<String, String> connection = lostConnection();
        return new RedisSession(connection, connection, connection, List.of(connection));
    }

    /** Without a server, there is nothing to check. */
    private RedisSession working() {
        StatefulRedisConnection<String, String> connection = lostConnection();
        return new RedisSession(connection, connection, connection, List.of());
    }

    private RedisLink link(Supplier<RedisSession> first, Supplier<RedisSession> second) {
        return link(first, second, this::blocked);
    }

    private RedisLink link(
            Supplier<RedisSession> first,
            Supplier<RedisSession> second,
            Supplier<RedisSession> third) {
        Iterator<Supplier<RedisSession>> results = List.of(first, second, third).iterator();
        return new RedisLink(
                new RedisConnector() {
                    @Override
                    public RedisSession connect() {
                        attempts.incrementAndGet();
                        return results.next().get();
                    }

                    @Override
                    public void close() {}
                });
    }

    @SuppressWarnings("unchecked") // A proxy cannot know the type arguments.
    private StatefulRedisConnection<String, String> lostConnection() {
        return (StatefulRedisConnection<String, String>)
                Proxy.newProxyInstance(
                        RedisLinkTest.class.getClassLoader(),
                        new Class<?>[] {StatefulRedisConnection.class},
                        (proxy, method, arguments) -> {
                            if (method.getName().equals("closeAsync")) {
                                closed.incrementAndGet();
                                return CompletableFuture.completedFuture(null);
                            }
                            throw new RedisException("Currently not connected");
                        });
    }
}

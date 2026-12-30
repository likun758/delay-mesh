// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.storage.redis;

import static com.delaymesh.storage.redis.Messages.command;
import static com.delaymesh.storage.redis.Messages.lease;
import static com.delaymesh.storage.redis.Messages.ref;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.delaymesh.spi.storage.IdempotencyRecord;
import com.delaymesh.spi.storage.StorageException;
import com.delaymesh.spi.storage.StorageTimeoutException;
import com.delaymesh.spi.storage.StorageUnavailableException;
import io.lettuce.core.api.sync.RedisCommands;
import java.time.Clock;
import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/** How failures of Redis are reported, and that the plugin recovers from them. */
class FailureIT {
    private static final Duration START_LIMIT = Duration.ofSeconds(5);
    private static final Duration CLOSE_LIMIT = Duration.ofSeconds(5);

    private static RedisServers servers;

    private RedisStoragePlugin storage;

    @BeforeAll
    static void start() {
        servers = RedisServers.standalone(RedisServers.LATEST);
    }

    @AfterAll
    static void stop() {
        servers.close();
    }

    @BeforeEach
    void open() {
        storage = servers.openWithTimeWheels();
    }

    @AfterEach
    void close() {
        storage.close();
    }

    /** Redis 5 reports the errors of a command in a script in another format. */
    @ParameterizedTest
    @ValueSource(strings = {RedisServers.OLDEST, RedisServers.LATEST})
    void aRejectedScriptWasNotExecuted(String image) {
        try (RedisServers other = RedisServers.standalone(image);
                RedisStoragePlugin plugin = other.openWithTimeWheels()) {
            RedisCommands<String, String> redis = other.commands(0);
            redis.configSet("maxmemory", "1");
            StorageException e =
                    assertThrows(
                            StorageUnavailableException.class,
                            () -> plugin.create(command(ref(1)), 1));
            assertEquals("create: Redis has replied OOM", e.getMessage());
            redis.configSet("maxmemory", "0");
            plugin.create(command(ref(1)), 1);

            redis.replicaof("127.0.0.1", 1);
            e =
                    assertThrows(
                            StorageUnavailableException.class,
                            () -> plugin.claim(ref(1), lease("a"), 1));
            assertEquals("claim: Redis has replied READONLY", e.getMessage());
            redis.replicaofNoOne();
            Await.untilItWorks(() -> plugin.claim(ref(1), lease("a"), 1).orElseThrow());
        }
    }

    @Test
    void anErrorWithinAScriptLeavesTheResultUnknown() {
        String cluster = RedisServers.newClusterName();
        try (RedisStoragePlugin other =
                RedisServers.open(servers.config(), cluster, Clock.systemUTC())) {
            servers.commands(0).set(new RedisKeys(cluster).idempotency("k"), "not a hash");
            IdempotencyRecord record = new IdempotencyRecord("k", "1-1", 1, "f");
            StorageException e =
                    assertThrows(
                            StorageTimeoutException.class, () -> other.replace(record, record));
            assertTrue(e.getMessage().startsWith("replace: Redis has replied"), e::getMessage);
        }
    }

    @Test
    void scriptsAreLoadedAgain() {
        servers.commands(0).scriptFlush();
        storage.create(command(ref(1)), 1);
        assertTrue(storage.claim(ref(1), lease("a"), 1).isPresent());
    }

    @Test
    void aRestartIsAShortInterruption() {
        storage.create(command(ref(1)), 1);
        servers.kill();
        try {
            Await.until(
                    "the connection is broken",
                    () -> {
                        try {
                            storage.create(command(ref(2)), 1);
                            return false;
                        } catch (StorageUnavailableException e) {
                            return true;
                        } catch (StorageTimeoutException e) {
                            return false;
                        }
                    });
        } finally {
            servers.startAgain();
        }
        Await.untilItWorks(() -> storage.claim(ref(1), lease("a"), 1).orElseThrow());
    }

    @Test
    void aRedisThatDoesNotAnswerLeavesTheResultOfAWriteUnknown() {
        storage.create(command(ref(1)), 1);
        servers.pause();
        try {
            assertThrows(StorageTimeoutException.class, () -> storage.create(command(ref(2)), 1));
            // These read first, and never get to the write.
            assertThrows(StorageUnavailableException.class, () -> storage.cancel(ref(1), 1));
        } finally {
            servers.resume();
        }
        Await.untilItWorks(() -> storage.claim(ref(1), lease("a"), 1).orElseThrow());
    }

    @Test
    void anInterruptedWriteHasAnUnknownResult() {
        Thread.currentThread().interrupt();
        assertThrows(StorageTimeoutException.class, () -> storage.create(command(ref(1)), 1));
        assertTrue(Thread.interrupted());
    }

    @Test
    void startsAndClosesWithoutRedis() {
        servers.kill();
        try {
            RedisStoragePlugin early =
                    assertTimeoutPreemptively(START_LIMIT, FailureIT::openPlugin);
            assertThrows(StorageUnavailableException.class, early::loadMeta);
            assertTimeoutPreemptively(CLOSE_LIMIT, early::close);
            assertThrows(StorageUnavailableException.class, early::loadMeta);
            early.close();

            storage.close();
            storage = openPlugin();
        } finally {
            servers.startAgain();
        }
        Await.untilItWorks(storage::loadMeta);
    }

    private static RedisStoragePlugin openPlugin() {
        return RedisServers.open(
                servers.config(), RedisServers.newClusterName(), Clock.systemUTC());
    }

    @Test
    void aWrongPasswordIsNotShown() {
        Map<String, String> config = new HashMap<>(servers.config());
        config.put("password", "wrong-secret");
        try (RedisStoragePlugin other =
                RedisServers.open(config, RedisServers.newClusterName(), Clock.systemUTC())) {
            Throwable e = assertThrows(StorageUnavailableException.class, other::loadMeta);
            for (Throwable t = e; t != null; t = t.getCause()) {
                assertFalse(t.toString().contains("secret"), t::toString);
            }
        }
    }

    @Test
    void rejectsAnOldVersion() {
        try (RedisServers old = RedisServers.standalone(RedisServers.UNSUPPORTED)) {
            RedisStoragePlugin plugin = new RedisStoragePlugin();
            assertThrows(
                    IllegalStateException.class,
                    () ->
                            plugin.init(
                                    new RedisServers.Context(
                                            "c", old.config(), Clock.systemUTC())));
            plugin.close();
            RedisCommands<String, String> redis = old.commands(0);
            Await.until(
                    "only the connection of this test is left",
                    () -> redis.clientList().lines().count() == 1);
        }
    }

    @Test
    void closingEndsAllConnections() {
        storage.close();
        RedisCommands<String, String> redis = servers.commands(0);
        long before = redis.clientList().lines().count();
        RedisStoragePlugin other = openPlugin();
        assertEquals(before + 3, redis.clientList().lines().count());
        other.close();
        Await.until(
                "the connections are closed", () -> redis.clientList().lines().count() == before);
    }
}

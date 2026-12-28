// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.storageredis;

import static com.delaymesh.acceptance.storageredis.Messages.WHEEL;
import static com.delaymesh.acceptance.storageredis.Messages.command;
import static com.delaymesh.acceptance.storageredis.Messages.lease;
import static com.delaymesh.acceptance.storageredis.Messages.ref;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.delaymesh.spi.storage.CreateResult;
import com.delaymesh.spi.storage.StorageException;
import com.delaymesh.spi.storage.StoragePlugin;
import com.delaymesh.spi.storage.StorageTimeoutException;
import com.delaymesh.spi.storage.StorageUnavailableException;
import com.delaymesh.spi.storage.TimeWheelMeta;
import io.lettuce.core.AclSetuserArgs;
import io.lettuce.core.RedisException;
import io.lettuce.core.api.sync.RedisCommands;
import java.time.Clock;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** Checks 4 and 9: how failures are classified, and that the plugin recovers from them. */
class FailureTest {
    private static final Duration RECOVERY = Duration.ofSeconds(15);

    private static RedisServers servers;

    private final String cluster = RedisServers.newClusterName();
    private StoragePlugin storage;
    private int nextId = 1;

    @BeforeAll
    static void start() {
        servers = RedisServers.standalone("redis:8.12.2");
    }

    @AfterAll
    static void stop() {
        servers.close();
    }

    @BeforeEach
    void open() {
        storage = open(servers.config());
        Messages.takeOver(storage);
    }

    @AfterEach
    void close() {
        storage.close();
    }

    private StoragePlugin open(Map<String, String> config) {
        return RedisServers.open(config, cluster, Clock.systemUTC());
    }

    @Test
    void repliesThatNothingWasExecuted() {
        checkReplies(servers.commands(0));

        RedisCommands<String, String> redis = servers.commands(0);
        redis.configSet("min-replicas-to-write", "1");
        try {
            assertAllUnavailable();
        } finally {
            redis.configSet("min-replicas-to-write", "0");
        }
        assertCreated();
    }

    /**
     * Before Redis 7, the errors inside a script have another format. In Redis 5,
     * min-replicas-to-write does not apply to scripts.
     */
    @Test
    void repliesOfRedis5ThatNothingWasExecuted() {
        try (RedisServers old = RedisServers.standalone("redis:5.0")) {
            storage.close();
            storage = open(old.config());
            Messages.takeOver(storage);
            checkReplies(old.commands(0));
        }
    }

    private void checkReplies(RedisCommands<String, String> redis) {
        storage.create(command(ref(1_000), System.currentTimeMillis()), 1);
        try {
            redis.configSet("maxmemory", "1");
            // Not claiming, which Redis may still allow, because it first removes something.
            assertCreatingUnavailable();
            redis.configSet("maxmemory", "0");
            assertCreated();

            redis.replicaof("127.0.0.1", 1);
            assertAllUnavailable();
        } finally {
            redis.configSet("maxmemory", "0");
            redis.replicaofNoOne();
        }
        assertRecovers();
        assertEquals(0, storage.findState(ref(1_000)).orElseThrow().attempt());
    }

    private void assertAllUnavailable() {
        assertCreatingUnavailable();
        waitForConnection();
        assertThrows(
                StorageUnavailableException.class, () -> storage.claim(ref(1_000), lease("a"), 1));
    }

    private void assertCreatingUnavailable() {
        int id = nextId++;
        waitForConnection();
        assertThrows(StorageUnavailableException.class, () -> create(id));
        waitForConnection();
        assertThrows(
                StorageUnavailableException.class,
                () -> storage.saveTimeWheel(new TimeWheelMeta("9", "tw9-0"), 10));
    }

    /**
     * A connection to a server that is no master is closed. Whether a command that meets this
     * moment has been sent is unknown, which is not what these tests are about.
     */
    private void waitForConnection() {
        Waiting.until(
                RECOVERY,
                () -> {
                    try {
                        return storage.findState(ref(1_000)).isPresent();
                    } catch (StorageUnavailableException e) {
                        return false;
                    }
                },
                "connected again");
    }

    /** A script may have written something before its error. */
    @Test
    void anUnexpectedReplyIsNotACertainFailure() {
        assertCreated();
        servers.commands(0).set(Consistency.prefix(cluster) + "inflight", "not a sorted set");
        assertThrows(StorageTimeoutException.class, () -> storage.claim(ref(1), lease("a"), 1));
    }

    @Test
    void scriptsAreLoadedAgain() {
        assertCreated();
        servers.commands(0).scriptFlush();
        assertCreated();
        assertTrue(storage.claim(ref(1), lease("a"), 1).isPresent());
    }

    @Test
    void aRestartIsAShortInterruption() {
        assertCreated();
        servers.stop();
        Waiting.sleep(500);
        assertNotExecutedAndFast(storage);
        servers.startAgain();
        assertRecovers();
        assertTrue(storage.findState(ref(1)).isPresent());
        assertTrue(storage.claim(ref(1), lease("a"), 1).isPresent());
    }

    @Test
    void aRedisThatDoesNotAnswerLeavesTheResultUnknown() {
        assertCreated();
        int id = nextId++;
        servers.pause();
        try {
            long start = System.nanoTime();
            assertThrows(StorageTimeoutException.class, () -> create(id));
            Duration time = Duration.ofNanos(System.nanoTime() - start);
            assertTrue(time.toMillis() < 3_000, () -> "took " + time);
            // They have to read first, so that nothing has been written.
            assertThrows(
                    StorageUnavailableException.class, () -> storage.claim(ref(1), lease("a"), 1));
            assertThrows(StorageUnavailableException.class, () -> storage.cancel(ref(1), 1));
        } finally {
            servers.resume();
        }
        assertRecovers();
    }

    @Test
    void startsWithoutRedis() {
        servers.stop();
        StoragePlugin early;
        try {
            long start = System.nanoTime();
            early = open(servers.config());
            Duration time = Duration.ofNanos(System.nanoTime() - start);
            assertTrue(time.toMillis() < 6_000, () -> "init took " + time);
            assertNotExecutedAndFast(early);
            // Not empty, as if there were no time wheels.
            assertThrows(StorageUnavailableException.class, early::loadMeta);
        } finally {
            servers.startAgain();
        }
        try (early) {
            Waiting.until(RECOVERY, () -> works(early), "connected later");
            assertEquals(1, early.currentEpoch(WHEEL));
        }
    }

    @Test
    void closesWithoutRedis() {
        servers.stop();
        try {
            long start = System.nanoTime();
            storage.close();
            storage.close();
            Duration time = Duration.ofNanos(System.nanoTime() - start);
            assertTrue(time.toMillis() < 6_000, () -> "close took " + time);
        } finally {
            servers.startAgain();
        }
        Waiting.until(RECOVERY, FailureTest::redisAnswers, "Redis has started");
    }

    private static boolean redisAnswers() {
        try {
            return servers.commands(0).ping().equals("PONG");
        } catch (RuntimeException e) {
            return false;
        }
    }

    @Test
    void aWrongPasswordIsNotShown() {
        Map<String, String> config = new HashMap<>(servers.config());
        config.put("password", "wrong-Pt55");
        try (StoragePlugin other = open(config)) {
            StorageUnavailableException e =
                    assertThrows(
                            StorageUnavailableException.class,
                            () -> other.create(command(ref(1), System.currentTimeMillis()), 1));
            for (Throwable t = e; t != null; t = t.getCause()) {
                assertTrue(!t.toString().contains("Pt55"), t::toString);
            }
        }
    }

    @Test
    void anOldVersionIsRejected() {
        try (RedisServers old = RedisServers.standalone("redis:4.0")) {
            // Section 4.1: the start fails.
            assertThrows(IllegalStateException.class, () -> open(old.config()).close());
        }
    }

    @Test
    void anOldVersionIsNotUsedAfterALateConnection() {
        try (RedisServers old = RedisServers.standalone("redis:4.0")) {
            old.stop();
            try (StoragePlugin late = open(old.config())) {
                old.startAgain();
                Waiting.until(
                        RECOVERY,
                        () -> {
                            try {
                                return old.commands(0).ping().equals("PONG");
                            } catch (RedisException e) {
                                return false;
                            }
                        },
                        "Redis has started");
                for (int i = 0; i < 30; i++) {
                    assertNotExecutedAndFast(late);
                    Waiting.sleep(100);
                }
            }
        }
    }

    @Test
    void usesTheConfiguredUser() {
        servers.commands(0)
                .aclSetuser(
                        "delaymesh",
                        AclSetuserArgs.Builder.on()
                                .addPassword("password-Rt28")
                                .allKeys()
                                .allCommands());
        Map<String, String> config = new HashMap<>(servers.config());
        config.put("username", "delaymesh");
        config.put("password", "password-Rt28");
        try (StoragePlugin other = open(config)) {
            assertEquals(1, other.currentEpoch(WHEEL));
        }
    }

    private void assertNotExecutedAndFast(StoragePlugin plugin) {
        List<Runnable> writes =
                List.of(
                        () -> plugin.create(command(ref(nextId++), System.currentTimeMillis()), 1),
                        () -> plugin.claim(ref(1), lease("x"), 1),
                        () -> plugin.takeOver(WHEEL, 1));
        for (Runnable write : writes) {
            long start = System.nanoTime();
            assertThrows(StorageUnavailableException.class, write::run);
            Duration time = Duration.ofNanos(System.nanoTime() - start);
            assertTrue(time.toMillis() < 1_500, () -> "took " + time);
        }
    }

    private CreateResult create(int id) {
        return storage.create(command(ref(id), System.currentTimeMillis()), 1);
    }

    private void assertCreated() {
        assertEquals(CreateResult.Type.CREATED, create(nextId++).type());
    }

    private void assertRecovers() {
        Waiting.until(RECOVERY, () -> works(storage), "Redis is used again");
        assertCreated();
    }

    private static boolean works(StoragePlugin plugin) {
        try {
            plugin.takeOver(WHEEL, 1);
            return true;
        } catch (StorageException e) {
            return false;
        }
    }
}

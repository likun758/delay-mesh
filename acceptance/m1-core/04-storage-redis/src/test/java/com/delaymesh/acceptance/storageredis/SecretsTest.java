// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.storageredis;

import static com.delaymesh.acceptance.storageredis.Messages.WHEEL;
import static com.delaymesh.acceptance.storageredis.Messages.command;
import static com.delaymesh.acceptance.storageredis.Messages.failure;
import static com.delaymesh.acceptance.storageredis.Messages.lease;
import static com.delaymesh.acceptance.storageredis.Messages.ref;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.delaymesh.spi.storage.StorageException;
import com.delaymesh.spi.storage.StoragePlugin;
import java.io.PrintWriter;
import java.io.StringWriter;
import java.time.Clock;
import java.time.Duration;
import java.util.List;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;
import java.util.logging.SimpleFormatter;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.api.parallel.Isolated;

/** Check 10: logs show neither the password nor the content of a message. */
@Isolated("looks at all logs of the process")
class SecretsTest {
    private final Queue<String> logs = new ConcurrentLinkedQueue<>();

    @Test
    void areNotLogged() {
        Logger root = Logger.getLogger("");
        // All details of DelayMesh, and what a production system shows of the libraries.
        Logger own = Logger.getLogger("com.delaymesh");
        Handler handler =
                new Handler() {
                    private final SimpleFormatter formatter = new SimpleFormatter();

                    @Override
                    public void publish(LogRecord record) {
                        logs.add(formatter.format(record));
                    }

                    @Override
                    public void flush() {}

                    @Override
                    public void close() {}
                };
        handler.setLevel(Level.ALL);
        own.setLevel(Level.ALL);
        root.addHandler(handler);
        try (RedisServers servers = RedisServers.standalone("redis:8.12.2")) {
            servers.commands(0).configSet("maxmemory-policy", "allkeys-lru");
            String cluster = RedisServers.newClusterName();
            StoragePlugin storage = RedisServers.open(servers.config(), cluster, Clock.systemUTC());
            assertClean(storage.toString());
            Messages.takeOver(storage);
            storage.create(command(ref(1), System.currentTimeMillis()), 1);
            storage.claim(ref(1), lease("a"), 1).orElseThrow();
            storage.complete(failure(ref(1), "a"));
            Waiting.until(
                    Duration.ofSeconds(5),
                    () -> logs.stream().anyMatch(log -> log.contains("maxmemory-policy")),
                    "a warning about the eviction policy");

            // The content has expired, but the index has not.
            storage.create(command(ref(2), System.currentTimeMillis()), 1);
            String prefix = Consistency.prefix(cluster);
            servers.commands(0).del(prefix + "msg:1-2");
            int before = logs.size();
            assertTrue(storage.claim(ref(2), lease("b"), 1).isEmpty());
            assertTrue(logs.stream().skip(before).anyMatch(log -> log.contains("1-2")), "no log");
            assertTrue(
                    servers.commands(0).keys(prefix + "bkt:*").stream()
                            .noneMatch(key -> servers.commands(0).zscore(key, "1-2") != null),
                    "still in the index");
            assertTrue(storage.stat(WHEEL).pending() == 0, "still counted");
            storage.create(command(ref(3), System.currentTimeMillis()), 1);
            servers.pause();
            failToWrite(storage);
            servers.resume();
            servers.stop();
            Waiting.sleep(2_000);
            failToWrite(storage);
            storage.close();
        } finally {
            root.removeHandler(handler);
            own.setLevel(null);
        }
        logs.forEach(SecretsTest::assertClean);
    }

    /** Adds the exceptions to the logs, because the callers of the plugin log them. */
    private void failToWrite(StoragePlugin storage) {
        List<Executable> writes =
                List.of(
                        () -> storage.create(command(ref(4), System.currentTimeMillis()), 1),
                        () -> storage.claim(ref(3), lease("c"), 1),
                        () -> storage.complete(failure(ref(3), "c")));
        for (Executable write : writes) {
            StorageException e = assertThrows(StorageException.class, write);
            StringWriter text = new StringWriter();
            e.printStackTrace(new PrintWriter(text));
            logs.add(text.toString());
        }
    }

    private static void assertClean(String text) {
        for (String secret : List.of(RedisServers.PASSWORD, "config-Zq81", "payload-Xw47")) {
            assertFalse(text.contains(secret), () -> "shows " + secret + ": " + text);
        }
    }
}

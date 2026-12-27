// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.storageredis;

import static com.delaymesh.acceptance.storageredis.Messages.command;
import static com.delaymesh.acceptance.storageredis.Messages.failure;
import static com.delaymesh.acceptance.storageredis.Messages.lease;
import static com.delaymesh.acceptance.storageredis.Messages.ref;
import static com.delaymesh.acceptance.storageredis.Messages.retry;
import static com.delaymesh.acceptance.storageredis.Messages.success;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.delaymesh.spi.storage.DeliveryLease;
import com.delaymesh.spi.storage.IdempotencyRecord;
import com.delaymesh.spi.storage.StoragePlugin;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Queue;
import java.util.Set;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.junit.jupiter.api.Test;

/** Check 5: a script uses only the keys that were passed to it, which Redis Cluster requires. */
class ScriptKeysTest {
    private static final Pattern ARGUMENT = Pattern.compile("\"((?:[^\"\\\\]|\\\\.)*+)\"");

    private final Queue<String> lines = new ConcurrentLinkedQueue<>();

    @Test
    void scriptsUseOnlyTheirKeys() throws Exception {
        try (RedisServers servers = RedisServers.standalone("redis:8.12.2");
                Socket monitor = new Socket("127.0.0.1", servers.port());
                StoragePlugin storage =
                        RedisServers.open(
                                servers.config(),
                                RedisServers.newClusterName(),
                                Clock.systemUTC())) {
            String start = "AUTH " + RedisServers.PASSWORD + "\r\nMONITOR\r\n";
            monitor.getOutputStream().write(start.getBytes(StandardCharsets.UTF_8));
            Thread.ofVirtual().start(() -> read(monitor));
            Waiting.until(Duration.ofSeconds(5), () -> lines.size() >= 2, "monitoring");
            useEveryScript(storage);
            Waiting.sleep(300);
        }

        int scripts = 0;
        int commands = 0;
        Set<String> allowed = Set.of();
        for (String line : lines) {
            List<String> arguments = arguments(line);
            if (arguments.isEmpty()) {
                continue;
            }
            String name = arguments.getFirst().toLowerCase(Locale.ROOT);
            if (line.contains(" lua] ")) {
                commands++;
                Set<String> declared = allowed;
                assertTrue(
                        arguments.size() > 1 && declared.contains(arguments.get(1)),
                        () -> name + " uses " + arguments.get(1) + " instead of " + declared);
            } else if (name.equals("evalsha") || name.equals("eval")) {
                scripts++;
                int count = Integer.parseInt(arguments.get(2));
                allowed = new HashSet<>(arguments.subList(3, 3 + count));
            }
        }
        assertTrue(scripts >= 13 && commands > scripts, scripts + " scripts, " + commands);
    }

    private static void useEveryScript(StoragePlugin storage) {
        long now = System.currentTimeMillis();
        Messages.takeOver(storage);
        IdempotencyRecord record = new IdempotencyRecord("key", "1-1", now, "print");
        storage.reserve(record);
        storage.reserve(record);
        storage.replace(record, new IdempotencyRecord("key", "1-2", now, "print"));
        for (int id = 1; id <= 4; id++) {
            storage.create(command(ref(id), now), 1);
        }
        storage.cancel(ref(1), 1);
        storage.claim(ref(2), lease("a"), 1);
        storage.complete(retry(ref(2), "a", now));
        storage.claim(ref(2), lease("b"), 1);
        storage.complete(failure(ref(2), "b"));
        storage.redeliver(ref(2), 1);
        storage.claim(ref(3), lease("c"), 1);
        storage.complete(success(ref(3), "c"));
        storage.claim(ref(4), new DeliveryLease("d", now - 1), 1);
        assertTrue(storage.recover(ref(4), "d", 1));
        storage.recount("1", 1);
    }

    private void read(Socket monitor) {
        try (BufferedReader reader =
                new BufferedReader(
                        new InputStreamReader(monitor.getInputStream(), StandardCharsets.UTF_8))) {
            for (String line = reader.readLine(); line != null; line = reader.readLine()) {
                lines.add(line);
            }
        } catch (IOException e) {
            // The test has ended.
        }
    }

    private static List<String> arguments(String line) {
        List<String> arguments = new ArrayList<>();
        Matcher matcher = ARGUMENT.matcher(line);
        while (matcher.find()) {
            arguments.add(matcher.group(1));
        }
        return arguments;
    }
}

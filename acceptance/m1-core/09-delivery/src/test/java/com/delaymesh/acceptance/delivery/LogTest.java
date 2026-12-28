// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.delivery;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.delaymesh.spi.DeliveryResult;
import com.delaymesh.spi.MessageStatus;
import com.delaymesh.spi.storage.StorageTimeoutException;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Base64;
import java.util.HexFormat;
import java.util.List;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;
import java.util.logging.SimpleFormatter;
import org.junit.jupiter.api.Test;

/** Section 9: nothing secret gets into the log, not even if everything is logged. */
class LogTest {
    private static final String CONFIG = "config-Zt55";
    private static final String ANSWER = "answer-Lm42";

    /** The other tests may log at the same time, but nothing of this either. */
    private static final class Recorder extends Handler {
        final Queue<String> lines = new ConcurrentLinkedQueue<>();

        @Override
        public void publish(LogRecord record) {
            lines.add(new SimpleFormatter().format(record));
        }

        @Override
        public void flush() {}

        @Override
        public void close() {}
    }

    @Test
    void theLogContainsNoSecrets() {
        Logger logger = Logger.getLogger("com.delaymesh");
        Level level = logger.getLevel();
        Recorder recorder = new Recorder();
        logger.addHandler(recorder);
        logger.setLevel(Level.ALL);
        try (Fixture f = new Fixture()) {
            f.sinks.behavior =
                    request ->
                            switch (request.messageId()) {
                                case "1-1" -> DeliveryResult.success();
                                case "1-2" -> DeliveryResult.permanent("HTTP_400", ANSWER);
                                case "1-3" -> throw new IllegalStateException(ANSWER);
                                default -> DeliveryResult.retryable("HTTP_503", ANSWER);
                            };
            f.after =
                    (method, arguments) -> {
                        if (method.equals("complete")) {
                            throw new StorageTimeoutException("test", null);
                        }
                    };
            for (int i = 1; i <= 4; i++) {
                f.engine.onDue(f.create("1-" + i, Sinks.TYPE, CONFIG, "a", Fixture.NOW));
            }
            f.engine.onDue(f.create("1-5", "missing", CONFIG, "a", Fixture.NOW));
            for (int i = 1; i <= 5; i++) {
                String id = "1-" + i;
                Waiting.until(5, () -> f.state(id).status() != MessageStatus.DELIVERING);
                Waiting.until(
                        5,
                        () ->
                                f.state(id).status() != MessageStatus.PENDING
                                        || f.state(id).retryCount() == 1);
            }
            f.after = (method, arguments) -> {};
            f.waitUntilIdle();
        } finally {
            logger.removeHandler(recorder);
            logger.setLevel(level);
        }
        // The missing sink has to be reported.
        assertTrue(recorder.lines.stream().anyMatch(line -> line.contains("missing")));
        for (String secret : List.of(Fixture.PAYLOAD, CONFIG, ANSWER)) {
            byte[] bytes = secret.getBytes(StandardCharsets.UTF_8);
            for (String form :
                    List.of(
                            secret,
                            Base64.getEncoder().encodeToString(bytes),
                            HexFormat.of().formatHex(bytes),
                            Arrays.toString(bytes))) {
                for (String line : recorder.lines) {
                    assertFalse(line.contains(form), line);
                }
            }
        }
    }
}

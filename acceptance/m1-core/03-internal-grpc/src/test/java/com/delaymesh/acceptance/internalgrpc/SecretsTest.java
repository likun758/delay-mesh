// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.internalgrpc;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.delaymesh.common.NodeEndpoint;
import com.delaymesh.rpc.LeaderCallException;
import com.delaymesh.rpc.LeaderClients;
import com.delaymesh.rpc.LeaderOperations;
import com.delaymesh.rpc.LeaderRejectedException;
import com.delaymesh.rpc.RpcServer;
import com.delaymesh.spi.storage.CreateCommand;
import java.io.IOException;
import java.io.PrintWriter;
import java.io.StringWriter;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;
import java.util.logging.SimpleFormatter;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Isolated;

/** Check 7: neither logs nor exceptions show the payload or the configuration of the sink. */
@Isolated("looks at all logs of the process")
class SecretsTest {
    private static final String CONFIG = "config-Zq81";
    private static final String PAYLOAD = "payload-Xw47";

    private final Queue<String> logs = new ConcurrentLinkedQueue<>();

    @Test
    void areNotShown() throws IOException {
        Logger root = Logger.getLogger("");
        Level before = root.getLevel();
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
        root.setLevel(Level.ALL);
        root.addHandler(handler);
        try {
            callInDifferentWays();
        } finally {
            root.removeHandler(handler);
            root.setLevel(before);
        }
        assertTrue(!logs.isEmpty(), "no logs, so that this test does not check anything");
        logs.forEach(SecretsTest::assertClean);
    }

    private static void callInDifferentWays() throws IOException {
        CreateCommand command =
                Leader.command(
                        1,
                        "{\"token\":\"" + CONFIG + "\"}",
                        PAYLOAD.getBytes(StandardCharsets.UTF_8));
        Leader leader = new Leader();
        RpcServer server = RpcServer.create(Ports.free(), leader);
        server.start();
        try (LeaderClients clients = LeaderClients.create()) {
            LeaderOperations remote =
                    clients.forNode(new NodeEndpoint("node-1", "127.0.0.1", server.port()));
            remote.create(command);
            leader.create =
                    c -> {
                        throw new LeaderRejectedException(
                                LeaderRejectedException.Reason.CLOSED, null, null);
                    };
            assertClean(assertThrows(LeaderRejectedException.class, () -> remote.create(command)));
            leader.create =
                    c -> {
                        throw new IllegalStateException(c.sinkConfig());
                    };
            LeaderCallException failure =
                    assertThrows(LeaderCallException.class, () -> remote.create(command));
            assertClean(failure);
            server.close();
            assertClean(assertThrows(LeaderCallException.class, () -> remote.create(command)));
        } finally {
            server.close();
        }
    }

    private static void assertClean(Throwable failure) {
        StringWriter text = new StringWriter();
        failure.printStackTrace(new PrintWriter(text, true));
        assertClean(text.toString());
    }

    private static void assertClean(String text) {
        for (String secret : List.of(CONFIG, PAYLOAD)) {
            assertFalse(text.contains(secret), () -> "shows " + secret + ": " + text);
        }
    }
}

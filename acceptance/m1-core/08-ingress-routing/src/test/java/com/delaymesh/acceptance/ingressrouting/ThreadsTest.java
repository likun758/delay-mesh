// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.ingressrouting;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.delaymesh.server.DelayMeshServer;
import java.io.IOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Isolated;

/** Check 13: a node releases its resources. Isolated, so that all new threads belong to it. */
@Isolated
class ThreadsTest {
    private static Set<Thread> threads() {
        return Thread.getAllStackTraces().keySet().stream()
                .filter(thread -> thread.isAlive() && !thread.isDaemon())
                .collect(Collectors.toSet());
    }

    @Test
    void leavesNoThreadsBehind() throws IOException {
        String cluster = Node.cluster();
        Map<String, String> settings = new Node(cluster, "node-1").settings;
        int open = PickySink.OPEN.get();
        DelayMeshServer.start(settings).close();
        Set<Thread> before = threads();
        for (int i = 0; i < 2; i++) {
            DelayMeshServer server = DelayMeshServer.start(settings);
            server.close();
            server.close();
        }
        try (ServerSocket busy =
                new ServerSocket(
                        Integer.parseInt(settings.get("DELAYMESH_HTTP_PORT")),
                        1,
                        InetAddress.getByName("0.0.0.0"))) {
            assertTrue(busy.isBound());
            assertThrows(RuntimeException.class, () -> DelayMeshServer.start(settings));
        }
        assertEquals(open, PickySink.OPEN.get(), "the sinks are not closed");
        Waiting.until(10, () -> remaining(before).isEmpty());
        assertEquals(List.of(), remaining(before));
    }

    private static List<String> remaining(Set<Thread> before) {
        return threads().stream()
                .filter(thread -> !before.contains(thread))
                .map(Thread::getName)
                .filter(name -> !name.matches("(?i).*(junit|forkjoin|testcontainers|surefire).*"))
                .toList();
    }
}

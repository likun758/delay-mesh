// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.ingressrouting;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HexFormat;
import java.util.List;
import java.util.Locale;
import org.junit.jupiter.api.Test;

/** Check 14: nothing secret gets into the log, not even if everything is logged. */
class LogTest {
    /** The length is a multiple of three, so that the Base64 of a longer text contains it. */
    private static final String PAYLOAD = "payload-Kq77";

    private static final String CONFIG = "config-Zt5588";

    @Test
    void theLogContainsNoSecrets() {
        String cluster = Node.cluster();
        String body =
                "{\"delay_seconds\":600,\"sink_type\":\"test\",\"payload\":\""
                        + base64(PAYLOAD)
                        + "\",\"sink_config\":{\"destination\":\""
                        + CONFIG
                        + "\"}}";
        try (Node first = debug(cluster, "node-1");
                Node second = debug(cluster, "node-2")) {
            first.ready();
            second.ready();
            for (int i = 0; i < 20; i++) {
                String id = first.submit(body, "key-" + i).text("message_id");
                assertEquals(200, first.submit(body, "key-" + i).status());
                second.submit(body);
                second.find(id);
                assertEquals(200, second.cancel(id).status());
            }
            Node.fails(400, "INVALID_ARGUMENT", first.submit(body.replace("600", "'")));
            Node.fails(
                    400,
                    "INVALID_SINK_CONFIG",
                    first.submit(body.replace("\"destination\"", "\"other\"")));
            List<String> secrets = new ArrayList<>();
            for (String secret : List.of(PAYLOAD, base64(PAYLOAD), CONFIG)) {
                secrets.add(secret);
                secrets.add(base64(secret));
                secrets.add(HexFormat.of().formatHex(secret.getBytes(StandardCharsets.UTF_8)));
            }
            for (Node node : List.of(first, second)) {
                String log = node.log().toLowerCase(Locale.ROOT);
                assertTrue(log.contains("debug"), "the log level is not DEBUG");
                for (String secret : secrets) {
                    int found = log.indexOf(secret.toLowerCase(Locale.ROOT));
                    assertFalse(
                            found >= 0,
                            () ->
                                    log.substring(
                                            Math.max(0, found - 300),
                                            Math.min(log.length(), found + 50)));
                }
            }
        }
    }

    private static String base64(String text) {
        return Base64.getEncoder().encodeToString(text.getBytes(StandardCharsets.UTF_8));
    }

    private static Node debug(String cluster, String id) {
        return new Node(cluster, id)
                .with("LOGGING_LEVEL_ROOT", "DEBUG")
                .with("DELAYMESH_LOG_LEVEL", "DEBUG")
                .start();
    }
}

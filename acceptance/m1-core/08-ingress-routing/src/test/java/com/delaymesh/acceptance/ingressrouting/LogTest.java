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
    private static final String REDIS_PASSWORD = "redis-Vb9012";
    private static final String ETCD_PASSWORD = "etcd-Hj3456";

    @Test
    void theLogContainsNoSecrets() {
        String cluster = Node.cluster();
        String body =
                "{\"delay_seconds\":600,\"sink_type\":\"test\",\"payload\":\""
                        + base64(PAYLOAD)
                        + "\",\"sink_config\":{\"destination\":\""
                        + CONFIG
                        + "\"}}";
        try (SecuredServices services = new SecuredServices(REDIS_PASSWORD, ETCD_PASSWORD);
                Node first = node(services, cluster, "node-1", "DEBUG");
                Node second = node(services, cluster, "node-2", "TRACE")) {
            first.ready();
            second.ready();
            List<Node.Reply> replies = new ArrayList<>();
            for (int i = 0; i < 20; i++) {
                Node.Reply created = first.submit(body, "key-" + i);
                replies.add(created);
                String id = created.text("message_id");
                replies.add(second.submit(body, "key-" + i));
                replies.add(second.submit(body));
                replies.add(second.find(id));
                Node.Reply reply = second.cancel(id);
                assertEquals(200, reply.status());
                replies.add(reply);
                assertEquals(409, second.cancel(id).status());
            }
            for (String broken :
                    List.of(
                            body.replace("600", "'"),
                            body.replace(base64(PAYLOAD), base64(PAYLOAD) + "_"),
                            body.replace("\"destination\"", "\"other\""))) {
                Node.Reply reply = first.submit(broken);
                assertEquals(400, reply.status());
                replies.add(reply);
            }
            // The retention is short. A setting that is lost on the way would keep the message.
            String expired = first.submit(body).text("message_id");
            assertEquals(200, second.cancel(expired).status());
            Waiting.until(10, () -> first.find(expired).status() == 404);

            List<String> secrets = new ArrayList<>();
            for (String secret :
                    List.of(PAYLOAD, base64(PAYLOAD), CONFIG, REDIS_PASSWORD, ETCD_PASSWORD)) {
                secrets.add(secret);
                secrets.add(base64(secret));
                secrets.add(HexFormat.of().formatHex(secret.getBytes(StandardCharsets.UTF_8)));
            }
            for (Node node : List.of(first, second)) {
                assertTrue(node.log().contains("DEBUG"), "the log level is not DEBUG");
                assertTrue(node.log().contains("DELAYMESH_API_TOKENS"), "no warning");
                assertClean(node.log(), secrets);
                assertClean(node.log(), List.of("token-Pw31"));
            }
            assertTrue(second.log().contains("TRACE"), "the log level is not TRACE");
            for (Node.Reply reply : replies) {
                assertClean(reply.response().headers().map() + reply.response().body(), secrets);
                assertClean(reply.response().body(), List.of("127.0.0.1"));
            }
        }
    }

    private static void assertClean(String text, List<String> secrets) {
        String all = text.toLowerCase(Locale.ROOT);
        for (String secret : secrets) {
            int found = all.indexOf(secret.toLowerCase(Locale.ROOT));
            assertFalse(
                    found >= 0,
                    () ->
                            all.substring(
                                    Math.max(0, found - 300), Math.min(all.length(), found + 50)));
        }
    }

    private static String base64(String text) {
        return Base64.getEncoder().encodeToString(text.getBytes(StandardCharsets.UTF_8));
    }

    private static Node node(SecuredServices services, String cluster, String id, String level) {
        return new Node(cluster, id)
                .with("DELAYMESH_REDIS_NODES", "127.0.0.1:" + services.redisPort())
                .with("DELAYMESH_REDIS_USERNAME", SecuredServices.USER)
                .with("DELAYMESH_REDIS_PASSWORD", REDIS_PASSWORD)
                .with("DELAYMESH_ETCD_ENDPOINTS", "http://127.0.0.1:" + services.etcdPort())
                .with("DELAYMESH_ETCD_USERNAME", "root")
                .with("DELAYMESH_ETCD_PASSWORD", ETCD_PASSWORD)
                .with("DELAYMESH_API_TOKENS", "token-Pw31")
                .with("DELAYMESH_STATUS_RETENTION", "3s")
                .with("LOGGING_LEVEL_ROOT", level)
                .with("DELAYMESH_LOG_LEVEL", level)
                // Loggers below those that must stay quiet.
                .with("LOGGING_LEVEL_IO_LETTUCE_CORE", "TRACE")
                .with("LOGGING_LEVEL_IO_GRPC_NETTY_NETTYSERVERHANDLER", "TRACE")
                .with("LOGGING_LEVEL_ORG_APACHE_COYOTE_HTTP11", "TRACE")
                .start();
    }
}

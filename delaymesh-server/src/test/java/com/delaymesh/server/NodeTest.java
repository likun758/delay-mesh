// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.server;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(60)
class NodeTest {
    private static int warnings(RecordedLogs logs, String setting) {
        return logs.containing(setting + " is not set").size();
    }

    /** Joining the cluster can take as long as ETCD is not available. */
    @Test
    void warnsAboutMissingTokensBeforeItJoins() {
        Map<String, String> settings = TestSettings.required();
        settings.put("DELAYMESH_ETCD_ENDPOINTS", "http://127.0.0.1:" + TestNode.freePort());
        settings.put("DELAYMESH_REDIS_NODES", "127.0.0.1:" + TestNode.freePort());
        settings.put("DELAYMESH_API_TOKENS", "business-token-0123");
        SettingsSource source = TestSettings.source(settings);
        try (RecordedLogs logs = new RecordedLogs();
                Resources resources = new Resources()) {
            Node.create(ServerSettings.read(source), source, new Readiness(), resources);
            assertEquals(1, warnings(logs, "DELAYMESH_ADMIN_TOKENS"));
            assertEquals(0, warnings(logs, "DELAYMESH_API_TOKENS"));
        }
    }
}

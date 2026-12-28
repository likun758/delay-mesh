// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.server;

import java.util.HashMap;
import java.util.Map;
import org.springframework.core.env.StandardEnvironment;

/** Settings that do not depend on the environment of the test. */
final class TestSettings {
    private TestSettings() {}

    static Map<String, String> required() {
        Map<String, String> settings = new HashMap<>();
        settings.put("DELAYMESH_NODE_ID", "node-1");
        settings.put("DELAYMESH_ADVERTISED_HOST", "127.0.0.1");
        settings.put("DELAYMESH_ETCD_ENDPOINTS", "http://etcd-1:2379");
        settings.put("DELAYMESH_REDIS_NODES", "redis:6379");
        return settings;
    }

    static SettingsSource source(Map<String, String> settings) {
        StandardEnvironment environment = new StandardEnvironment();
        environment.getPropertySources().stream()
                .map(source -> source.getName())
                .toList()
                .forEach(environment.getPropertySources()::remove);
        return SettingsSource.of(environment, settings);
    }
}

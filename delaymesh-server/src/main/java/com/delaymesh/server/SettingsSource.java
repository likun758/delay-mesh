// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.server;

import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.TreeSet;
import org.springframework.core.env.ConfigurableEnvironment;
import org.springframework.core.env.EnumerablePropertySource;
import org.springframework.core.env.PropertySource;
import org.springframework.core.env.SystemEnvironmentPropertySource;

/**
 * Finds settings by their names, which are the same in the environment and in the files. The values
 * are used literally: <code>${...}</code> is not replaced, because it may be part of a password.
 */
final class SettingsSource {
    private static final String SINK_PREFIX = "DELAYMESH_SINK_";

    /** Belongs to the HTTP sink, although its name does not say so. */
    private static final String SIGNING_KEY = "DELAYMESH_SINK_SIGNING_KEY";

    private final ConfigurableEnvironment environment;

    private SettingsSource(ConfigurableEnvironment environment) {
        this.environment = environment;
    }

    /**
     * @param overrides settings that take precedence over all others. They are added to the
     *     environment
     */
    static SettingsSource of(ConfigurableEnvironment environment, Map<String, String> overrides) {
        environment
                .getPropertySources()
                .addFirst(
                        new SystemEnvironmentPropertySource(
                                "delaymesh-systemEnvironment", new HashMap<>(overrides)));
        return new SettingsSource(environment);
    }

    /** Returns a setting without the blanks around it, or null if it is missing or blank. */
    String get(String name) {
        String value = getExactly(name);
        return value == null ? null : value.strip();
    }

    /** Returns a setting that may be a secret with all its blanks, or null like {@link #get}. */
    String getExactly(String name) {
        // The environment itself would replace placeholders.
        for (PropertySource<?> source : environment.getPropertySources()) {
            Object value = source.getProperty(name);
            if (value != null) {
                String text = value.toString();
                return text.isBlank() ? null : text;
            }
        }
        return null;
    }

    /**
     * Returns the settings of a sink with all their blanks, because any of them may be a secret.
     * {@code DELAYMESH_SINK_TEST_MAX_SIZE} is {@code max-size} of the type {@code test}.
     *
     * @param types all types. If there are {@code test} and {@code test-max}, the setting above
     *     only belongs to the latter
     */
    Map<String, String> ofSink(String type, List<String> types) {
        String prefix = prefixOf(type);
        List<String> longer =
                types.stream()
                        .map(SettingsSource::prefixOf)
                        .filter(other -> other.length() > prefix.length())
                        .filter(other -> other.startsWith(prefix))
                        .toList();
        Map<String, String> settings = new HashMap<>();
        for (String name : names()) {
            String value = getExactly(name);
            if (value != null
                    && name.length() > prefix.length()
                    && name.startsWith(prefix)
                    && longer.stream().noneMatch(name::startsWith)) {
                String key = name.substring(prefix.length());
                settings.put(key.toLowerCase(Locale.ROOT).replace('_', '-'), value);
            }
        }
        String signingKey = getExactly(SIGNING_KEY);
        if (type.equals("http") && signingKey != null) {
            settings.put("signing-key", signingKey);
        }
        return settings;
    }

    private static String prefixOf(String type) {
        return SINK_PREFIX + type.toUpperCase(Locale.ROOT).replace('-', '_') + "_";
    }

    private TreeSet<String> names() {
        TreeSet<String> names = new TreeSet<>();
        environment.getPropertySources().stream()
                .filter(EnumerablePropertySource.class::isInstance)
                .map(source -> ((EnumerablePropertySource<?>) source).getPropertyNames())
                .map(List::of)
                .forEach(names::addAll);
        // The key must not become the setting "key" of a plugin with the type "signing".
        names.removeIf(name -> !name.startsWith(SINK_PREFIX) || name.equals(SIGNING_KEY));
        return names;
    }
}

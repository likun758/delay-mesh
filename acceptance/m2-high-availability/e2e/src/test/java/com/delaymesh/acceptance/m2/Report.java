// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.m2;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;

/** Records the measured times in {@code target/acceptance/m2-high-availability/switches.md}. */
final class Report {
    private static final Path FILE = Node.OUTPUT.resolve("../m2-high-availability/switches.md");

    static {
        try {
            Files.createDirectories(FILE.getParent());
            Files.writeString(FILE, "# Switches\n\n| Scenario | Step | After |\n|---|---|---|\n");
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private Report() {}

    static synchronized void add(String scenario, String step, long millis) {
        try {
            Files.writeString(
                    FILE,
                    "| " + scenario + " | " + step + " | " + millis + " ms |\n",
                    StandardOpenOption.APPEND);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }
}

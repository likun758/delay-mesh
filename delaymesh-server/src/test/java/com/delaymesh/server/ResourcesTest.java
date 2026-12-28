// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.server;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

class ResourcesTest {
    private final Resources resources = new Resources();
    private final List<String> closed = new ArrayList<>();

    @Test
    void closesInTheOppositeOrder() {
        resources.add("a", () -> closed.add("a"));
        resources.add(
                "b",
                () -> {
                    closed.add("b");
                    throw new IllegalStateException("must not keep a open");
                });
        resources.close();
        resources.close();
        assertEquals(List.of("b", "a"), closed);
    }

    @Test
    void closesWhatComesTooLate() {
        resources.close();
        assertThrows(IllegalStateException.class, () -> resources.add("a", () -> closed.add("a")));
        assertEquals(List.of("a"), closed);
    }
}

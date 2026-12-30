// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.api;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullSource;
import org.junit.jupiter.params.provider.ValueSource;

class AccessTokensTest {
    private static final String FIRST = "first-token-for-tests";
    private static final String SECOND = "second-token-for-tests";

    private final AccessTokens tokens = new AccessTokens(List.of(FIRST, SECOND));

    @Test
    void acceptsEveryToken() {
        assertTrue(tokens.accept("Bearer " + FIRST));
        assertTrue(tokens.accept("bEARER " + SECOND));
    }

    @ParameterizedTest
    @NullSource
    @ValueSource(
            strings = {
                "",
                "Bearer",
                "Bearer ",
                FIRST,
                "Basic " + FIRST,
                "Bearer First-token-for-tests",
                "Bearer " + FIRST + "x",
                "Bearer " + FIRST + "," + SECOND,
                "Bearer " + FIRST + " " + SECOND
            })
    void rejectsEverythingElse(String authorization) {
        assertFalse(tokens.accept(authorization));
    }

    @Test
    void acceptsEveryRequestWithoutTokens() {
        AccessTokens none = new AccessTokens(List.of());
        assertFalse(none.areRequired());
        assertTrue(none.accept(null));
    }

    @Test
    void doesNotShowTheTokens() {
        assertFalse(tokens.toString().contains(FIRST));
    }
}

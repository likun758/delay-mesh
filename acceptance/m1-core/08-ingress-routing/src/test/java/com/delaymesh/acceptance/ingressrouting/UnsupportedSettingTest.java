// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.ingressrouting;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

/** Tokens are ignored until iteration 14, whose acceptance replaces this test. */
class UnsupportedSettingTest {
    @Test
    void warnsAboutTokensThatHaveNoEffect() {
        try (Node node =
                new Node(Node.cluster(), "node-1")
                        .with("DELAYMESH_API_TOKENS", "token-Pw31")
                        .start()
                        .ready()) {
            assertTrue(node.log().contains("DELAYMESH_API_TOKENS"), node::log);
            assertFalse(node.log().contains("token-Pw31"), "the log contains the token");
        }
    }
}

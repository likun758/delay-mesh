// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.router;

import static org.junit.jupiter.api.Assertions.assertEquals;

import com.delaymesh.common.SubmitRequest;
import java.nio.charset.StandardCharsets;
import org.junit.jupiter.api.Test;

/** The values are part of the compatibility between versions. */
class FingerprintTest {
    private static void assertFingerprint(String expected, SubmitRequest request) throws Exception {
        assertEquals(expected, Fingerprint.of(request, CanonicalJson.of(request.sinkConfig())));
    }

    @Test
    void ofADelay() throws Exception {
        assertFingerprint(
                "a9656a080b3182e4f28877fdef6687cecbbf1eb39ff6bfbc8efdbda841cfbd5b",
                new SubmitRequest(
                        null,
                        30L,
                        "test",
                        "{\"destination\": \"a\", \"fail_times\": 1}",
                        "hello".getBytes(StandardCharsets.UTF_8),
                        null,
                        "key",
                        null));
    }

    @Test
    void ofATimeWithATag() throws Exception {
        assertFingerprint(
                "23db743e4dc63362a2e3bcaf2d726ff4f62a6520005dddbf5992b164bb914adc",
                new SubmitRequest(
                        1_798_000_000_000L,
                        null,
                        "test",
                        "{\"b\":{\"y\":\"\\u00e9\\n\",\"x\":1.50},\"a\":[2,1]}",
                        new byte[0],
                        "\u8ba2\u5355",
                        "key",
                        null));
    }

    @Test
    void ofSpecialCharactersAndNumbers() throws Exception {
        assertFingerprint(
                "e91ea242d9a7beef4e8e9076f6da440528081529add9b736684871e38a9aabe3",
                new SubmitRequest(
                        null,
                        600L,
                        "picky-sink",
                        "{\"text\":\"\\u001f\\/\\ud83d\\ude00\",\"ratio\":1e2,\"mode\":\"fine\"}",
                        new byte[0],
                        null,
                        "key",
                        null));
    }
}

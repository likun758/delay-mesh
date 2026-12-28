// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.router;

import com.delaymesh.common.SubmitRequest;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.HexFormat;

/**
 * Tells whether two requests with the same idempotency key are the same. Uses what the caller has
 * sent: a repeated {@code delay_seconds} leads to another time, but it is the same request.
 *
 * <p>The nodes of adjacent versions have to calculate the same value, so it must never change.
 */
final class Fingerprint {
    private static final int MISSING = -1;

    private final MessageDigest digest = Sha256.digest();

    private Fingerprint() {}

    /**
     * @param sinkConfig the canonical form of the configuration in the request
     */
    static String of(SubmitRequest request, String sinkConfig) {
        Fingerprint fingerprint = new Fingerprint();
        if (request.deliverAt() != null) {
            fingerprint.add("deliver_at");
            fingerprint.add(request.deliverAt().toString());
        } else {
            fingerprint.add("delay_seconds");
            fingerprint.add(request.delaySeconds().toString());
        }
        fingerprint.add(request.sinkType());
        fingerprint.add(sinkConfig);
        fingerprint.add(request.payload());
        if (request.businessTag() != null) {
            fingerprint.add(request.businessTag());
        } else {
            fingerprint.addLength(MISSING);
        }
        return HexFormat.of().formatHex(fingerprint.digest.digest());
    }

    private void add(String text) {
        add(text.getBytes(StandardCharsets.UTF_8));
    }

    private void add(byte[] content) {
        addLength(content.length);
        digest.update(content);
    }

    /** Without the length, different requests could lead to the same bytes. */
    private void addLength(int length) {
        digest.update(ByteBuffer.allocate(Integer.BYTES).putInt(length).array());
    }
}

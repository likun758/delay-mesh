// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.spi;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.delaymesh.spi.DeliveryResult.Type;
import org.junit.jupiter.api.Test;

class DeliveryModelTest {

    @Test
    void onlyFailuresHaveAnErrorCode() {
        assertEquals(new DeliveryResult(Type.SUCCESS, null, null), DeliveryResult.success());
        assertEquals(
                new DeliveryResult(Type.RETRYABLE_FAILURE, "HTTP_503", "busy"),
                DeliveryResult.retryable("HTTP_503", "busy"));
        assertEquals(
                new DeliveryResult(Type.PERMANENT_FAILURE, "HTTP_400", null),
                DeliveryResult.permanent("HTTP_400", null));
        assertThrows(
                IllegalArgumentException.class,
                () -> new DeliveryResult(Type.SUCCESS, "HTTP_200", null));
        assertThrows(IllegalArgumentException.class, () -> DeliveryResult.retryable(null, "busy"));
        assertThrows(IllegalArgumentException.class, () -> DeliveryResult.permanent(null, null));
    }

    @Test
    void truncatesALongSummary() {
        String longest = "x".repeat(DeliveryResult.MAX_SUMMARY_LENGTH);
        assertEquals(longest, DeliveryResult.retryable("A", longest).errorSummary());
        assertEquals(longest, DeliveryResult.retryable("A", longest + "y").errorSummary());
        assertNull(DeliveryResult.retryable("A", null).errorSummary());
    }

    @Test
    void theTextOfARequestHasNoPayload() {
        assertEquals(
                "DeliveryRequest[messageId=1-1, attempt=2]",
                new DeliveryRequest("1-1", 2, 3, new byte[] {42}, null).toString());
    }
}

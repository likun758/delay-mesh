// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0
package com.delaymesh.delivery;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.delaymesh.spi.MessageRef;
import com.delaymesh.spi.MessageStatus;
import com.delaymesh.spi.storage.MessageState;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullSource;
import org.junit.jupiter.params.provider.ValueSource;

/** Without the SDK of OpenTelemetry. The server module tests this together with it. */
class DeliveryTraceTest {

    private static final String TRACE_ID = "0af7651916cd43dd8448eb211c80319c";

    private static DeliveryTrace trace(String traceParent) {
        return DeliveryTrace.start(
                new MessageState(
                        MessageRef.of("1", 1),
                        MessageStatus.DELIVERING,
                        "test",
                        "a",
                        null,
                        1,
                        2,
                        3,
                        null,
                        0,
                        null,
                        4,
                        "attempt",
                        1L,
                        5L,
                        null,
                        traceParent));
    }

    @Test
    void knowsTheTraceOfTheSubmission() {
        String submission = "00-" + TRACE_ID + "-b7ad6b7169203331-00";

        DeliveryTrace trace = trace(submission);

        assertEquals(TRACE_ID, trace.originTraceId());
        assertEquals(submission, trace.traceParent());
    }

    @ParameterizedTest
    @NullSource
    @ValueSource(
            strings = {
                "",
                "00-abc-def-01",
                "00-00000000000000000000000000000000-b7ad6b7169203331-01",
                "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331"
            })
    void ignoresWhatCannotBeRead(String traceParent) {
        DeliveryTrace trace = trace(traceParent);

        assertNull(trace.originTraceId());
        assertDoesNotThrow(() -> {
            trace.setResult("retry", "HTTP_503");
            trace.run(() -> {});
        });
    }

    @Test
    void aFailureIsPassedOn() {
        assertThrows(
                IllegalStateException.class,
                () ->
                        trace(null)
                                .run(() -> {
                                    throw new IllegalStateException();
                                }));
    }
}

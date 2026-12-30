// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.api;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.delaymesh.api.generated.model.SubmitMessageRequest;
import com.delaymesh.common.DelayMeshException;
import com.delaymesh.common.ErrorCode;
import com.delaymesh.common.SubmitRequest;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.SpanContext;
import io.opentelemetry.api.trace.TraceFlags;
import io.opentelemetry.api.trace.TraceState;
import io.opentelemetry.context.Context;
import java.util.Base64;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullSource;
import org.junit.jupiter.params.provider.ValueSource;

class SubmitRequestsTest {
    private final SubmitMessageRequest body =
            new SubmitMessageBody().sinkType("test").sinkConfig("{}").delaySeconds(1L);

    private void assertInvalid(String field, String idempotencyKey) {
        DelayMeshException e =
                assertThrows(
                        DelayMeshException.class, () -> SubmitRequests.from(body, idempotencyKey));
        assertEquals(ErrorCode.INVALID_ARGUMENT, e.code());
        assertTrue(e.getMessage().contains(field), e.getMessage());
        assertFalse(e.getMessage().contains("Lm42"), e.getMessage());
    }

    @Test
    void convertsTheRequest() {
        body.payload("AAE=").businessTag("a".repeat(128));
        SubmitRequest request = SubmitRequests.from(body, "!~");
        assertEquals(1, request.delaySeconds());
        assertArrayEquals(new byte[] {0, 1}, request.payload());
        assertEquals("!~", request.idempotencyKey());
        assertArrayEquals(new byte[0], SubmitRequests.from(body.payload(null), null).payload());
    }

    @Test
    void containsTheCurrentTrace() {
        SpanContext current =
                SpanContext.create(
                        "0af7651916cd43dd8448eb211c80319c",
                        "b7ad6b7169203331",
                        TraceFlags.getSampled(),
                        TraceState.getDefault());
        Context.root()
                .with(Span.wrap(current))
                .wrap(() ->
                        assertEquals(
                                "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01",
                                SubmitRequests.from(body, null).traceParent()))
                .run();

        assertNull(SubmitRequests.from(body, null).traceParent());
    }

    @Test
    void needsExactlyOneTime() {
        body.deliverAt(5L);
        assertInvalid("deliver_at", null);
        body.deliverAt(null).delaySeconds(null);
        assertInvalid("delay_seconds", null);
    }

    @ParameterizedTest
    @NullSource
    @ValueSource(strings = {"", "Lm42", "a_b", "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"})
    void rejectsInvalidSinkTypes(String sinkType) {
        body.sinkType(sinkType);
        assertInvalid("sink_type", null);
    }

    @Test
    void needsASinkConfig() {
        body.sinkConfig(null);
        assertInvalid("sink_config", null);
    }

    @ParameterizedTest
    @ValueSource(strings = {"Lm42_", "A", "AAE", "AAEC\n", " AAEC", "A-_A", "="})
    void rejectsPayloadsThatAreNotBase64(String payload) {
        body.payload(payload);
        assertInvalid("payload", null);
    }

    @Test
    void limitsThePayload() {
        byte[] largest = new byte[64 * 1024];
        body.payload(Base64.getEncoder().encodeToString(largest));
        assertArrayEquals(largest, SubmitRequests.from(body, null).payload());
        body.payload(Base64.getEncoder().encodeToString(new byte[largest.length + 1]));
        DelayMeshException e =
                assertThrows(DelayMeshException.class, () -> SubmitRequests.from(body, null));
        assertEquals(ErrorCode.PAYLOAD_TOO_LARGE, e.code());
    }

    @ParameterizedTest
    @ValueSource(strings = {"", "Lm42\u0007", "Lm42\u0085"})
    void rejectsInvalidTags(String tag) {
        body.businessTag(tag);
        assertInvalid("business_tag", null);
    }

    @Test
    void limitsTheTag() {
        body.businessTag("a".repeat(129));
        assertInvalid("business_tag", null);
    }

    @ParameterizedTest
    @ValueSource(strings = {"", "Lm42 a", "Lm42\u00e9", "Lm42\u007f"})
    void rejectsInvalidKeys(String key) {
        assertInvalid("Idempotency-Key", key);
        assertInvalid("Idempotency-Key", "a".repeat(129));
    }
}

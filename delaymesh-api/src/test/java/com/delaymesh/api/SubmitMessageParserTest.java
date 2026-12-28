// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.api;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.delaymesh.api.generated.model.SubmitMessageRequest;
import com.delaymesh.common.DelayMeshException;
import com.delaymesh.common.ErrorCode;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

class SubmitMessageParserTest {
    private static DelayMeshException assertInvalid(String json) {
        return assertThrows(DelayMeshException.class, () -> SubmitMessageParser.parse(json));
    }

    @Test
    void readsAllFields() {
        String config = "{ \"\u8ba2\\u5355\": [1.50, 1e2, {\"a\": null}] }";
        SubmitMessageRequest request =
                SubmitMessageParser.parse(
                        " {\"payload\":\"AAE=\", \"sink_config\" : "
                                + config
                                + " ,\"deliver_at\":5,\"delay_seconds\":-6,"
                                + "\"sink_type\":\"test\",\"business_tag\":\"\u8ba2\"} ");
        assertEquals(5, request.getDeliverAt());
        assertEquals(-6, request.getDelaySeconds());
        assertEquals("test", request.getSinkType());
        assertEquals(config, request.getSinkConfig());
        assertEquals("AAE=", request.getPayload());
        assertEquals("\u8ba2", request.getBusinessTag());
    }

    @Test
    void nullCountsAsMissing() {
        SubmitMessageRequest request =
                SubmitMessageParser.parse(
                        "{\"deliver_at\":null,\"sink_type\":null,\"sink_config\":null}");
        assertNull(request.getDeliverAt());
        assertNull(request.getSinkType());
        assertNull(request.getSinkConfig());
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "",
                "[]",
                "null",
                "{",
                "{} {}",
                "{} s3cret",
                "{\"s3cret\":1}",
                "{\"payload\":s3cret}",
                "{\"payload\":\"s3cret\",\"payload\":\"s3cret\"}",
                "{\"sink_config\":{\"s3cret\":1,\"s3cret\":2}}"
            })
    void rejectsOtherTextsWithoutShowingThem(String json) {
        DelayMeshException e = assertInvalid(json);
        assertEquals(ErrorCode.INVALID_ARGUMENT, e.code());
        assertFalse(e.getMessage().contains("s3cret"));
        assertNull(e.getCause());
    }

    @ParameterizedTest
    @CsvSource({
        "deliver_at, '\"5\"'",
        "deliver_at, 5.0",
        "delay_seconds, 1e1",
        "delay_seconds, true",
        "sink_type, 5",
        "sink_config, '\"{}\"'",
        "sink_config, []",
        "payload, 5",
        "business_tag, {}"
    })
    void convertsNoTypes(String field, String value) {
        DelayMeshException e = assertInvalid("{\"" + field + "\":" + value + "}");
        assertEquals(ErrorCode.INVALID_ARGUMENT, e.code());
        assertTrue(e.getMessage().startsWith(field + " must be "), e.getMessage());
    }

    @Test
    void timesThatDoNotFitAreOutOfRange() {
        assertEquals(
                ErrorCode.INVALID_DELIVER_AT,
                assertInvalid("{\"delay_seconds\":99999999999999999999}").code());
    }

    @Test
    void theRequestShowsNoContent() {
        String json = "{\"payload\":\"s3cret\",\"sink_config\":{\"a\":\"s3cret\"}}";
        assertFalse(SubmitMessageParser.parse(json).toString().contains("s3cret"));
    }
}

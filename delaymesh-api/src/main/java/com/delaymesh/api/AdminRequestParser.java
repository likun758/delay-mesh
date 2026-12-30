// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.api;

import com.delaymesh.api.generated.model.RedeliverRequest;
import com.delaymesh.api.generated.model.ShrinkRequest;
import com.delaymesh.common.DelayMeshException;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import tools.jackson.core.JacksonException;
import tools.jackson.core.StreamReadFeature;
import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/**
 * Parses the bodies of the admin API as strictly as {@link SubmitMessageParser}. All methods throw
 * a {@link DelayMeshException} if the text is invalid.
 */
final class AdminRequestParser {
    private static final int MAX_MESSAGES = 100;

    private static final JsonMapper JSON =
            JsonMapper.builder()
                    .enable(StreamReadFeature.STRICT_DUPLICATE_DETECTION)
                    .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
                    .build();

    private AdminRequestParser() {}

    static RedeliverRequest parseRedelivery(String text) {
        JsonNode list = onlyField(text, "message_ids");
        if (!list.isArray() || list.isEmpty() || list.size() > MAX_MESSAGES) {
            throw InvalidRequests.invalid(
                    "message_ids must be a list with 1 to " + MAX_MESSAGES + " IDs");
        }
        Set<String> ids = new LinkedHashSet<>();
        for (JsonNode id : list) {
            if (!id.isString()) {
                throw InvalidRequests.invalid("message_ids must only contain strings");
            }
            if (!ids.add(id.stringValue())) {
                throw InvalidRequests.invalid("message_ids must not contain duplicates");
            }
        }
        return new RedeliverRequest(List.copyOf(ids));
    }

    static ShrinkRequest parseShrinking(String text) {
        JsonNode count = onlyField(text, "node_count");
        if (!count.isIntegralNumber() || !count.canConvertToInt() || count.intValue() < 1) {
            throw InvalidRequests.invalid("node_count must be an integer greater than 0");
        }
        return new ShrinkRequest(count.intValue());
    }

    /** Returns the value of the only field that the body may have. */
    private static JsonNode onlyField(String text, String field) {
        JsonNode body;
        try {
            body = JSON.readTree(text);
        } catch (JacksonException e) {
            // Its message contains a part of the text.
            throw InvalidRequests.invalid("the body is not valid JSON, or has a duplicate field");
        }
        if (!body.isObject()) {
            throw InvalidRequests.invalid("the body must be a JSON object");
        }
        if (!body.hasNonNull(field)) {
            throw InvalidRequests.invalid(field + " is required");
        }
        if (body.size() > 1) {
            throw InvalidRequests.invalid("the body has an unknown field");
        }
        return body.get(field);
    }
}

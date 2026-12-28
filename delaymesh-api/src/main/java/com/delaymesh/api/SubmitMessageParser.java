// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.api;

import com.delaymesh.api.generated.model.SubmitMessageRequest;
import com.delaymesh.common.DelayMeshException;
import com.delaymesh.common.ErrorCode;
import tools.jackson.core.JacksonException;
import tools.jackson.core.JsonParser;
import tools.jackson.core.JsonToken;
import tools.jackson.core.ObjectReadContext;
import tools.jackson.core.StreamReadFeature;
import tools.jackson.core.json.JsonFactory;

/**
 * Parses the body of a submission strictly: every field has exactly its type, occurs once and is
 * known. Keeps the text of {@code sink_config}, because its numbers must not change.
 */
final class SubmitMessageParser {
    private static final JsonFactory JSON =
            JsonFactory.builder().enable(StreamReadFeature.STRICT_DUPLICATE_DETECTION).build();

    private final String text;
    private final JsonParser parser;
    private final SubmitMessageRequest request = new SubmitMessageBody();

    private SubmitMessageParser(String text, JsonParser parser) {
        this.text = text;
        this.parser = parser;
    }

    /**
     * Returns the request. A field that is {@code null} counts as missing.
     *
     * @throws DelayMeshException if the text is invalid
     */
    static SubmitMessageRequest parse(String text) {
        try (JsonParser parser = JSON.createParser(ObjectReadContext.empty(), text)) {
            return new SubmitMessageParser(text, parser).parse();
        } catch (JacksonException e) {
            // Its message contains a part of the text.
            throw InvalidRequests.invalid("the body is not valid JSON, or has a duplicate field");
        }
    }

    private SubmitMessageRequest parse() {
        if (parser.nextToken() != JsonToken.START_OBJECT) {
            throw InvalidRequests.invalid("the body must be a JSON object");
        }
        while (parser.nextToken() != JsonToken.END_OBJECT) {
            String field = parser.currentName();
            parser.nextToken();
            read(field);
        }
        if (parser.nextToken() != null) {
            throw InvalidRequests.invalid("the body must be a single JSON object");
        }
        return request;
    }

    private void read(String field) {
        switch (field) {
            case "deliver_at" -> request.setDeliverAt(readInteger(field));
            case "delay_seconds" -> request.setDelaySeconds(readInteger(field));
            case "sink_type" -> request.setSinkType(readString(field));
            case "sink_config" -> request.setSinkConfig(readObject(field));
            case "payload" -> request.setPayload(readString(field));
            case "business_tag" -> request.setBusinessTag(readString(field));
            default -> throw InvalidRequests.invalid("the body has an unknown field");
        }
    }

    private boolean isNull() {
        return parser.currentToken() == JsonToken.VALUE_NULL;
    }

    private void expect(JsonToken token, String field, String type) {
        if (parser.currentToken() != token) {
            throw InvalidRequests.invalid(field + " must be " + type);
        }
    }

    private Long readInteger(String field) {
        if (isNull()) {
            return null;
        }
        expect(JsonToken.VALUE_NUMBER_INT, field, "an integer");
        try {
            return Long.valueOf(parser.getString());
        } catch (NumberFormatException e) {
            throw new DelayMeshException(ErrorCode.INVALID_DELIVER_AT, field + " is out of range");
        }
    }

    private String readString(String field) {
        if (isNull()) {
            return null;
        }
        expect(JsonToken.VALUE_STRING, field, "a string");
        return parser.getString();
    }

    /** Returns the text of an object. */
    private String readObject(String field) {
        if (isNull()) {
            return null;
        }
        expect(JsonToken.START_OBJECT, field, "an object");
        int start = (int) parser.currentTokenLocation().getCharOffset();
        parser.skipChildren();
        int end = (int) parser.currentLocation().getCharOffset();
        return text.substring(start, end);
    }
}

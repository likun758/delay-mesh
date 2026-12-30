// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.api;

import com.delaymesh.api.generated.model.SubmitMessageRequest;
import com.delaymesh.common.DelayMeshException;
import com.delaymesh.common.SubmitRequest;
import io.opentelemetry.api.trace.propagation.W3CTraceContextPropagator;
import io.opentelemetry.context.Context;
import java.util.Base64;
import java.util.HashMap;
import java.util.Map;
import java.util.regex.Pattern;

/** Checks the fields of a submission that do not depend on the sink or on the current time. */
final class SubmitRequests {
    private static final Pattern SINK_TYPE = Pattern.compile("[a-z0-9-]{1,32}");
    private static final Pattern IDEMPOTENCY_KEY = Pattern.compile("[\\x21-\\x7E]{1,128}");
    private static final int MAX_PAYLOAD_BYTES = 64 * 1024;
    private static final int MAX_TAG_LENGTH = 128;

    private SubmitRequests() {}

    /**
     * Converts a request.
     *
     * @param idempotencyKey the header, null if it is missing
     * @throws DelayMeshException if a field is missing or invalid
     */
    static SubmitRequest from(SubmitMessageRequest body, String idempotencyKey) {
        if ((body.getDeliverAt() == null) == (body.getDelaySeconds() == null)) {
            throw InvalidRequests.invalid(
                    "exactly one of deliver_at and delay_seconds is required");
        }
        checkSinkType(body.getSinkType());
        if (body.getSinkConfig() == null) {
            throw InvalidRequests.invalid("sink_config is required");
        }
        checkBusinessTag(body.getBusinessTag());
        checkIdempotencyKey(idempotencyKey);
        return new SubmitRequest(
                body.getDeliverAt(),
                body.getDelaySeconds(),
                body.getSinkType(),
                body.getSinkConfig(),
                decode(body.getPayload()),
                body.getBusinessTag(),
                idempotencyKey,
                currentTraceParent());
    }

    /** Returns the context of the running request for the deliveries, or null if there is none. */
    private static String currentTraceParent() {
        Map<String, String> headers = new HashMap<>();
        W3CTraceContextPropagator.getInstance().inject(Context.current(), headers, Map::put);
        return headers.get("traceparent");
    }

    private static void checkSinkType(String sinkType) {
        if (sinkType == null) {
            throw InvalidRequests.invalid("sink_type is required");
        }
        if (!SINK_TYPE.matcher(sinkType).matches()) {
            throw InvalidRequests.invalid(
                    "sink_type must be 1 to 32 lowercase letters, digits or hyphens");
        }
    }

    private static void checkBusinessTag(String tag) {
        if (tag == null) {
            return;
        }
        if (tag.isEmpty()
                || tag.length() > MAX_TAG_LENGTH
                || tag.chars().anyMatch(Character::isISOControl)) {
            throw InvalidRequests.invalid(
                    "business_tag must be 1 to 128 characters without control characters");
        }
    }

    private static void checkIdempotencyKey(String key) {
        if (key != null && !IDEMPOTENCY_KEY.matcher(key).matches()) {
            throw InvalidRequests.invalid(
                    "Idempotency-Key must be 1 to 128 visible ASCII characters");
        }
    }

    private static byte[] decode(String payload) {
        if (payload == null) {
            return new byte[0];
        }
        byte[] decoded;
        try {
            decoded = Base64.getDecoder().decode(payload);
        } catch (IllegalArgumentException e) {
            throw invalidPayload();
        }
        // The decoder accepts missing padding.
        if (payload.length() % 4 != 0) {
            throw invalidPayload();
        }
        if (decoded.length > MAX_PAYLOAD_BYTES) {
            throw InvalidRequests.tooLarge("payload must not be larger than 64 KB");
        }
        return decoded;
    }

    private static DelayMeshException invalidPayload() {
        return InvalidRequests.invalid("payload must be standard Base64 with padding");
    }
}

// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.storage.redis;

import com.delaymesh.spi.MessageRef;
import com.delaymesh.spi.MessageStatus;
import com.delaymesh.spi.storage.ClaimedMessage;
import com.delaymesh.spi.storage.CreateCommand;
import com.delaymesh.spi.storage.DeliveryOutcome;
import com.delaymesh.spi.storage.MessageQueries.AttemptRecord;
import com.delaymesh.spi.storage.MessageState;
import com.delaymesh.spi.storage.StorageTimeoutException;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ObjectNode;

/** Converts messages into the format in which they are stored, and back. */
final class MessageCodec {
    private static final Logger log = LoggerFactory.getLogger(MessageCodec.class);
    private static final JsonMapper JSON = new JsonMapper();

    private MessageCodec() {}

    /** The fields of the state of a new message. Those without a value are missing. */
    static Map<String, String> newState(CreateCommand command) {
        Map<String, String> fields = new LinkedHashMap<>();
        fields.put("status", MessageStatus.PENDING.value());
        fields.put("sink_type", command.sinkType());
        fields.put("destination", command.destination());
        fields.put("business_tag", command.businessTag());
        fields.put("created_at", Long.toString(command.createdAt()));
        fields.put("deliver_at", Long.toString(command.deliverAt()));
        fields.put("next_attempt_at", Long.toString(command.deliverAt()));
        fields.put("retry_count", "0");
        fields.put("attempt", "0");
        fields.put("idempotency_hash", command.idempotencyHash());
        fields.put("trace_parent", command.traceParent());
        fields.values().removeIf(value -> value == null);
        return fields;
    }

    static MessageState state(MessageRef ref, Map<String, String> fields) {
        return new MessageState(
                ref,
                MessageStatus.valueOf(fields.get("status").toUpperCase(Locale.ROOT)),
                fields.get("sink_type"),
                fields.get("destination"),
                fields.get("business_tag"),
                Long.parseLong(fields.get("created_at")),
                Long.parseLong(fields.get("deliver_at")),
                Long.parseLong(fields.get("next_attempt_at")),
                nullableLong(fields.get("delivered_at")),
                Integer.parseInt(fields.get("retry_count")),
                fields.get("last_error"),
                Integer.parseInt(fields.get("attempt")),
                fields.get("attempt_id"),
                nullableLong(fields.get("attempt_epoch")),
                nullableLong(fields.get("lease_until")),
                fields.get("idempotency_hash"),
                fields.get("trace_parent"));
    }

    private static Long nullableLong(String value) {
        return value == null ? null : Long.valueOf(value);
    }

    /** The content of a message as JSON. The payload is encoded with Base64. */
    static String content(CreateCommand command) {
        return JSON.createObjectNode()
                .put("sink_type", command.sinkType())
                .put("sink_config", command.sinkConfig())
                .put("payload", command.payload())
                .toString();
    }

    static ClaimedMessage claimed(MessageState state, String content) {
        try {
            JsonNode json = JSON.readTree(content);
            return new ClaimedMessage(
                    state,
                    json.required("sink_config").stringValue(),
                    json.required("payload").binaryValue());
        } catch (JacksonException e) {
            // Without the cause, which could contain a part of the content. The message has been
            // claimed nevertheless, and will fail in the same way after its lease has expired.
            log.error("The content of message {} is damaged", state.ref().messageId());
            throw new StorageTimeoutException(
                    "the content of message " + state.ref().messageId() + " is damaged", null);
        }
    }

    /** The entry for a delivery as JSON. The script adds the attempt, which only it knows. */
    static String attempt(DeliveryOutcome outcome) {
        ObjectNode entry =
                JSON.createObjectNode()
                        .put("started_at", outcome.startedAt())
                        .put("finished_at", outcome.finishedAt())
                        .put("result", resultOf(outcome.target()));
        if (outcome.errorCode() != null) {
            entry.put("error_code", outcome.errorCode());
        }
        if (outcome.errorSummary() != null) {
            entry.put("error_summary", outcome.errorSummary());
        }
        return entry.toString();
    }

    private static String resultOf(MessageStatus target) {
        return switch (target) {
            case DELIVERED -> "success";
            case PENDING -> "retry";
            case FAILED -> "failed";
            case DELIVERING, CANCELLED -> throw new IllegalArgumentException(target.value());
        };
    }

    /** The entry for a delivery whose result will never be known. */
    static String interruptedAttempt(long recoveredAt) {
        return JSON.createObjectNode()
                .put("finished_at", recoveredAt)
                .put("result", "interrupted")
                .toString();
    }

    /** Reads the entry of a delivery. */
    static AttemptRecord attemptRecord(String entry) {
        JsonNode json = JSON.readTree(entry);
        JsonNode startedAt = json.get("started_at");
        return new AttemptRecord(
                json.required("attempt").intValue(),
                startedAt == null ? null : startedAt.longValue(),
                json.required("finished_at").longValue(),
                json.required("result").stringValue(),
                text(json, "error_code"),
                text(json, "error_summary"));
    }

    private static String text(JsonNode json, String field) {
        JsonNode value = json.get(field);
        return value == null ? null : value.stringValue();
    }

    /** Returns null if there was no error. */
    static String lastError(DeliveryOutcome outcome) {
        return outcome.errorCode() == null || outcome.errorSummary() == null
                ? outcome.errorCode()
                : outcome.errorCode() + ": " + outcome.errorSummary();
    }
}

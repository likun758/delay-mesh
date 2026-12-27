// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.storage.redis;

import com.delaymesh.spi.MessageRef;
import com.delaymesh.spi.MessageStatus;
import com.delaymesh.spi.storage.CreateCommand;
import com.delaymesh.spi.storage.DeliveryLease;
import com.delaymesh.spi.storage.DeliveryOutcome;
import java.nio.charset.StandardCharsets;
import java.time.Duration;

/** Creates the arguments of the plugin. */
final class Messages {
    static final long HOUR = Duration.ofHours(1).toMillis();
    static final long DAY = Duration.ofDays(1).toMillis();

    private Messages() {}

    /** A message of the time wheel 1. */
    static MessageRef ref(long snowflake) {
        return MessageRef.of("1", snowflake);
    }

    static CreateCommand command(MessageRef ref, long deliverAt, String idempotencyHash) {
        return new CreateCommand(
                ref,
                "http",
                "{\"token\":\"config-secret\"}",
                "example.com",
                "payload-secret".getBytes(StandardCharsets.UTF_8),
                "tag",
                deliverAt,
                deliverAt,
                idempotencyHash,
                null);
    }

    static CreateCommand command(MessageRef ref) {
        return command(ref, System.currentTimeMillis(), null);
    }

    static DeliveryLease lease(String attemptId) {
        return new DeliveryLease(attemptId, System.currentTimeMillis() + HOUR);
    }

    static DeliveryOutcome retry(MessageRef ref, String attemptId, long nextAttemptAt) {
        return new DeliveryOutcome(
                ref, attemptId, MessageStatus.PENDING, 1, 2, nextAttemptAt, "HTTP_503", "busy");
    }

    static DeliveryOutcome end(MessageRef ref, String attemptId, MessageStatus status) {
        String error = status == MessageStatus.FAILED ? "HTTP_400" : null;
        return new DeliveryOutcome(ref, attemptId, status, 1, 2, null, error, null);
    }
}
